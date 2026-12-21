import type { MiddlewareHandler } from "hono";

import { browserSessionTokenFromRequest, buildSessionCookie, resolveSessionFromRequest } from "../auth";
import type { IdentityStore } from "../db/identity-store";
import type { SessionWithUserRow } from "../app-types";

export type HttpEnv = {
  Variables: {
    session: SessionWithUserRow | null;
    logSuffix: string;
  };
};

export function getCurrentSession(c: { get(key: "session"): SessionWithUserRow | null }): SessionWithUserRow | null {
  return c.get("session");
}

export function setLogSuffix(c: { set(key: "logSuffix", value: string): void }, suffix: string): void {
  c.set("logSuffix", suffix);
}

function loginRedirectPath(url: URL): string {
  const nextPath = `${url.pathname}${url.search}`;
  return `/login?redirectTo=${encodeURIComponent(nextPath)}`;
}

const SESSION_ACTIVITY_INTERVAL_MS = 60_000;

function isWriteContention(error: unknown): boolean {
  return error instanceof Error && "code" in error &&
    typeof error.code === "string" && /^(?:SQLITE_BUSY|SQLITE_LOCKED)(?:_|$)/.test(error.code);
}

function sessionActivity(touch: IdentityStore["touchSessionWithoutWaiting"]) {
  const activityAttempts = new Map<number, number>();
  return (session: SessionWithUserRow | null) => {
    const now = Date.now();
    const lastSeen = session ? Date.parse(session.last_seen_at) : now;
    if (session && (!Number.isFinite(lastSeen) || now - lastSeen >= SESSION_ACTIVITY_INTERVAL_MS) &&
        now - (activityAttempts.get(session.id) ?? -Infinity) >= SESSION_ACTIVITY_INTERVAL_MS) {
      // Expiry/revocation were checked above. Activity bookkeeping is best-effort,
      // not a reason to fail an otherwise authenticated read during worker writes.
      try {
        const current = touch(session.id);
        if (!current || current.token_hash !== session.token_hash || current.user_id !== session.user_id) return null;
        session = current;
      } catch (error) {
        if (!isWriteContention(error)) throw error;
      }
      activityAttempts.set(session.id, now);
      if (activityAttempts.size > 1024) activityAttempts.delete(activityAttempts.keys().next().value!);
    }
    return session;
  };
}

export function createRequestContextMiddleware({ identity }: {
  identity: Pick<IdentityStore, "getSessionByTokenHash" | "touchSessionWithoutWaiting">;
}): MiddlewareHandler<HttpEnv> {
  const record = sessionActivity(identity.touchSessionWithoutWaiting.bind(identity));
  const find = identity.getSessionByTokenHash.bind(identity);
  return async (c, next) => {
    const startedAt = Date.now();
    c.set("logSuffix", "");
    const session = record(resolveSessionFromRequest(c.req.raw, find));
    c.set("session", session);

    await next();

    if (session?.kind === "browser" && !c.req.header("authorization") && !c.res.headers.has("set-cookie")) {
      const current = resolveSessionFromRequest(c.req.raw, find);
      if (current?.id === session.id && current.user_id === session.user_id && current.kind === "browser") {
        c.header("Set-Cookie", buildSessionCookie(browserSessionTokenFromRequest(c.req.raw)!, c.req.raw));
      }
    }

    const elapsedMs = Date.now() - startedAt;
    const suffix = c.get("logSuffix");
    const logSuffix = suffix ? ` ${suffix}` : "";
    console.log(`[http] ${c.req.method} ${new URL(c.req.url).pathname} status=${c.res.status} ms=${elapsedMs}${logSuffix}`);
  };
}

export const requireAuthenticatedPageSession: MiddlewareHandler<HttpEnv> = async (c, next) => {
  if (getCurrentSession(c)) {
    await next();
    return;
  }
  return c.redirect(loginRedirectPath(new URL(c.req.url)), 303);
};

export const requireAuthenticatedRequest: MiddlewareHandler<HttpEnv> = async (c, next) => {
  if (getCurrentSession(c)) {
    await next();
    return;
  }
  return c.text("Unauthorized", 401, { "WWW-Authenticate": 'Bearer realm="podible"' });
};

export const requireAdminSession: MiddlewareHandler<HttpEnv> = async (c, next) => {
  const session = getCurrentSession(c);
  if (!session) {
    if (c.req.method === "GET") {
      return c.redirect(loginRedirectPath(new URL(c.req.url)), 303);
    }
    return c.text("Unauthorized", 401, { "WWW-Authenticate": 'Bearer realm="podible"' });
  }
  if (session.is_admin !== 1) {
    return c.text("Forbidden", 403);
  }
  await next();
};
