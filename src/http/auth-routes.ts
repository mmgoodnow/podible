import { Hono, type Context } from "hono";

import { buildSessionCookie, clearSessionCookie } from "../auth";
import { sanitizeRedirectPath } from "./common";
import { getCurrentSession, type HttpEnv } from "./middleware";
import type { bindBrowserLogin, bindAppLogin, bindLogout } from "./support";

function plexResultRedirect(c: Context<HttpEnv>, result: { ok: boolean; redirectTo: string | null; error?: string | null }): Response {
  const query = new URLSearchParams({ ok: result.ok ? "1" : "0", redirectTo: sanitizeRedirectPath(result.redirectTo) ?? "/" });
  if (!result.ok) query.set("error", result.error || "Plex sign-in failed.");
  return c.redirect(`/login/plex/result?${query}`, 303);
}

export function createLoginRoutes(login: ReturnType<typeof bindBrowserLogin>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", async (c, next) => {
    c.header("Cache-Control", "no-store");
    await next();
  });

  app.post("/plex/start", async (c) => {
    const redirectTo = sanitizeRedirectPath(c.req.query("redirectTo"));
    try {
      const result = await login.start(pinId => {
        const forward = new URL(c.req.url);
        forward.pathname = "/login/plex/complete";
        forward.search = "";
        forward.searchParams.set("pinId", String(pinId));
        if (redirectTo) forward.searchParams.set("redirectTo", redirectTo);
        return forward.toString();
      });
      if (!result) return c.json({ error: "Plex sign-in is not enabled." }, 403);
      return c.json(result);
    } catch (error) {
      return c.json({ error: (error as Error).message || "Unable to start Plex sign-in." }, 502);
    }
  });

  app.get("/plex/complete", async (c) => {
    const redirectTo = sanitizeRedirectPath(c.req.query("redirectTo"));
    const rawPinId = c.req.query("pinId") ?? "";
    const pinId = Number(rawPinId);
    const result = await login.complete(/^[1-9]\d*$/.test(rawPinId) && Number.isSafeInteger(pinId) ? pinId : null);
    const response = plexResultRedirect(c, {
      ok: result.kind === "success",
      redirectTo: result.kind === "success" ? redirectTo : "/login",
      error: result.kind === "error" ? result.error : null,
    });
    if (result.kind === "success") {
      response.headers.append("Set-Cookie", buildSessionCookie(result.sessionToken, c.req.raw));
    }
    return response;
  });

  return app;
}

export function createLogoutRoutes(revoke: ReturnType<typeof bindLogout>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.post("/", (c) => {
    const currentSession = getCurrentSession(c);
    if (currentSession) {
      revoke(currentSession.id);
    }
    const response = c.redirect("/login?notice=Signed%20out.", 303);
    response.headers.append("Set-Cookie", clearSessionCookie(c.req.raw));
    return response;
  });

  return app;
}

export function createAppAuthRoutes(authorize: ReturnType<typeof bindAppLogin>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", async (c, next) => {
    c.header("Cache-Control", "no-store");
    await next();
  });
  app.get("/:attemptId", (c) => handleAppLogin(authorize, c, false));
  app.get("/:attemptId/complete", (c) => handleAppLogin(authorize, c, true));
  return app;
}

function handleAppLogin(authorize: ReturnType<typeof bindAppLogin>, c: Context<HttpEnv>, isComplete: boolean): Response {
  const result = authorize(c.req.param("attemptId"), getCurrentSession(c)?.user_id, isComplete);
  if (!result) {
    return c.redirect(`/login?error=${encodeURIComponent("This app sign-in attempt is missing or has expired.")}`, 303);
  }
  if (result.kind === "callback") {
    const callbackUrl = new URL(result.redirect);
    callbackUrl.searchParams.set("code", result.code);
    callbackUrl.searchParams.set("state", result.state);
    return c.redirect(callbackUrl.toString(), 302);
  }
  const complete = `/auth/app/${encodeURIComponent(result.id)}/complete`;
  if (result.kind === "login") {
    const query = new URLSearchParams({ inline: "1", redirectTo: complete });
    return c.redirect(`/login?${query}`, 303);
  }
  return c.redirect(complete, 303);
}
