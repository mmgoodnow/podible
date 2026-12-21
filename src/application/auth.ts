import { randomBytes } from "node:crypto";
import { ApplicationError } from "./error";
import type { CurrentProfile } from "./profile";

type Description = {
  name: string;
  auth: "public" | "user" | "admin";
  readOnly: boolean;
  description: string;
};

export function describeMethods({ methods }: { methods: readonly Description[] }) {
  return { name: "podible-rpc", version: "v1", methodCount: methods.length, methods: [...methods] };
}

type LoginAttempt = { id: string; redirectUri: string; state: string; expiresAt: string };
type AppLogin = {
  origin: string;
  allowedRedirects(): readonly string[];
  record(attempt: LoginAttempt, now: string): void;
};

export function beginAppLogin(d: AppLogin, { redirectUri }: { redirectUri: string }) {
  if (!d.allowedRedirects().includes(redirectUri)) {
    throw new ApplicationError(-32602, "redirectUri is not allowed");
  }
  const now = Date.now();
  const attemptId = randomBytes(24).toString("base64url");
  const state = randomBytes(24).toString("base64url");
  const expiresAt = new Date(now + 10 * 60_000).toISOString();
  d.record({ id: attemptId, redirectUri, state, expiresAt }, new Date(now).toISOString());
  return { attemptId, state, expiresAt, authorizeUrl: new URL("/auth/app/" + attemptId, d.origin).href };
}

export function exchangeCode(d: { redeem(): CurrentProfile | null }) {
  const profile = d.redeem();
  if (!profile) {
    throw new ApplicationError(-32000, "Auth code is invalid or expired", { error: "not_found" });
  }
  return { user: profile.user, expiresAt: profile.session.expiresAt };
}

export function logout({ revokeCurrent }: { revokeCurrent(): void }) {
  revokeCurrent();
  return { ok: true as const };
}
