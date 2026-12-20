import { randomBytes } from "node:crypto";

import { createSessionToken, hashSessionToken } from "../auth";
import { z } from "zod";

import { defineMethod, defineRouter, type RpcMethodDefinition } from "./framework";
import {
  emptyParamsSchema,
  nonEmptyStringSchema,
  okResultSchema,
  sessionSummarySchema,
  userProfileSchema,
} from "./schemas";
import { RpcError, type RpcContext } from "./shared";
import type { Access } from "../runtime/store-ports";

type Identity = Access<"identity">["identity"];
type LoginAttempts = Access<"getSettings"> & {
  readonly identity: Pick<Identity, "deleteExpiredAppLoginAttempts" | "deleteExpiredAuthCodes" | "createAppLoginAttempt">;
};
type SessionExchange = {
  readonly identity: Pick<Identity, "consumeAuthCode" | "deleteAppLoginAttempt" | "deleteExpiredAuthCodes" | "createSession">;
};
type Logout = { readonly identity: Pick<Identity, "deleteSession"> };
export type AuthStores = LoginAttempts & SessionExchange & Logout;

export function createHelpMethod(
  getMethodsByName: () => Record<string, RpcMethodDefinition>
) {
  return defineMethod({
    auth: "public",
    readOnly: true,
    summary: "List available RPC methods with read-only flags and auth levels.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      name: z.string(),
      version: z.string(),
      methodCount: z.number().int().nonnegative(),
      methods: z.array(
        z.object({
          name: z.string(),
          readOnly: z.boolean(),
          auth: z.enum(["public", "user", "admin"]).nullable(),
          description: z.string().nullable(),
        })
      ),
    }),
    async handler() {
      const methodsByName = getMethodsByName();
      const methods = Object.keys(methodsByName)
        .sort()
        .map((name) => ({
          name,
          readOnly: Boolean(methodsByName[name]?.readOnly),
          auth: methodsByName[name]?.auth ?? null,
          description: methodsByName[name]?.summary ?? null,
        }));
      return {
        name: "podible-rpc",
        version: "v1",
        methodCount: methods.length,
        methods,
      };
    },
  });
}

export const authRouter = defineRouter({
  beginAppLogin: defineMethod({
    auth: "public",
    summary: "Create a short-lived app login attempt and return a browser authorize URL.",
    paramsSchema: emptyParamsSchema.extend({
      redirectUri: nonEmptyStringSchema,
    }),
    resultSchema: z.object({
      attemptId: z.string(),
      state: z.string(),
      authorizeUrl: z.string().url(),
      expiresAt: z.string(),
    }),
    async handler(ctx: RpcContext<LoginAttempts>, params) {
      const redirectUri = params.redirectUri.trim();
      const settings = ctx.repo.getSettings();
      if (!settings.auth.appRedirectURIs.includes(redirectUri)) {
        throw new RpcError(-32602, "redirectUri is not allowed");
      }
      const now = Date.now();
      ctx.repo.identity.deleteExpiredAppLoginAttempts(new Date(now).toISOString());
      ctx.repo.identity.deleteExpiredAuthCodes(new Date(now).toISOString());
      const attemptId = randomBytes(24).toString("base64url");
      const state = randomBytes(24).toString("base64url");
      const expiresAt = new Date(now + 10 * 60_000).toISOString();
      ctx.repo.identity.createAppLoginAttempt({
        id: attemptId,
        redirectUri,
        state,
        expiresAt,
      });
      const authorizeUrl = new URL(`/auth/app/${encodeURIComponent(attemptId)}`, ctx.request.url).toString();
      return {
        attemptId,
        state,
        authorizeUrl,
        expiresAt,
      };
    },
  }),

  exchange: defineMethod({
    auth: "public",
    summary: "Exchange a one-time app auth code for a Podible bearer token.",
    paramsSchema: emptyParamsSchema.extend({
      code: nonEmptyStringSchema,
    }),
    resultSchema: z.object({
      accessToken: z.string(),
      expiresAt: z.string().nullable(),
      user: userProfileSchema,
    }),
    async handler(ctx: RpcContext<SessionExchange>, params) {
      const consumed = ctx.repo.identity.consumeAuthCode(hashSessionToken(params.code.trim()));
      if (!consumed) {
        throw new RpcError(-32000, "Auth code is invalid or expired", { error: "not_found" });
      }
      ctx.repo.identity.deleteAppLoginAttempt(consumed.attempt_id);
      ctx.repo.identity.deleteExpiredAuthCodes(new Date().toISOString());
      const accessToken = createSessionToken();
      const session = ctx.repo.identity.createSession(consumed.user.id, hashSessionToken(accessToken), null, "app");
      return {
        accessToken,
        expiresAt: session.expires_at,
        user: {
          id: consumed.user.id,
          provider: consumed.user.provider,
          username: consumed.user.username,
          displayName: consumed.user.display_name,
          thumbUrl: consumed.user.thumb_url,
          isAdmin: consumed.user.is_admin === 1,
        },
      };
    },
  }),

  me: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Return the current authenticated user and session metadata.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      user: userProfileSchema,
      session: sessionSummarySchema,
    }),
    async handler(ctx: Pick<RpcContext, "session">) {
      const session = ctx.session;
      if (!session) {
        throw new RpcError(-32001, "Unauthorized");
      }
      return {
        user: {
          id: session.user_id,
          provider: session.provider,
          username: session.username,
          displayName: session.display_name,
          thumbUrl: session.thumb_url,
          isAdmin: session.is_admin === 1,
        },
        session: {
          kind: session.kind,
          expiresAt: session.expires_at,
        },
      };
    },
  }),

  logout: defineMethod({
    auth: "user",
    summary: "Invalidate the current authenticated session.",
    paramsSchema: emptyParamsSchema,
    resultSchema: okResultSchema,
    async handler(ctx: RpcContext<Logout>) {
      const session = ctx.session;
      if (!session) {
        throw new RpcError(-32001, "Unauthorized");
      }
      ctx.repo.identity.deleteSession(session.id);
      return { ok: true };
    },
  }),
});
