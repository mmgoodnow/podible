import { defaultSettings } from "@podible/application/settings";
import { beginAppLogin, describeMethods, exchangeCode, logout } from "../../application/auth";
import { currentProfile, type ProfileFields } from "../../application/profile";
import { createSessionToken, hashSessionToken } from "../../auth";
import type { IdentityStore } from "../../db/identity-store";
import type { SettingsStore } from "../../db/settings-store";
import { authRouter, helpMethod } from "../../rpc/auth-router";
import { bind, bindPrivate, type RpcServices } from "./binding";

type Sources = Pick<SettingsStore, "readSettings" | "transaction"> & {
  identity: Pick<IdentityStore, "createAppLoginAttempt" | "deleteExpiredAppLoginAttempts" |
    "consumeAuthCode" | "deleteAppLoginAttempt" | "deleteExpiredAuthCodes" | "createSession" | "deleteSession">;
};

export function profileFields(row: ProfileFields): ProfileFields {
  const { user_id, provider, username, display_name, thumb_url, is_admin, kind, expires_at } = row;
  return { user_id, provider, username, display_name, thumb_url, is_admin, kind, expires_at };
}

export function bindings(source: Sources, _services: RpcServices, methods: Parameters<typeof describeMethods>[0]["methods"]) {
  const { routes } = authRouter;
  const { identity } = source;
  return [
    bind(helpMethod, describeMethods, () => ({ methods })),
    bind(routes.me, currentProfile, actor => actor.profileFields()),
    bind(routes.beginAppLogin, beginAppLogin, ({ requestOrigin }) => ({
      origin: requestOrigin,
      allowedRedirects: () => [...(source.readSettings() ?? defaultSettings()).auth.appRedirectURIs],
      record(attempt, now) {
        source.transaction(() => {
          identity.deleteExpiredAppLoginAttempts(now);
          identity.deleteExpiredAuthCodes(now);
          identity.createAppLoginAttempt(attempt);
        });
      },
    })),
    bindPrivate(routes.exchange, exchangeCode, (_, { code }) => {
      let accessToken: string;
      return {
        input: {},
        dependencies: {
          redeem() {
            return source.transaction(() => {
              const consumed = identity.consumeAuthCode(hashSessionToken(code));
              if (!consumed) return null;
              identity.deleteAppLoginAttempt(consumed.attempt_id);
              identity.deleteExpiredAuthCodes(new Date().toISOString());
              accessToken = createSessionToken();
              const session = identity.createSession(consumed.user.id, hashSessionToken(accessToken), null, "app");
              return currentProfile(profileFields(session));
            });
          },
        },
        present: result => ({ ...result, accessToken }),
      };
    }),
    bind(routes.logout, logout, actor => {
      const id = actor.sessionId();
      return { revokeCurrent() { identity.deleteSession(id); } };
    }),
  ];
}
