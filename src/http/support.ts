import { createSessionToken, hashSessionToken } from "../auth";
import { logout } from "../application/auth";
import type { IdentityStore } from "../db/identity-store";
import {
  buildPlexAuthUrl, checkPlexUserAccess, createEphemeralPlexIdentity, createPlexPin,
  exchangePlexPinForToken, fetchPlexUser,
} from "../plex";
import type { PlexJwk } from "../app-types";
import { capturePlexOwnerCredential } from "../plex-owner";
import type { AuthorizeApp, BrowserLogin, LoginResult } from "./login-contract";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../db/library-store";
import { identity as accounts, settings } from "../runtime/persistence/accounts";

const pinLifetime = 15 * 60_000;

export function bindBrowserLogin(db: Database, transaction: LibraryStore["transaction"]): BrowserLogin {
  const identity = accounts(db);
  const config = settings(db);
  const getSettings = config.ensureSettings.bind(config);
  const owner = {
    transaction, getSettings, updateSettings: config.updateSettings.bind(config),
    setJsonState: config.setJsonState.bind(config),
  };
  return {
    async start(forward: (pinId: number) => string) {
      const { auth } = getSettings();
      if (auth.mode !== "plex") return null;
      identity.deleteExpiredPlexLoginAttempts(new Date(Date.now() - pinLifetime).toISOString());
      const device = createEphemeralPlexIdentity(auth.plex.productName);
      const pin = await createPlexPin(device);
      identity.createPlexLoginAttempt({
        pinId: pin.id,
        clientIdentifier: device.clientIdentifier,
        publicJwkJson: JSON.stringify(device.publicJwk),
        privateKeyPkcs8: device.privateKeyPkcs8,
      });
      console.log(`[plex] created pin id=${pin.id} clientId=${device.clientIdentifier}`);
      return { pinId: pin.id, authUrl: buildPlexAuthUrl(device, pin.code, forward(pin.id)) };
    },
    async complete(pinId: number | null): Promise<LoginResult> {
      const settings = getSettings();
      if (settings.auth.mode !== "plex") return { kind: "error", error: "Plex sign-in is not enabled." };
      if (pinId === null) return { kind: "error", error: "Missing or invalid Plex PIN id." };
      const { productName, ownerToken, machineId } = settings.auth.plex;
      // The device and token stay with this PIN, not in a route or a polling result.
      return waitForPlexLoginResult({
        discard: () => identity.deletePlexLoginAttempt(pinId),
        attempt() {
          const row = identity.getPlexLoginAttempt(pinId);
          if (!row) return null;
          return {
            createdAt: row.created_at,
            async exchange() {
              const device = {
                productName, clientIdentifier: row.client_identifier,
                publicJwk: JSON.parse(row.public_jwk_json) as PlexJwk,
                privateKeyPkcs8: row.private_key_pkcs8,
              };
              const token = await exchangePlexPinForToken(device, pinId);
              return async () => {
                const user = await fetchPlexUser(settings, token, device.clientIdentifier);
                const existing = identity.listUsers("plex");
                const known = existing.find(u => u.provider_user_id === user.id);
                const admin = existing.find(u => u.is_admin === 1);
                return {
                  bootstrap: !existing.length, known: !!known, hasAdmin: !!admin,
                  owner: user.id === (admin?.provider_user_id ?? ""), admin: known?.is_admin === 1,
                  checkAccess: ownerToken && machineId ? () => checkPlexUserAccess(settings, user.id) : null,
                  signIn(isAdmin: boolean) {
                    return transaction(() => {
                      if (isAdmin) capturePlexOwnerCredential(owner, token, device);
                      const local = identity.upsertUser({
                        provider: "plex", providerUserId: user.id, username: user.username,
                        displayName: user.displayName, thumbUrl: user.thumbUrl, isAdmin,
                      });
                      const sessionToken = createSessionToken();
                      identity.createSession(local.id, hashSessionToken(sessionToken));
                      identity.deletePlexLoginAttempt(pinId);
                      return sessionToken;
                    });
                  },
                };
              };
            },
          };
        },
      });
    },
  };
}

type PlexLogin = {
  discard(): void;
  attempt(): {
    createdAt: string;
    exchange(): Promise<() => Promise<{
      bootstrap: boolean; known: boolean; hasAdmin: boolean; owner: boolean; admin: boolean;
      checkAccess: (() => Promise<boolean>) | null;
      signIn(isAdmin: boolean): string;
    }>>;
  } | null;
};

async function waitForPlexLoginResult(login: PlexLogin): Promise<LoginResult> {
  const fail = (error: string): LoginResult => ({ kind: "error", error });
  for (let count = 0; count < 20; count++) {
    const attempt = login.attempt();
    if (!attempt) return fail("This Plex login attempt is missing or has expired.");
    const age = Date.now() - Date.parse(attempt.createdAt);
    if (!Number.isFinite(age) || age > pinLifetime) {
      login.discard();
      return fail("This Plex login attempt has expired. Please try again.");
    }

    let identify;
    try {
      identify = await attempt.exchange();
    } catch (error) {
      const message = (error as Error).message || "";
      if (!message.includes("has not been claimed yet") && !message.includes("rate limited"))
        return fail(message || "Plex sign-in failed.");
      await Bun.sleep(3000);
      continue;
    }

    try {
      const user = await identify();
      let allowed = user.bootstrap;
      let denial = "This Plex user is not allowed on this Podible instance.";
      if (!user.bootstrap) {
        if (!user.checkAccess) {
          allowed = user.known;
          denial = "An admin needs to choose which Plex server controls Podible access first.";
        } else if (user.owner) {
          allowed = true;
        } else {
          try {
            allowed = await user.checkAccess();
          } catch {
            allowed = user.known;
            denial = "The Plex owner token has expired. An admin needs to re-link Plex before new users can sign in.";
          }
        }
      }
      if (!allowed) {
        login.discard();
        return fail(denial);
      }
      return { kind: "success", sessionToken: user.signIn(user.known ? user.admin : !user.hasAdmin) };
    } catch (error) {
      login.discard();
      return fail((error as Error).message || "Plex sign-in failed.");
    }
  }
  return fail("Timed out waiting for Plex sign-in.");
}

type AppLogin = {
  identity: Pick<IdentityStore, "deleteExpiredAppLoginAttempts" | "getAppLoginAttempt" | "createAuthCode">;
};

export function bindAppLogin({ identity }: AppLogin): AuthorizeApp {
  return (id: string | undefined, userId: number | undefined, complete: boolean) => {
    identity.deleteExpiredAppLoginAttempts(new Date().toISOString());
    const attempt = id && identity.getAppLoginAttempt(id);
    if (!attempt) return null;
    if (userId === undefined) return { kind: "login", id: attempt.id } as const;
    if (!complete) return { kind: "continue", id: attempt.id } as const;
    const code = createSessionToken();
    identity.createAuthCode({
      codeHash: hashSessionToken(code), userId, attemptId: attempt.id,
      expiresAt: new Date(Date.now() + 5 * 60_000).toISOString(),
    });
    return { kind: "callback", redirect: attempt.redirect_uri, state: attempt.state, code } as const;
  };
}

export function bindLogout(deleteSession: IdentityStore["deleteSession"]) {
  return (sessionId: number) => logout({ revokeCurrent: () => deleteSession(sessionId) });
}
