import type { AppSettings } from "@podible/application/settings-schema";
import { decodePlexTokenExpiry, refreshPlexDeviceToken, type PlexClientIdentity } from "./plex";
import type { Access } from "./runtime/store-ports";
import { PLEX_OWNER_DEVICE_STATE } from "./db/settings-store";

type OwnerDevice = { clientIdentifier: string; kid: string; privateKeyPkcs8: string };
const refreshLeadMs = 24 * 60 * 60_000;

type OwnerWrite = Access<"updateSettings" | "setJsonState">;
type OwnerCapture = OwnerWrite & Access<"transaction" | "getSettings">;

function writeOwnerCredential(repo: OwnerWrite, settings: AppSettings, token: string, device: OwnerDevice): AppSettings {
  const updated = repo.updateSettings({ ...settings, auth: { ...settings.auth, plex: {
    ...settings.auth.plex, ownerToken: token, ownerClientIdentifier: device.clientIdentifier,
  } } });
  repo.setJsonState(PLEX_OWNER_DEVICE_STATE, device);
  return updated;
}

export function capturePlexOwnerCredential(repo: OwnerCapture, token: string, identity: PlexClientIdentity): AppSettings {
  const { clientIdentifier, privateKeyPkcs8, publicJwk: { kid } } = identity;
  return repo.transaction(() => writeOwnerCredential(repo, repo.getSettings(), token, { clientIdentifier, kid, privateKeyPkcs8 }));
}

export async function renewPlexOwnerToken(repo: OwnerCapture & Access<"getJsonState">, signal: AbortSignal): Promise<"not-due" | "relink-needed" | "superseded" | "renewed"> {
  const { productName, ownerToken, ownerClientIdentifier } = repo.getSettings().auth.plex;
  const expiry = decodePlexTokenExpiry(ownerToken);
  if (expiry.expiresInMs === null || expiry.expiresInMs > refreshLeadMs) return "not-due";
  const device = repo.getJsonState<OwnerDevice>(PLEX_OWNER_DEVICE_STATE);
  if (!device || device.clientIdentifier !== ownerClientIdentifier) return "relink-needed";

  const token = await refreshPlexDeviceToken({ productName, ...device }, signal);
  const renewed = decodePlexTokenExpiry(token);
  if (renewed.expiresInMs === null || renewed.expiresInMs <= refreshLeadMs) throw new Error("Plex did not return a fresh owner token");
  signal.throwIfAborted();
  return repo.transaction(() => {
    const current = repo.getSettings();
    if (current.auth.plex.ownerToken !== ownerToken || current.auth.plex.ownerClientIdentifier !== ownerClientIdentifier) return "superseded";
    writeOwnerCredential(repo, current, token, device);
    return "renewed";
  });
}
