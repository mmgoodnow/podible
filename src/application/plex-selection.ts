import { createHash } from "node:crypto";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { PlexServerDevice } from "../plex";

export const machineId = z.string().min(1).max(256).regex(/^[a-zA-Z0-9._:-]+$/);
export const serverSchema = z.object({ machineId, name: z.string(), product: z.string(), owned: z.boolean(), sourceTitle: z.string().nullable() });
type PublicServer = z.infer<typeof serverSchema>;
const CACHE_KEY = "plex_server_devices";
export const CACHE_TTL = 5 * 60_000;
const cacheSchema = z.object({ ownerTokenHash: z.string(), fetchedAtMs: z.number().int().nonnegative().safe(), servers: z.array(serverSchema) });
const tokenHash = (token: string) => createHash("sha256").update(token).digest("hex");

export function labelSanitizer(settings: AppSettings) {
  const secrets: string[] = [];
  const visit = (value: unknown, key = "") => {
    if (typeof value === "string" && value && /token|password|secret|api.?key|private.?key/i.test(key)) secrets.push(value);
    else if (value && typeof value === "object") for (const [name, child] of Object.entries(value)) visit(child, name);
  };
  visit(settings);
  return (value: string) => {
    let result = value.replace(/https?:\/\/\S+/gi, "[redacted URL]")
      .replace(/(?:bearer|basic)\s+\S+/gi, "[redacted credential]")
      .replace(/((?:api[_-]?key|token|password|secret)\s*[:=]\s*)[^\s,;]+/gi, "$1[redacted]")
      .replace(/[\x00-\x1f\x7f]/g, " ");
    for (const secret of secrets) result = result.split(secret).join("[redacted]");
    return result.slice(0, 300);
  };
}

export function publicServers(devices: readonly PublicServer[], settings: AppSettings): PublicServer[] {
  const label = labelSanitizer(settings);
  // A duplicate identity is not an exact match, even after a cache round trip.
  const seen = new Set<string>(), ambiguous = new Set<string>();
  for (const { machineId: id } of devices) {
    if (seen.has(id)) ambiguous.add(id);
    seen.add(id);
  }
  return devices.filter((device) => machineId.safeParse(device.machineId).success &&
    label(device.machineId) === device.machineId && !ambiguous.has(device.machineId))
    .map((device) => ({ machineId: device.machineId, name: label(device.name), product: label(device.product),
      owned: device.owned, sourceTitle: device.sourceTitle === null ? null : label(device.sourceTitle) }));
}

export function cachedServers(repo: Pick<PlexSelectionStore, "getJsonState">, settings: AppSettings, now: number) {
  const parsed = cacheSchema.safeParse(repo.getJsonState(CACHE_KEY));
  if (!parsed.success || parsed.data.ownerTokenHash !== tokenHash(settings.auth.plex.ownerToken) || parsed.data.fetchedAtMs > now) return null;
  return { ...parsed.data, servers: publicServers(parsed.data.servers, settings) };
}
export function storeServers(repo: Pick<PlexSelectionStore, "setJsonState">, settings: AppSettings, servers: PublicServer[], now: number) {
  repo.setJsonState(CACHE_KEY, { ownerTokenHash: tokenHash(settings.auth.plex.ownerToken), fetchedAtMs: now, servers });
}

type Selection =
  | { status: "selected"; selectedMachineId: string }
  | { status: "unlinked" | "unavailable" | "changed" | "invalid" };

export type PlexSelectionStore = {
  readSettings(): AppSettings | null;
  selectPlexMachine(ownerToken: string, machineId: string): boolean;
  getJsonState(key: string): unknown;
  setJsonState(key: string, value: unknown): void;
  transaction(work: () => Selection): Selection;
};

// Keep credentials and the full settings document behind the binding. Fresh
// verification can wait on Plex, but never while holding SQLite's write lock.
export function bindPlexSelection(store: PlexSelectionStore,
  fetchServers?: (settings: AppSettings) => Promise<PlexServerDevice[]>, now = Date.now) {
  const initial = store.readSettings();
  const token = initial?.auth.plex.ownerToken;
  let fetched: PublicServer[] | undefined;
  return {
    linked: !!token,
    discover: fetchServers && initial ? async () => {
      fetched = (await fetchServers(initial)).filter(server => server.provides.includes("server"));
    } : undefined,
    commit(id: string) {
      return store.transaction(() => {
        const current = store.readSettings();
        if (!current || !token || current.auth.plex.ownerToken !== token) return { status: "changed" };
        const time = now();
        const cache = fetchServers ? null : cachedServers(store, current, time);
        const servers = fetched ? publicServers(fetched, current)
          : cache && time - cache.fetchedAtMs < CACHE_TTL ? cache.servers : [];
        if (!servers.some(server => server.machineId === id)) return { status: "invalid" };
        if (!store.selectPlexMachine(token, id)) return { status: "changed" };
        if (fetched) storeServers(store, current, servers, time);
        return { status: "selected", selectedMachineId: id };
      });
    },
  };
}

export async function selectPlexServer(access: ReturnType<typeof bindPlexSelection>, id: string): Promise<Selection> {
  if (!machineId.safeParse(id).success) return { status: "invalid" };
  if (!access.linked) return { status: "unlinked" };
  try {
    await access.discover?.();
  } catch {
    return { status: "unavailable" };
  }
  return access.commit(id);
}
