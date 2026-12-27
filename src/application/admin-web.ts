import { ApplicationError } from "./error";
import { CACHE_TTL, selectPlexServer } from "./plex-selection";

type Review = {
  transfers: number; files: number; unresolved: number;
  review: { id: string; evidence: string; label: string; size: number | null; torrent: boolean }[];
  items: { id: string; title: string }[];
};
type ReviewQuery = { query: string; offset: number };
type ReviewReader = { review(query: ReviewQuery): Review };

export function importReview(d: ReviewReader, input: ReviewQuery) {
  return d.review(input);
}

type Scan = { directory?: string; transmission: boolean };
export async function importInventory(d: ReviewReader & { scan(input: Scan): Promise<void> }, input: Scan) {
  await d.scan(input);
  return d.review({ query: "", offset: 0 });
}

type Match = { id: string; evidence: string; item: string };
export async function confirmImport(d: ReviewReader & { confirm(input: Match): Promise<void> }, input: Match) {
  await d.confirm(input);
  return d.review({ query: "", offset: 0 });
}

type Account = {
  id: number; provider: string; username: string; displayName: string | null; isAdmin: boolean;
  createdAt: string; updatedAt: string;
};
export function users(d: { accounts(): Account[] }) {
  return { users: d.accounts() };
}

type Server = { machineId: string; name: string; product: string; owned: boolean; sourceTitle: string | null };
type Owner = { ownerTokenConfigured: boolean; ownerTokenExpired: boolean | null; selectedMachineId: string | null };
type Discovery = {
  owner(): Owner;
  now(): number;
  cached(): { servers: Server[]; fetchedAtMs: number } | null;
  discover(): Promise<Server[]>;
  ownerChanged(): boolean;
};
type Listing = Owner & {
  authMode: "plex"; servers: Server[]; source: "fresh" | "cache" | "stale-cache" | "not-configured" | "unavailable";
  fetchedAt: string | null; error: string | null;
};

export async function plexServers(d: Discovery): Promise<Listing> {
  const owner = d.owner();
  const result: Listing = {
    authMode: "plex", ...owner, servers: [], source: owner.ownerTokenConfigured ? "unavailable" : "not-configured",
    fetchedAt: null, error: null,
  };
  if (!owner.ownerTokenConfigured) return result;
  const cached = d.cached();
  if (cached && d.now() - cached.fetchedAtMs < CACHE_TTL)
    return { ...result, servers: cached.servers, source: "cache", fetchedAt: new Date(cached.fetchedAtMs).toISOString() };
  try {
    result.servers = await d.discover();
    result.source = "fresh";
    result.fetchedAt = new Date(d.now()).toISOString();
  } catch {
    if (d.ownerChanged()) return { ...result, selectedMachineId: null, error: "Plex owner identity changed; reload server discovery." };
    result.error = "Plex server discovery failed; check the owner account connection and try again.";
    if (cached) {
      result.servers = cached.servers;
      result.source = "stale-cache";
      result.fetchedAt = new Date(cached.fetchedAtMs).toISOString();
    }
  }
  return result;
}

export async function selectServer(d: { selection(): Parameters<typeof selectPlexServer>[0] }, input: { machineId: string }) {
  const result = await selectPlexServer(d.selection(), input.machineId);
  switch (result.status) {
    case "selected": return { selectedMachineId: result.selectedMachineId };
    case "unlinked": throw new ApplicationError(-32602, "Link a Plex owner account before selecting a server");
    case "unavailable": throw new ApplicationError(-32000, "Plex server discovery failed; selection was not changed");
    case "invalid": throw new ApplicationError(-32602, "Select a server from the freshly verified Plex server list");
    case "changed": throw new ApplicationError(-32000, "Plex owner identity changed; reload server discovery before selecting");
  }
}

// Keep the wire method for clients displaying historical failures. An old
// dispatch ID cannot authorize new work on the current library.
export function retryCopyDispatch(_d: object, _input: { id: string }): never {
  throw new ApplicationError(-32602, "This saved check has retired. Start a cross-seed backfill to check current files.");
}
