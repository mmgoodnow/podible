import { dbSql, sql, typedAll, typedGet, typedRun, typedIterate } from "@podible/database";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { torrentRecords } from "../db/lifecycle/transfers";
import { createHash } from "node:crypto";
import { realpathSync } from "node:fs";
import path from "node:path";
import { z } from "zod";
import { readTorrentAnnounces, rewriteTorrentAnnounces } from "./torrent";
import { torrentLocation, type TorrentRecord } from "@podible/lifecycle/registration";
import type { TransmissionRpc } from "./transmission-client";
import type { AppSettings } from "@podible/application/settings-schema";
import { managedRoots, rootIds, type RootId } from "./managed-roots";
import { managedPaths } from "./managed-storage";

type CacheRow = { key: string | null; provider: string | null; torrent_bytes: Uint8Array; updated_at: string };
const torrentSchema = z.object({
  id: z.number(), hashString: z.string(), downloadDir: z.string(), labels: z.array(z.string()), trackerList: z.string(),
});
const fields = Object.keys(torrentSchema.shape);
export class TrackerRotationError extends Error {}
const trackerTiers = (value: string) => value.trim().split("\n\n").map(tier => tier.split("\n"));
const renderTiers = (tiers: string[][]) => tiers.map(tier => tier.join("\n")).join("\n\n");
const urls = ({ primary, tiers }: ReturnType<typeof readTorrentAnnounces>) => [...new Set([
  ...(primary === null ? [] : [primary]), ...tiers.flat(),
])];
const safeUrl = (value: string) => {
  try {
    const url = new URL(value);
    return !/[\s\x00-\x1f\x7f]/.test(value) && ["http:", "https:", "udp:"].includes(url.protocol) &&
      Boolean(url.hostname) && !url.username && !url.password && !url.hash;
  } catch { return false; }
};
const effectiveTiers = ({ primary, tiers }: ReturnType<typeof readTorrentAnnounces>) =>
  tiers.length ? tiers : primary ? [[primary]] : [];
export function announceDigest(trackerList: string) {
  // The order of backups within a tier is not stable across clients.
  return createHash("sha256").update(renderTiers(trackerTiers(trackerList).map(tier => tier.sort()))).digest("hex");
}
export function usableAnnounces(bytes: Uint8Array) {
  const announces = readTorrentAnnounces(bytes), tiers = effectiveTiers(announces), list = renderTiers(tiers);
  if (!list || !urls(announces).every(safeUrl) || new Set(tiers.flat()).size !== tiers.flat().length)
    throw new TrackerRotationError("Cached torrent has no usable announce list");
  return { announces, digest: announceDigest(list), list };
}

export function trackerRotationRoots(settings: AppSettings) {
  const roots: Partial<Record<RootId, string>> = {};
  for (const id of rootIds) {
    const profile = managedRoots[id], root = profile.storageRoot(settings);
    try {
      const managed = profile.layout === "library" ? realpathSync(root) : root;
      if (path.isAbsolute(managed)) roots[id] = managedPaths(id, managed).downloadRoot;
    } catch { /* No verified root. */ }
  }
  return roots;
}

export async function rotateTrackerAnnounces(input: {
  db: Database; rpc: Pick<TransmissionRpc, "call">; clientId: string; provider: string; apply: boolean;
  roots: Partial<Record<RootId, string>>;
  confirmed?: { donor: CacheRow; digest: string; previous: string[]; assertCurrent: () => void };
  maxWrites?: number;
}) {
  const { db, rpc, clientId, provider, apply, roots, confirmed } = input;
  const cache = dbSql.selectFrom("torrent_cache").select(["key", "provider", "torrent_bytes", "updated_at"]);
  const byProvider = cache.where("provider", "=", provider);
  const newest = byProvider.orderBy("updated_at desc").orderBy(sql`rowid`, "desc").limit(1);
  const donor = confirmed?.donor ?? typedGet(db, newest);
  if (!donor) throw new TrackerRotationError("No cached metainfo for that provider");
  const { announces, list: target, digest } = usableAnnounces(donor.torrent_bytes);
  if (confirmed && confirmed.digest !== digest) throw new TrackerRotationError("Confirmed announce evidence changed");
  const newUrls = urls(announces);

  const result = { donorFetchedAt: donor.updated_at, trackerUrls: newUrls.length,
    cached: 0, registered: 0, skippedCache: 0, skippedRegistrations: 0, remaining: false };
  // URLs are credential-bearing evidence, not hostname aliases. Never log them.
  const owned = new Set<string>(), other = new Set<string>();
  for (const row of typedIterate(db, cache)) {
    try {
      for (const url of urls(readTorrentAnnounces(row.torrent_bytes))) (row.provider === provider ? owned : other).add(url);
    } catch {
      if (row.provider === provider) result.skippedCache++;
    }
  }
  if (newUrls.some(url => other.has(url)))
    throw new TrackerRotationError("Newest announce list is also attributed to another provider");
  const belongs = (list: string[], fingerprint: string) => list.length > 0 &&
    list.every(url => !other.has(url) && (confirmed || owned.has(url))) &&
    (!confirmed || confirmed.previous.includes(fingerprint));

  const rows = z.array(torrentSchema).parse((await rpc.call("torrent-get", { fields })).torrents);
  const binding = (hash: string) => typedGet(db, sql<TorrentRecord>`SELECT * FROM ${sql.raw(torrentRecords)} WHERE client_id=${clientId} AND native_id=${hash}`);
  function isOwned(row: z.infer<typeof torrentSchema>) {
    const hash = row.hashString;
    if (!/^[a-f0-9]{40}$/.test(hash)) return false;
    const record = binding(hash);
    if (record?.backend !== "transmission") return false;
    const { rootId, relativePath } = torrentLocation(JSON.parse(record.location_json));
    if (!Object.hasOwn(managedRoots, rootId)) return false;
    const tag = managedRoots[rootId as RootId].label, root = roots[rootId as RootId];
    return root !== undefined && path.isAbsolute(root) && (!record.root_path || record.root_path === root) &&
      record.ownership_tag === tag && row.labels.includes(tag) &&
      !/[\\\x00-\x1f]/.test(relativePath) && relativePath.split("/").every(p => p && p !== "." && p !== "..") &&
      row.downloadDir === path.join(root, relativePath);
  }
  function assertDonorUnchanged() {
    if (confirmed) return confirmed.assertCurrent();
    const latest = typedGet(db, newest);
    if (!latest || latest.key !== donor!.key || latest.updated_at !== donor!.updated_at ||
        !Buffer.from(latest.torrent_bytes).equals(donor!.torrent_bytes))
      throw new TrackerRotationError("Newest metainfo changed during rotation; preview again");
  }
  const read = async (hash: string) => z.array(torrentSchema).max(1).parse(
    (await rpc.call("torrent-get", { ids: [hash], fields })).torrents,
  )[0];

  // Leave old cache provenance available for a retry until all client writes are acknowledged.
  for (const row of rows) {
    if (!row.trackerList.trim()) continue;
    const fingerprint = announceDigest(row.trackerList);
    if (fingerprint === digest) continue;
    const current = trackerTiers(row.trackerList).flat();
    if (!current.some(url => owned.has(url)) && !confirmed?.previous.includes(fingerprint)) continue;
    if (!belongs(current, fingerprint) || !isOwned(row)) { result.skippedRegistrations++; continue; }
    if (result.registered >= (input.maxWrites ?? Infinity)) return { ...result, remaining: true };
    if (apply) {
      const fresh = await read(row.hashString);
      if (!fresh || fresh.hashString !== row.hashString || fresh.id !== row.id ||
          fresh.trackerList !== row.trackerList || !isOwned(fresh))
        throw new TrackerRotationError("Registration changed during rotation; preview again");
      assertDonorUnchanged();
      await rpc.call("torrent-set", { ids: [row.hashString], trackerList: target });
      const changed = await read(row.hashString);
      if (!changed || changed.hashString !== row.hashString || changed.id !== row.id ||
          announceDigest(changed.trackerList) !== digest || !isOwned(changed))
        throw new TrackerRotationError("Transmission did not confirm the tracker change; preview again");
    }
    result.registered++;
  }

  // Keep timestamps as fetch provenance. Only replace bytes for cache rows still matching the scan.
  for (const { key } of typedAll(db, dbSql.selectFrom("torrent_cache").select("key").where("provider", "=", provider))) {
    const row = typedGet(db, byProvider.where("key", "=", key));
    if (!row) continue;
    let previous;
    try { previous = readTorrentAnnounces(row.torrent_bytes); } catch { continue; }
    if (JSON.stringify(previous) === JSON.stringify(announces)) continue;
    if (!belongs(urls(previous), announceDigest(renderTiers(effectiveTiers(previous))))) { result.skippedCache++; continue; }
    if (result.cached >= (input.maxWrites ?? Infinity)) return { ...result, remaining: true };
    if (apply) {
      const torrent_bytes = rewriteTorrentAnnounces(row.torrent_bytes, announces);
      immediateTransaction(db, assertDonorUnchanged, () => {
        if (typedRun(db, dbSql.updateTable("torrent_cache").set({ torrent_bytes })
          .where("key", "=", row.key).where("provider", "=", provider)
          .where("torrent_bytes", "=", row.torrent_bytes).where("updated_at", "=", row.updated_at)).changes !== 1)
          throw new TrackerRotationError("Cached metainfo changed during rotation; preview again");
      });
    }
    result.cached++;
  }
  return result;
}
