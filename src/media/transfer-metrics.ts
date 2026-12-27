import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import { publishedBooks } from "../db/lifecycle/book-editions";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { bookRegistrationSql, sharedVideoTransfers } from "../db/lifecycle/transfer-links";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { createHash } from "node:crypto";
import { z } from "zod";
import { transferMetricsStatusSchema, transferMetricsStatusParamsSchema, type TransferMetricsStatus } from "./transfer-metrics-types";
import { metainfoTrackerIdentity, normalizeTrackerHost } from "./tracker-identity";
export { normalizeTrackerHost } from "./tracker-identity";
import { crossSeedOrigin, crossSeedOrigins, type CrossSeedReceipt } from "./cross-seed-state";

export type MetricContent = { media: "audio" | "ebook" | "movie" | "tv"; targetId: number; title: string; href: string };
export type MetricRecord = {
  device?: string;
  swarm?: {copies:number;waiting:number};
  id: number; observedAt: string; verified: boolean; state: string; sizeBytes: number | null; bytesDone: number | null;
  uploadedEver: number | null; downloadedEver: number | null; uploadedBytes: number | null; downloadedBytes: number | null;
  uploadBytesPerSecond: number | null; downloadBytesPerSecond: number | null; seedSeconds: number | null;
  complete: boolean; crossSeed: boolean; resets: number; attributionStable: boolean; contents: MetricContent[];
  seedSecondsRaw?: number | null;
  trackers: { host: string; state: "healthy" | "error" | "unknown" }[];
};
export type MetricInventory = { id: number; client_id: string; native_id: string; location_json: string;
  ownership_tag: string | null; root_path: string | null; root_token: string | null;
  book_id: number | null; release_ids: string | null; offer_key: string };
export const metricDigest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
export function advanceTransferCounter(previousRaw: number | null, previousTotal: number | null, raw: number | null) {
  if (raw === null) return previousTotal;
  if (previousRaw === null || previousTotal === null) return raw;
  return previousTotal + (raw >= previousRaw ? raw - previousRaw : raw);
}
const sum = (values: (number | null)[]) => values.some(n => n === null) ? null : values.reduce<number>((a, b) => a + b!, 0);
const trackerCacheCursor = "transfer-metrics:tracker-cache-source-cursor";
// Retirement keeps the binding and historical counters, but the daemon no longer
// has a record to sample. Pending or ambiguous removals still require observation.
const liveTorrent = `NOT EXISTS (
  SELECT 1 FROM lifecycle_removals a WHERE json_extract(a.value_json,'$.phase')='retired'
    AND json_extract(a.value_json,'$.clientId')=t.client_id
    AND json_extract(a.value_json,'$.infoHash')=t.native_id
)`;
function safeTrackerName(name: string) {
  return name.trim() && name.length <= 100 && !/[\x00-\x1f]|:\/\//.test(name);
}

function trackerSource(provider: string, downloadUrl?: string, prowlarrUrl?: string | null) {
  const base = prowlarrUrl ? URL.parse(prowlarrUrl) : null;
  const download = downloadUrl ? URL.parse(downloadUrl) : null;
  if (base && download && /^https?:$/.test(base.protocol) && base.origin === download.origin) {
    const prefix = base.pathname.replace(/\/+$/, "") + "/";
    const match = download.pathname.startsWith(prefix) && /^(\d+)\/download\/?$/.exec(download.pathname.slice(prefix.length));
    if (match) return metricDigest(["prowlarr", base.origin, prefix, match[1]]);
  }
  return metricDigest(["provider", provider.toLowerCase()]);
}

/** Sanitized domain telemetry only; no execution state, torrent URLs or daemon credentials. */
export class TransferMetricsRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {},
    private jobState: (id: number) => { status: string } | null = () => null,
    private prowlarrUrl: () => string | null = () => null) {}
  inventory(after = 0, limit = 100): MetricInventory[] {
    const { registrations } = this.sources;
    return typedAll(this.db, sql<MetricInventory>`SELECT t.registration_id AS id,t.client_id,t.native_id,t.location_json,t.ownership_tag,t.root_path,t.root_token,t.offer_key,
      b.book_id,b.release_ids FROM lifecycle_transfers t LEFT JOIN ${sql.raw(registrations)} b ON b.torrent_id=t.registration_id
      WHERE t.registration_id>${after} AND ${sql.raw(liveTorrent)} ORDER BY t.registration_id LIMIT ${limit}`);
  }
  inventoryCount() {
    return typedGet(this.db, sql<{ n: number }>`SELECT COUNT(*) AS n FROM lifecycle_transfers t WHERE t.registration_id IS NOT NULL AND ${sql.raw(liveTorrent)}`)!.n;
  }
  record(id: number): MetricRecord | null {
    const row = typedGet(this.db, dbSql.selectFrom("transfer_metric_records").select("snapshot_json").where("torrent_id", "=", id));
    return row ? JSON.parse(row.snapshot_json) : null;
  }
  writeRecord(expected: MetricInventory, record: MetricRecord) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      const current = this.inventory(expected.id - 1, 1)[0];
      if (!current || metricDigest(current) !== metricDigest(expected)) return;
      const previous = this.record(record.id);
      if (previous && previous.observedAt >= record.observedAt) return;
      typedRun(this.db, dbSql.insertInto("transfer_metric_records").values({
        torrent_id: record.id, binding_digest: metricDigest(expected), observed_at: record.observedAt, snapshot_json: JSON.stringify(record),
      }).onConflict(oc => oc.column("torrent_id").doUpdateSet(eb => ({
        binding_digest: eb.ref("excluded.binding_digest"), observed_at: eb.ref("excluded.observed_at"), snapshot_json: eb.ref("excluded.snapshot_json"),
      }))));
    });
  }
  receipts(): CrossSeedReceipt[] {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_reuse_operations").select("value_json")).map(row => JSON.parse(row.value_json));
  }
  // A collector reuses this repo for its entire inventory page.
  private contentSources?: ReturnType<TransferMetricsRepo["catalogSources"]>;
  private get sources() { return this.contentSources ??= this.catalogSources(); }
  private catalogSources() {
    const { moviePolicies, tvPolicies } = publicationSql();
    const transfers = sharedVideoTransfers;
    return { registrations: bookRegistrationSql(), moviePolicies, tvPolicies,
      refs: (id: number) => sql`SELECT target_id,'movie' FROM ${sql.raw(transfers("movie"))} WHERE torrent_id=${id}
        UNION SELECT target_id,'tv' FROM ${sql.raw(transfers("tv"))} WHERE torrent_id=${id}` };
  }
  contents(row: MetricInventory, receipt?: CrossSeedReceipt): MetricContent[] {
    const scope = receipt?.command.scope;
    if (scope && (scope.media === "audio" || scope.media === "ebook")) {
      const { media, targetId } = scope;
      const book = typedGet(this.db, dbSql.selectFrom("books").select("title").where("id", "=", targetId));
      return book ? [{ media, targetId, title: book.title, href: `/book/${targetId}` }] : [];
    }
    const { moviePolicies, tvPolicies, refs } = this.sources;
    if (!scope && row.book_id !== null) {
      return typedAll(this.db, sql<{ title:string; media:"audio"|"ebook"; targetId:number }>`SELECT DISTINCT b.title,r.media_type AS media,b.id AS targetId FROM books b JOIN book_offers r ON r.book_id=b.id
         WHERE r.id IN (SELECT value FROM json_each(${row.release_ids})) AND b.id=${row.book_id} ORDER BY media`)
        .map(item => ({ ...item, href: `/book/${item.targetId}` }));
    }
    const references = scope ? sql`VALUES (${scope.targetId},${scope.media})` : refs(row.id);
    return typedAll(this.db, sql<MetricContent>`
      WITH refs(targetId,media) AS (${references})
      SELECT r.*,json_extract(m.metadata_json,'$.title') AS title,'/movies/' || m.tmdb_id AS href
      FROM refs r JOIN ${sql.raw(moviePolicies)} t ON t.id=r.targetId JOIN movies m ON m.id=t.movie_id WHERE r.media='movie'
      UNION ALL
      SELECT r.*,json_extract(e.metadata_json,'$.title'),'/tv/library/' || e.id
      FROM refs r JOIN ${sql.raw(tvPolicies)} t ON t.id=r.targetId JOIN tv_entries e ON e.id=t.entry_id WHERE r.media='tv'
      ORDER BY targetId,media`);
  }
  learnMetainfo(bytes: Uint8Array, provider: string | null, now = new Date().toISOString(), downloadUrl?: string) {
    immediateTransaction(this.db, this.beforeWrite, () =>
      this.learnTrackerEvidence(bytes, provider, now, downloadUrl, downloadUrl ? this.prowlarrUrl() : null));
  }
  private learnTrackerEvidence(bytes: Uint8Array, provider: string | null, now: string, downloadUrl?: string, prowlarrUrl?: string | null) {
    if (!provider || !safeTrackerName(provider)) return;
    const { hosts, privateTorrent } = metainfoTrackerIdentity(bytes);
    const source = trackerSource(provider.trim(), downloadUrl, prowlarrUrl);
    // Private providers can publish backup announce aliases. Public multi-tracker lists are not identity evidence.
    for (const host of hosts) this.saveInference(host, privateTorrent || hosts.length === 1 ? provider : null, now, source);
  }
  /** Gradual local backfill; never downloads metainfo or scans the filesystem on a dashboard read. */
  learnCachedTrackers(now: string) {
    immediateTransaction(this.db, this.beforeWrite, () => this.learnCachedPage(now));
  }
  private learnCachedPage(now: string) {
    const state = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", trackerCacheCursor));
    const after = state ? JSON.parse(state.value_json) as string | null : "";
    if (after === null) return;
    const prowlarrUrl = this.prowlarrUrl();
    const rows = typedAll(this.db, dbSql.selectFrom("torrent_cache").select(["key", "provider", sql<number>`length(torrent_bytes)`.as("size")])
      .where("key", ">", after).orderBy("key").limit(100));
    let processed = 0, budget = 0, last = after;
    for (const row of rows) {
      if (processed && budget + row.size > 16 * 1024 * 1024) break;
      processed++; last = row.key!;
      if (!row.provider || row.size > 8 * 1024 * 1024) continue;
      const cached = typedGet(this.db, dbSql.selectFrom("torrent_cache").select(["torrent_bytes","url","updated_at"]).where("key", "=", row.key))!;
      this.learnTrackerEvidence(cached.torrent_bytes, row.provider, cached.updated_at, cached.url, prowlarrUrl);
      budget += row.size;
    }
    const next = processed < rows.length || rows.length === 100 ? last : null;
    this.saveState(trackerCacheCursor, next, now);
  }
  private saveState(key: string, value: unknown, now: string) {
    typedRun(this.db, dbSql.insertInto("app_state").values({
      key, value_json: JSON.stringify(value), updated_at: now,
    }).onConflict(oc => oc.column("key").doUpdateSet(eb => ({
      value_json: eb.ref("excluded.value_json"), updated_at: eb.ref("excluded.updated_at"),
    }))));
  }
  inferTracker(host: string, name: string | null, now: string, source?: string) {
    immediateTransaction(this.db, this.beforeWrite, () => this.saveInference(host, name, now, source));
  }
  private saveInference(host: string, name: string | null, now: string, source?: string) {
    if (name !== null && !safeTrackerName(name)) return;
    host = normalizeTrackerHost(host);
    if (name === null) {
      typedRun(this.db, dbSql.insertInto("transfer_tracker_mappings").orIgnore().values({ hostname: host, inferred_name: null, updated_at: now }));
      return;
    }
    const label = name.trim(), id = source ?? trackerSource(label);
    const key = `transfer-metrics:tracker-sources:${host}`;
    const saved = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", key));
    const evidence = saved ? JSON.parse(saved.value_json) as Record<string, { label: string; at: string }> : {};
    const previous = evidence[id];
    // Replaying older cache entries cannot undo a provider rename.
    if (!previous || now > previous.at || (now === previous.at && label < previous.label)) {
      evidence[id] = { label, at: now };
      this.saveState(key, evidence, now);
    }
    const names = Object.values(evidence).sort((a, b) => b.at.localeCompare(a.at) || a.label.localeCompare(b.label));
    const preferred = names[0]!.label;
    const inferred = names.every(entry => entry.label.toLowerCase() === preferred.toLowerCase()) ? preferred : "";
    typedRun(this.db, dbSql.insertInto("transfer_tracker_mappings").values({
      hostname: host, inferred_name: inferred, updated_at: names[0]!.at,
    }).onConflict(oc => oc.column("hostname").doUpdateSet(eb => ({
      inferred_name: eb.ref("excluded.inferred_name"), updated_at: eb.ref("excluded.updated_at"),
    })).whereRef("transfer_tracker_mappings.inferred_name", "is not", "excluded.inferred_name")));
  }
  mappings() {
    return (typedAll(this.db, dbSql.selectFrom("transfer_tracker_mappings").select(["hostname","inferred_name"]).orderBy("hostname")))
      .map(row => ({ host: row.hostname, name: row.inferred_name || "Unknown tracker",
        source: row.inferred_name ? "inferred" as const : "unknown" as const }));
  }
  finishCollection(now: string, unavailableReason: string | null) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      const previous = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", "transfer-metrics:collection"));
      if (previous && JSON.parse(previous.value_json).at > now) return;
      const since = previous ? JSON.parse(previous.value_json).since ?? JSON.parse(previous.value_json).at : now;
      this.saveState("transfer-metrics:collection", { at: now, since, unavailableReason }, now);
      const snapshot = this.status({ hours: 24 }, Date.parse(now));
      for (const resolution of ["raw", "hourly"]) {
        const bucket = now.slice(0, resolution === "raw" ? 16 : 13);
        typedRun(this.db, dbSql.insertInto("transfer_metric_samples").values({
          resolution, bucket, observed_at: now, snapshot_json: JSON.stringify({ ...snapshot, history: [] }),
        }).onConflict(oc => oc.columns(["resolution", "bucket"]).doUpdateSet(eb => ({
          observed_at: eb.ref("excluded.observed_at"), snapshot_json: eb.ref("excluded.snapshot_json"),
        }))));
      }
      typedRun(this.db, dbSql.deleteFrom("transfer_metric_samples").where("resolution", "=", "raw")
          .where("observed_at", "<", new Date(Date.parse(now) - 24 * 3600_000).toISOString()));
      typedRun(this.db, dbSql.deleteFrom("transfer_metric_samples").where("resolution", "=", "hourly")
          .where("observed_at", "<", new Date(Date.parse(now) - 90 * 24 * 3600_000).toISOString()));
    });
  }
  scrapeSnapshot(now = Date.now()): TransferMetricsStatus | null {
    const row = typedGet(this.db, dbSql.selectFrom("transfer_metric_samples").select("snapshot_json").where("resolution", "=", "raw").orderBy("bucket desc").limit(1));
    if (!row) return null;
    const sample = JSON.parse(row.snapshot_json) as TransferMetricsStatus;
    const age = sample.observedAt ? now - Date.parse(sample.observedAt) : NaN;
    return { ...sample, stale: sample.stale || !(age >= 0 && age <= 180_000) };
  }
  publishedCounts() {
    const { movies, episodes } = publicationSql();
    return typedGet(this.db, sql<Record<string, number>>`WITH published_books AS (${publishedBooks(this.db)}),
    published_episodes AS (SELECT entry_id,episode_id FROM ${sql.raw(episodes)})
    SELECT (SELECT count(DISTINCT book_id) FROM published_books) AS books,
      (SELECT count(*) FROM published_books WHERE kind='ebook') AS ebooks,
      (SELECT count(*) FROM published_books WHERE kind='audio') AS audiobooks,
      (SELECT count(DISTINCT movie_id) FROM ${sql.raw(movies)} WHERE active_version_id IS NOT NULL) AS movies,
      (SELECT count(DISTINCT entry_id) FROM published_episodes) AS shows,
      (SELECT count(*) FROM (SELECT DISTINCT a.entry_id,n.season FROM published_episodes a
        JOIN tv_episode_numbering n ON n.entry_id=a.entry_id AND n.episode_id=a.episode_id
        WHERE n.scheme='tvdb:aired' AND n.season IS NOT NULL)) AS seasons,
      (SELECT count(DISTINCT episode_id) FROM published_episodes) AS episodes`)!;
  }
  private samples(now:number) {
    const { registrations } = this.sources;
    const all = (typedAll(this.db, sql<(MetricInventory & { snapshot_json: string; live_id: number | null; binding_digest: string })>`SELECT r.snapshot_json,t.registration_id AS live_id,r.binding_digest,t.client_id,t.native_id,t.location_json,t.ownership_tag,
      t.root_path,t.root_token,t.offer_key,b.book_id,b.release_ids FROM transfer_metric_records r LEFT JOIN lifecycle_transfers t ON t.registration_id=r.torrent_id AND ${sql.raw(liveTorrent)}
      LEFT JOIN ${sql.raw(registrations)} b ON b.torrent_id=t.registration_id`));
    const current = all.filter(row => row.live_id !== null).map(row => ({ record: JSON.parse(row.snapshot_json) as MetricRecord,
      matches: row.binding_digest === metricDigest({ id: row.live_id, client_id: row.client_id, native_id: row.native_id,
        location_json: row.location_json, ownership_tag: row.ownership_tag, root_path: row.root_path, root_token: row.root_token,
        offer_key: row.offer_key, book_id: row.book_id, release_ids: row.release_ids }) }));
    const fresh = current.filter(({ record, matches }) => matches && record.verified && now >= Date.parse(record.observedAt) && now - Date.parse(record.observedAt) <= 180_000).map(row => row.record);
    return {all,current,fresh};
  }

  pressureEvidence(now=Date.now()) {
    const {fresh} = this.samples(now);
    const samples = new Map(fresh.map(row=>[row.id,row]));
    const copies = new Map<string,number>();
    const bindings = typedAll(this.db, dbSql.selectFrom("lifecycle_publications as p")
      .innerJoin("lifecycle_version_origins as v", "v.version_id", "p.version_id")
      .leftJoin("lifecycle_transfers as t", "t.id", "v.transfer_id")
      .select(["p.item_id", "t.registration_id as id"]).where("p.status", "=", "active"));
    for (const {item_id,id} of bindings) {
      const sample = id === null ? undefined : samples.get(id);
      const count = sample?.complete ? sample.swarm?.copies : undefined;
      copies.set(item_id, Math.min(copies.get(item_id) ?? Infinity,count ?? 0));
    }
    const downloads = fresh.flatMap(row=>row.device && row.swarm?.waiting && !row.complete &&
      !row.crossSeed && ["downloading","download-queued"].includes(row.state) &&
      row.sizeBytes !== null && row.bytesDone !== null && row.sizeBytes>row.bytesDone
      ? [{device:row.device,remaining:row.sizeBytes-row.bytesDone,waiting:row.swarm.waiting}] : []);
    return {copies,downloads};
  }

  status(input: { hours?: 24 | 168 | 720 | 2160 } = {}, now = Date.now()): TransferMetricsStatus {
    const { hours } = transferMetricsStatusParamsSchema.parse(input);
    const saved = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", "transfer-metrics:collection"));
    const collection = saved ? JSON.parse(saved.value_json) as { at: string; since: string; unavailableReason: string | null } : null;
    const {all,current,fresh} = this.samples(now);
    const total = this.inventoryCount(), stale = !collection || !!collection.unavailableReason || fresh.length !== total || now - Date.parse(collection.at) > 180_000;
    const completeSample = !stale;
    const seeding = fresh.filter(row => row.state === "seeding" && row.complete);
    const totals = all.map(row => JSON.parse(row.snapshot_json) as MetricRecord);
    const freshIds = new Set(fresh.map(row => row.id));
    const liveIds = new Set(current.map(row => row.record.id));
    const mappings = this.mappings(), mapped = new Map(mappings.map(row => [row.host, row]));
    const trackerGroups = new Map<string, { hosts: Set<string>; name: string; rows: MetricRecord[] }>();
    const identity = (host: string) => mapped.get(host)?.source !== "unknown" && mapped.get(host) ? `name:${mapped.get(host)!.name.toLowerCase()}` : `host:${host}`;
    for (const row of totals) for (const key of new Set(row.trackers.map(tracker => identity(tracker.host)))) {
      const hosts = row.trackers.filter(tracker => identity(tracker.host) === key).map(tracker => tracker.host);
      const group = trackerGroups.get(key) ?? { hosts: new Set<string>(), name: mapped.get(hosts[0]!)?.name ?? "Unknown tracker", rows: [] };
      hosts.forEach(host => group.hosts.add(host)); group.rows.push(row); trackerGroups.set(key, group);
    }
    const trackers = [...trackerGroups.entries()].map(([key, group]) => {
      const seeds = group.rows.filter(row => freshIds.has(row.id) && row.state === "seeding" && row.complete);
      const completeGroup = group.rows.every(row => !liveIds.has(row.id) || freshIds.has(row.id));
      const unambiguous = group.rows.every(row => row.attributionStable && new Set(row.trackers.map(t => t.host)).size === 1);
      const uploadedBytes = unambiguous ? sum(group.rows.map(row => row.uploadedBytes)) : null;
      const downloadedBytes = unambiguous ? sum(group.rows.map(row => row.downloadedBytes)) : null;
      return { host: [...group.hosts].sort()[0]!, name: group.name, seedBytes: completeGroup ? seeds.reduce((n, row) => n + row.sizeBytes!, 0) : null,
        seedingTorrents: completeGroup ? seeds.length : null, uploadedBytes, downloadedBytes, seedSeconds: sum(group.rows.map(row => row.seedSeconds)),
        uploadBytesPerSecond: completeGroup && unambiguous ? sum(group.rows.filter(row => freshIds.has(row.id)).map(row => row.uploadBytesPerSecond)) : null,
        downloadBytesPerSecond: completeGroup && unambiguous ? sum(group.rows.filter(row => freshIds.has(row.id)).map(row => row.downloadBytesPerSecond)) : null,
        ratio: uploadedBytes !== null && downloadedBytes !== null && downloadedBytes > 0 ? uploadedBytes / downloadedBytes : null };
    });
    const units = new Set(fresh.flatMap(row => row.contents.map(content => `${content.media}:${content.targetId}`)));
    const receipts = this.receipts();
    const outcomeCounts = { seeding: 0, pending: 0, skipped: 0, failed: 0, stalled: 0, cancelled: 0, unsupported: 0 };
    const byOrigin = new Map([...crossSeedOrigins, "unknown" as const].map(origin => [origin, { origin, attempts: 0, seeding: 0 }]));
    for (const receipt of receipts) {
      const origin = byOrigin.get(crossSeedOrigin(receipt))!;
      origin.attempts++;
      if (receipt.outcome?.kind === "seeding") origin.seeding++;
      // Durable validated outcomes take precedence over a later execution-state change.
      if (receipt.outcome) outcomeCounts[receipt.outcome.kind === "incompatible" ? "failed" : receipt.outcome.kind]++;
      else {
        const status = receipt.jobId===undefined ?
          typedGet(this.db,dbSql.selectFrom("operations").select("status")
            .where("id","=","reuse:"+receipt.command.operationId).where("kind","=","reuse"))?.status :
          this.jobState(receipt.jobId)?.status;
        outcomeCounts[status === "failed" || status === "cancelled" ? status : "pending"]++;
      }
    }
    const terminalCount = receipts.length - outcomeCounts.pending;
    const successes = receipts.filter(row => row.outcome?.kind === "seeding");
    const accounted = successes.filter(row => row.outcome?.accountingVersion === 1 &&
      row.outcome.sidecarDownloadBytes !== undefined && row.outcome.contentRepairBytes !== undefined && row.outcome.contentFileCount !== undefined);
    const points = collection ? typedAll(this.db, dbSql.selectFrom("transfer_metric_samples").select(["observed_at","snapshot_json"])
      .where("resolution", "=", hours === 24 ? "raw" : "hourly")
      .where("observed_at", ">=", new Date(now - hours * 3600_000).toISOString())
      .orderBy("observed_at").limit(2160)) : [];
    return transferMetricsStatusSchema.parse({ trackingSince: collection?.since ?? null, observedAt: collection?.at ?? null, stale,
      unavailableReason: collection?.unavailableReason ?? (!collection ? "Transfer metrics have not been collected yet." : stale ? "Some registered torrents lack a current verified observation." : null),
      summary: collection ? { seedBytes: completeSample ? seeding.reduce((n, row) => n + row.sizeBytes!, 0) : null,
        seedingTorrents: completeSample ? seeding.length : null, uploadedBytes: sum(totals.map(row => row.uploadedBytes)), downloadedBytes: sum(totals.map(row => row.downloadedBytes)),
        uploadBytesPerSecond: completeSample ? sum(fresh.map(row => row.uploadBytesPerSecond)) : null,
        downloadBytesPerSecond: completeSample ? sum(fresh.map(row => row.downloadBytesPerSecond)) : null,
        crossSeedUploadedBytes: sum(totals.filter(row => row.crossSeed).map(row => row.uploadedBytes)), seedSeconds: sum(totals.map(row => row.seedSeconds)),
        contentUnits: units.size, averageCopies: units.size && completeSample ? seeding.reduce((n, row) => n + row.contents.length, 0) / units.size : null } : null,
      trackers, mappings, history: points.map(row => { const previous = JSON.parse(row.snapshot_json) as TransferMetricsStatus;
        return { at: row.observed_at, seedBytes: previous.summary?.seedBytes ?? null, seedingTorrents: previous.summary?.seedingTorrents ?? null,
          uploadedBytes: previous.summary?.uploadedBytes ?? null, downloadedBytes: previous.summary?.downloadedBytes ?? null,
          uploadBytesPerSecond: previous.summary?.uploadBytesPerSecond ?? null, downloadBytesPerSecond: previous.summary?.downloadBytesPerSecond ?? null,
          crossSeedUploadedBytes: previous.summary?.crossSeedUploadedBytes ?? null, seedSeconds: previous.summary?.seedSeconds ?? null,
          averageCopies: previous.summary?.averageCopies ?? null, reusedBytes: previous.reuse.verifiedReusedBytes,
          trackers: previous.stale ? [] : previous.trackers }; }),
      reuse: { attempts: receipts.length, successful: successes.length, pending: outcomeCounts.pending,
        skipped: outcomeCounts.skipped, failed: outcomeCounts.failed, stalled: outcomeCounts.stalled,
        cancelled: outcomeCounts.cancelled, unsupported: outcomeCounts.unsupported,
        matchRate: terminalCount ? successes.length / terminalCount : null, byOrigin: [...byOrigin.values()],
        verifiedReusedBytes: successes.filter(row => row.outcome?.verification !== "assumed")
          .reduce((n, row) => n + (row.outcome?.reusedBytes ?? 0), 0),
        sidecarDownloadBytes: accounted.length === successes.length ? accounted.reduce((n, row) => n + (row.outcome?.sidecarDownloadBytes ?? 0), 0) : null,
        contentRepairBytes: accounted.length === successes.length ? accounted.reduce((n, row) => n + (row.outcome?.contentRepairBytes ?? 0), 0) : null,
        tvMultiFileReusedBytes: accounted.filter(row => row.command.scope.media === "tv" && (row.outcome?.contentFileCount ?? 0) > 1).reduce((n, row) => n + (row.outcome?.reusedBytes ?? 0), 0) },
      downloads: fresh.filter(row => ["downloading", "checking", "download-queued"].includes(row.state)).map(row => ({ id: row.id,
        title: row.contents[0]?.title ?? "Owned torrent", state: row.state, bytesDone: row.bytesDone, sizeBytes: row.sizeBytes,
        downloadBytesPerSecond: row.downloadBytesPerSecond, href: row.contents[0]?.href ?? null })),
      warnings: ["Seed size is logical torrent size, not physical disk usage. Coverage counts owned content targets, not files or episodes.",
        "Tracker traffic is attributable only when a torrent maps to exactly one tracker; it is not tracker account credit.",
        ...(stale ? ["Missing or stale telemetry is not zero activity."] : []),
        ...(totals.some(row => row.resets) ? ["Daemon transfer counters reset; persisted totals preserve observed traffic across resets."] : [])],
    });
  }
}
