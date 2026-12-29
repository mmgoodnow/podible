import { boundedBytes } from "../integrations/http-body";
import type { LibraryStore } from "../db/library-store";
import type { SettingsStore } from "../db/settings-store";
import type { setStewardshipBindingProof } from "../db/lifecycle/transfers";
import type { MovieRepo } from "../movies/repo";
import type { BookTorrentsRepo } from "./book-torrents";
import type { readStewardshipInventory } from "./stewardship-inventory";
import { managedRoots } from "./managed-roots";
import { seedObligation } from "@podible/engine/retirement";
import { captureReuseRoot, publishedReuseLayoutCapabilities } from "./reuse-layout";
import { constants } from "node:fs";
import { promises as fs } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { z } from "zod";
import { readTransmissionIdentity } from "./managed-transmission";
import { completeTransmissionSeed, TransmissionRpc } from "./transmission-client";
import { readRetirementEvidence, recordRetirementEvidence, type EvidenceRead } from "./torrent-retirement-evidence";
import {
  MINIMUM_SEED_SECONDS, stewardshipCollectParamsSchema, stewardshipCollectResultSchema,
  stewardshipObservationSchema, stewardshipStatusParamsSchema, stewardshipStatusSchema,
  type StewardshipSource, type StewardshipStatusSource, type StewardshipObservation, type StewardshipCollectResult,
} from "./torrent-stewardship-types";
import type { readStewardshipTitles, StewardshipTitleInput } from "./stewardship-titles";
import { stewardshipBindingFromSettings, stewardshipPrivateIdSchema, type Binding } from "./stewardship-binding";
import { stewardshipStatusIndex } from "./stewardship-status-index";
import type { StewardshipAttentionScope } from "./stewardship-attention-query";
export type { Binding } from "./stewardship-binding";

type BoundQuery<F> = F extends (db: infer _Db, ...args: infer Args) => infer Result ? (...args: Args) => Result : never;
type InventoryRead = { readStewardshipInventory: BoundQuery<typeof readStewardshipInventory> };
type TitleRead = { readStewardshipTitles: BoundQuery<typeof readStewardshipTitles> };
type SettingsRead = { readSettings(): import("./managed-roots").StorageRoots | null };
type BindingRead = SettingsRead & {
  readonly bookTorrents: Pick<BookTorrentsRepo, "stewardship">;
  readonly movies: Pick<MovieRepo, "torrent">;
};

const PREFIX = "torrent-stewardship:v1:";
const ANNOUNCEMENT_SPACING_SECONDS = 15 * 60;
const cursorKey = PREFIX + "cursor", lastKey = PREFIX + "last-collection";
const count = z.number().int().nonnegative().safe();
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const cursorSchema = z.object({ source: z.enum(["books", "screen"]), offset: count });
const historySchema = z.object({ latest: stewardshipObservationSchema, history: z.array(stewardshipObservationSchema).max(8) });
const fields = ["hashString", "downloadDir", "labels", "status", "leftUntilDone", "secondsSeeding", "error", "trackerStats", "totalSize", "sizeWhenDone", "haveValid", "haveUnchecked"];
const trackerSchema = z.object({
  id: count, announce: z.string().max(4096), isBackup: z.boolean(), hasAnnounced: z.boolean(),
  lastAnnounceSucceeded: z.boolean(), lastAnnounceTimedOut: z.boolean(), lastAnnounceTime: count,
  lastAnnounceResult: z.string().max(4096),
});
const torrentSchema = z.object({
  hashString: z.string(), downloadDir: z.string(), labels: z.array(z.string()).max(100),
  status: z.number().int().min(0).max(6), leftUntilDone: z.number().nonnegative(),
  secondsSeeding: z.number().nullable().optional(), error: z.number().int().min(0).max(3),
  // Incomplete tracker telemetry is unknown, not proof of a tracker error.
  trackerStats: z.unknown().optional(),
  totalSize: count.optional(), sizeWhenDone: count.optional(), haveValid: count.optional(), haveUnchecked: count.optional(),
});
export type StewardshipConnection = {
  clientId: string;
  /** Deliberately no generic RPC or control capability in the collector's adapter. */
  listHashes?(): Promise<Record<string,unknown>>;
  get(ids: string[], fields: readonly string[]): Promise<Record<string, unknown>>;
};
export type StewardshipAdapters = {
  connection?: StewardshipConnection | null;
  now?: () => number;
  deadlineMs?: number;
  assertActive?: () => void;
  retirement?: import("./torrent-retirement-types").TorrentRetirementAdapters;
};

/** Bound response bytes before the existing private RPC parser sees JSON. */
export const boundedStewardshipFetch: typeof fetch = Object.assign(async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
  const response = await fetch(input, init);
  if (!response.ok) return response;
  if (!response.body) throw new Error("Missing private engine response");
  const bytes = await boundedBytes(response.body, 4 * 1024 ** 2, {
    overflow: () => new Error("Private engine response exceeded observation budget"),
  });
  return new Response(bytes, { status: response.status, headers: response.headers });
}, { preconnect: fetch.preconnect });
export function stewardshipConnection(adapters: StewardshipAdapters): StewardshipConnection | null {
  if (adapters.connection !== undefined) return adapters.connection;
  try {
    const identity = readTransmissionIdentity();
    const rpc = new TransmissionRpc({ url: "http://127.0.0.1:9091/transmission/rpc", username: identity.username,
      password: identity.password, timeoutMs: 5000, fetcher: boundedStewardshipFetch });
    return { clientId: `transmission:${identity.id}`, listHashes:()=>rpc.call("torrent-get",{fields:["hashString"]}),
      get: (ids, selected) => rpc.call("torrent-get", { ids, fields: selected }) };
  } catch { return null; }
}
export function stewardshipBinding(repo: SettingsRead, source: StewardshipSource, row: Record<string, unknown>, privateId: string): Binding | null {
  return stewardshipBindingFromSettings(repo.readSettings(), source, row, privateId);
}
export function findBinding(repo: BindingRead, {source, clientId, infoHash}: {
  source: StewardshipSource; clientId: string; infoHash: string;
}) {
  const row = source==="books" ? repo.bookTorrents.stewardship(clientId,infoHash) : repo.movies.torrent(clientId,infoHash);
  return row ? stewardshipBinding(repo, source, { ...row }, clientId) : null;
}

export function stewardshipBindingPage(repo: InventoryRead & SettingsRead, source: StewardshipStatusSource, offset: number, limit: number, privateId: string | null, attention?: StewardshipAttentionScope) {
  const raw = repo.readStewardshipInventory({ source, offset, limit, ...(attention ? { attention } : {}) });
  const settings = repo.readSettings();
  const titleIds = new Map<string, { source: StewardshipSource; id: number }>();
  const rows = new Map<string, { source: StewardshipSource; row: Record<string, unknown> }>();
  const indexed = new Map<string, { historyJson?: string; projectionVerified?: boolean }>();
  const bindings = privateId ? raw.rows.flatMap(({ source: provenance, row, historyJson, projectionVerified }) => {
    const parsed = stewardshipBindingFromSettings(settings, provenance, row, privateId);
    if (!parsed) return [];
    rows.set(parsed.key, { source: provenance, row }); indexed.set(parsed.key, { historyJson, projectionVerified });
    const id = provenance === "books" ? row.book_id : row.id;
    if (typeof id === "number" && Number.isSafeInteger(id) && id > 0) titleIds.set(parsed.key, { source: provenance, id });
    return [parsed];
  }) : [];
  const matching = raw.summary?.attention ?? raw.total;
  return { bindings, titleIds, rows, indexed, summary: raw.summary ?? null, scannedCount: raw.rows.length, excludedCount: raw.rows.length - bindings.length,
    sourceRows: raw.total, nextOffset: offset + raw.rows.length < matching ? offset + raw.rows.length : null };
}

export function stewardshipPageTitles(repo: TitleRead, current: Pick<ReturnType<typeof stewardshipBindingPage>, "titleIds">) {
  const input: StewardshipTitleInput = { books: [], screen: [] };
  for (const ref of current.titleIds.values()) if (!input[ref.source].includes(ref.id)) input[ref.source].push(ref.id);
  return new Map(repo.readStewardshipTitles(input).map(row => [`${row.source}:${row.id}`, row]));
}
async function canonicalDirectory(directory: string) {
  const stat = await fs.lstat(directory);
  if (!stat.isDirectory() || stat.isSymbolicLink() || await fs.realpath(directory) !== path.resolve(directory))
    throw new Error("Unverified private download directory");
}
async function marker(file: string): Promise<Record<string, unknown>> {
  const handle = await fs.open(file, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const stat = await handle.stat();
    if (!stat.isFile() || stat.size > 4096) throw new Error("Unverified ownership marker");
    return z.record(z.string(), z.unknown()).parse(JSON.parse(await handle.readFile("utf8")));
  } finally { await handle.close(); }
}
export async function verifyStewardshipDirectory(repo: SettingsRead, target: Binding, mode?: "observe") {
  await canonicalDirectory(target.root); await canonicalDirectory(target.directory);
  if (target.media === "books") {
    const library = await fs.realpath(repo.readSettings()!.libraryRoot);
    if (target.root !== path.join(library, ".podible", "downloads")) throw new Error("Book root changed");
    if (target.rootToken === null) {
      // A pinned release path suffices for observation only. Control of
      // native registrations requires the separate publication proof.
      if (mode==="observe" && /^release-[a-f0-9]{64}$/.test(path.relative(target.root,target.directory))) return;
      const reuse = await captureReuseRoot({ rootPath: path.join(target.root, "reuse"),
        markerName: ".podible-reuse-root.json", ownerId: target.clientId });
      const id = /^\.podible-reuse-([a-f0-9]{64})-/.exec(path.basename(path.dirname(target.directory)))?.[1];
      if (!id || !await publishedReuseLayoutCapabilities(reuse, { id }, target.directory))
        throw new Error("Book cross-seed ownership changed");
      return;
    }
    const root = await marker(path.join(target.root, ".podible-content.json"));
    const owned = await marker(path.join(target.directory, ".podible-book-torrent.json"));
    if (root.id !== target.rootToken || owned.rootToken !== target.rootToken ||
        owned.clientId !== target.clientId || owned.infoHash !== target.hash) throw new Error("Book ownership changed");
  }
}
function emptyObservation(target: Binding, now: number, ownership: StewardshipObservation["ownership"], reason: string): StewardshipObservation {
  return { observedAt: new Date(now).toISOString(), bindingDigest: target.bindingDigest, ownership, state: "unknown",
    complete: null, bytesRemaining: null, daemonError: "unknown", trackerState: "unknown", trackerCount: 0, trackerErrorCount: 0,
    trackerUnknownCount: 0, trackerSetDigest: null, announcementTime: null, actualSeedSeconds: null,
    seedCounterRegressed: false, seedProtection: "unknown", remainingSeedSeconds: null,
    consistentUnregisteredAnnouncements: 0, repeatedUnregistered: false, reason };
}
function trackerHealth(value: unknown, now: number) {
  const parsed = z.array(trackerSchema).max(64).safeParse(value);
  const unknown = { trackerState: "unknown" as const, trackerCount: 0, trackerErrorCount: 0, trackerUnknownCount: 0,
    trackerSetDigest: null as string | null, announcementTime: null as number | null };
  if (!parsed.success || !parsed.data.length) return unknown;
  const trackers = parsed.data.filter((tracker) => !tracker.isBackup);
  if (!trackers.length || new Set(trackers.map((t) => t.id)).size !== trackers.length) return unknown;
  const states = trackers.map((tracker) => {
    const age = now / 1000 - tracker.lastAnnounceTime;
    if (!tracker.hasAnnounced || !tracker.lastAnnounceTime || age < 0 || age > 24 * 3600 || tracker.lastAnnounceTimedOut) return "unknown";
    if (tracker.lastAnnounceSucceeded) return "healthy";
    const message = tracker.lastAnnounceResult.trim();
    if (!message) return "unknown";
    if (/^(?:unregistered torrent|torrent (?:is )?not registered|torrent not found|torrent does not exist)(?:[.!]|$)/i.test(message)) return "confirmed-unregistered";
    return /^(?:invalid (?:passkey|authkey)|(?:passkey|authkey) (?:invalid|disabled)|(?:tracker )?permission denied|access denied|(?:your )?account (?:is )?(?:disabled|banned)|torrent banned)(?:[.!:]|$)/i.test(message)
      ? "confirmed-error" : "unknown";
  });
  return { trackerState: states.every((state) => state === "confirmed-unregistered") ? "confirmed-unregistered" as const
    : states.some((state) => state === "confirmed-error" || state === "confirmed-unregistered") ? "confirmed-error" as const
      : states.every((state) => state === "healthy") ? "healthy" as const : "unknown" as const,
    trackerCount: trackers.length, trackerErrorCount: states.filter((state) => state.startsWith("confirmed-")).length,
    trackerUnknownCount: states.filter((state) => state === "unknown").length,
    trackerSetDigest: digest(trackers.map((t) => [t.id, digest(t.announce)]).sort((a, b) => String(a[0]).localeCompare(String(b[0])))),
    announcementTime: Math.min(...trackers.map((t) => t.lastAnnounceTime)),
  };
}
function observation(target: Binding, row: z.infer<typeof torrentSchema>, now: number, previous: StewardshipObservation | null): StewardshipObservation {
  const actualSeedSeconds = count.safeParse(row.secondsSeeding).success ? row.secondsSeeding as number : null;
  const regressed = actualSeedSeconds !== null && previous?.actualSeedSeconds !== null && previous?.actualSeedSeconds !== undefined && actualSeedSeconds < previous.actualSeedSeconds;
  const tracker = trackerHealth(row.trackerStats, now);
  const compatible = previous?.ownership === "verified-private-binding" && previous.bindingDigest === target.bindingDigest &&
    previous.trackerState === "confirmed-unregistered" && previous.trackerSetDigest === tracker.trackerSetDigest && !regressed &&
    tracker.announcementTime !== null && previous.announcementTime !== null && tracker.announcementTime >= previous.announcementTime &&
    now >= Date.parse(previous.observedAt) && now - Date.parse(previous.observedAt) <= 48 * 3600_000;
  let streak = 0;
  if (tracker.trackerState === "confirmed-unregistered") {
    streak = compatible ? previous!.consistentUnregisteredAnnouncements : 1;
    if (compatible && tracker.announcementTime! >= previous!.announcementTime! + ANNOUNCEMENT_SPACING_SECONDS) streak++;
  }
  const state: StewardshipObservation["state"] = row.status === 0 ? row.leftUntilDone === 0 ? "paused-complete" : "paused-incomplete"
    : row.status === 1 || row.status === 2 ? "checking" : row.status === 3 ? "download-queued"
      : row.status === 4 ? "downloading" : row.status === 5 ? "seed-queued" : "seeding";
  return { ...emptyObservation(target, now, "verified-private-binding", row.error === 3 ? "Daemon reports a local storage error; tracker state is separate."
    : tracker.trackerState === "confirmed-unregistered" ? "Current non-backup trackers explicitly reported an unregistered torrent."
      : tracker.trackerState === "confirmed-error" ? "Tracker response confirms an error; raw response text is withheld."
        : state === "paused-incomplete" ? "Owned torrent is paused with incomplete data; no control command was sent."
          : tracker.trackerState === "healthy" ? "Current non-backup tracker announcements succeeded." : "Tracker telemetry is unavailable, stale, timed out, or incomplete; no tracker failure is inferred."),
    ...tracker, state, complete: row.leftUntilDone === 0, bytesRemaining: row.leftUntilDone, actualSeedSeconds,
    daemonError: (["none", "tracker-warning", "tracker-error", "storage-error"] as const)[row.error]!,
    seedCounterRegressed: regressed, seedProtection: seedObligation(actualSeedSeconds),
    remainingSeedSeconds: actualSeedSeconds === null ? null : Math.max(0, MINIMUM_SEED_SECONDS - actualSeedSeconds),
    consistentUnregisteredAnnouncements: streak, repeatedUnregistered: streak >= 3,
  };
}
export function savedObservation(repo: Pick<SettingsStore, "getJsonState">, target: Binding) {
  const result = historySchema.safeParse(repo.getJsonState(PREFIX + "observation:" + target.key));
  return result.success && result.data.latest.bindingDigest === target.bindingDigest ? result.data : null;
}

type ObservationRead = EvidenceRead & (Pick<SettingsStore, "getJsonState"> |
  { history(binding: Binding): ReturnType<typeof savedObservation> });
export function observedSeedFloor(repo: ObservationRead, binding: Binding, evidence = readRetirementEvidence(repo,binding.key)): number {
  const history = "history" in repo ? repo.history(binding) : savedObservation(repo, binding);
  const floor = evidence?.bindingDigest === binding.bindingDigest ? evidence.actualSeedSeconds ?? 0 : 0;
  if (!history) return floor;
  return Math.max(floor, ...[history.latest, ...history.history].filter(row => row.bindingDigest === binding.bindingDigest &&
    row.ownership === "verified-private-binding").map(row => row.actualSeedSeconds ?? 0));
}

/** Scheduling hint only; collection still verifies private-client ownership. Tombstones retain seed obligations. */
export function hasTorrentStewardshipBindings(repo: InventoryRead): boolean {
  return repo.readStewardshipInventory({ source: "all", offset: 0, limit: 1 }).total > 0;
}

type StewardshipStore = InventoryRead & TitleRead & SettingsRead & Pick<LibraryStore, "transaction"> &
  Pick<SettingsStore, "getJsonState" | "setJsonState"> & {
    setStewardshipBindingProof: BoundQuery<typeof setStewardshipBindingProof>;
  };

export class TorrentStewardship {
  constructor(private repo: StewardshipStore, private adapters: StewardshipAdapters = {}) {}
  status(input: z.input<typeof stewardshipStatusParamsSchema> = {}) {
    const params = stewardshipStatusParamsSchema.parse(input), now = (this.adapters.now ?? Date.now)();
    const engine = stewardshipConnection(this.adapters);
    const settings = this.repo.readSettings(), privateId = stewardshipPrivateIdSchema.safeParse(engine?.clientId);
    const current = params.view === "attention"
      ? stewardshipBindingPage(this.repo, params.source, params.offset, params.limit, privateId.success ? privateId.data : null, {
        clientId: privateId.success ? privateId.data : null, now: new Date(now).toISOString(), libraryRoot: settings?.libraryRoot ?? null,
        movieRoot: settings?.movies.managedRoot ?? null, tvRoot: settings?.tv.managedRoot ?? null,
      }) : stewardshipBindingPage(this.repo, params.source, params.offset, params.limit, engine?.clientId ?? null);
    const titles = stewardshipPageTitles(this.repo, current);
    const last = stewardshipCollectResultSchema.safeParse(this.repo.getJsonState(lastKey));
    return stewardshipStatusSchema.parse({ mode: "observe-only", destructiveActionsEnabled: false, minimumSeedSeconds: MINIMUM_SEED_SECONDS,
      ...params, summary: current.summary, sourceRows: current.sourceRows, scannedCount: current.scannedCount, excludedCount: current.excludedCount,
      nextOffset: current.nextOffset, engineConfigured: !!engine,
      unavailableReason: engine ? null : "Private Transmission identity is unavailable; no daemon query was attempted.",
      lastCollection: last.success ? last.data : null, items: current.bindings.map((target) => {
        const index = current.indexed.get(target.key);
        let latest: StewardshipObservation | null;
        if (params.view === "attention") {
          let value: unknown; try { value = JSON.parse(index?.historyJson ?? "{}").latest; } catch { value = null; }
          const parsed = stewardshipObservationSchema.safeParse(value);
          latest = index?.projectionVerified && parsed.success && parsed.data.bindingDigest === target.bindingDigest ? parsed.data : null;
        } else latest = savedObservation(this.repo, target)?.latest ?? null;
        const ref = current.titleIds.get(target.key), metadata = ref ? titles.get(`${ref.source}:${ref.id}`) : null;
        return { key: target.key, media: target.media, label: metadata?.titles[0]?.title ?? "Unavailable title",
          titles: metadata?.titles ?? [], titlesTruncated: metadata?.truncated ?? false, technicalLabel: target.label, observation: latest,
          stale: !latest || now < Date.parse(latest.observedAt) || now - Date.parse(latest.observedAt) > 60 * 60_000,
          retirementAllowed: false, retirementBlockers: ["Destructive actions are disabled.", "Shared file bindings and all tracker seed obligations are not proven safe to retire."],
        };
      }) });
  }
  async collect(input: z.input<typeof stewardshipCollectParamsSchema>): Promise<StewardshipCollectResult> {
    return collectStewardship(collectionJournal(this.repo), this.adapters, input);
  }
}

// Only these named observations and receipts participate in a collection.
// Retries re-read both the binding and cursor under the same writer fence.
export function collectionJournal(store: Omit<StewardshipStore, keyof TitleRead>) {
  return {
    transaction: <T>(write: import("../db-transaction").SyncTransactionCallback<T>) => store.transaction(write),
    cursor: () => store.getJsonState(cursorKey),
    last: () => store.getJsonState(lastKey),
    receipt: (id: string) => store.getJsonState(PREFIX + "collection:" + id),
    history: (target: Binding) => savedObservation(store, target),
    evidence: (input: Parameters<typeof recordRetirementEvidence>[1]) => recordRetirementEvidence(store, input),
    advance: (cursor: z.infer<typeof cursorSchema>) => store.setJsonState(cursorKey, cursor),
    complete: (result: StewardshipCollectResult) => store.setJsonState(PREFIX + "collection:" + result.operationId, result),
    latest: (result: StewardshipCollectResult) => store.setJsonState(lastKey, result),
    observe: (key: string, row: z.infer<typeof historySchema>) => store.setJsonState(PREFIX + "observation:" + key, row),
    page: (source: StewardshipSource, offset: number, clientId: string | null) =>
      stewardshipBindingPage(store, source, offset, 50, clientId),
    verify: (target: Binding) => verifyStewardshipDirectory(store, target, "observe"),
    index(target: Binding, ref: { source: StewardshipSource; row: Record<string, unknown> }, candidate: StewardshipObservation) {
      const settings = store.readSettings();
      const index = settings && stewardshipStatusIndex(settings, ref.source, ref.row, target, candidate);
      if (index) {
        store.setJsonState(index.key, index.value);
        store.setStewardshipBindingProof(target.clientId, target.hash,
          { key: target.key, bindingDigest: target.bindingDigest, contextJson: index.value.contextJson });
      }
    },
  };
}

export async function collectStewardship(journal: ReturnType<typeof collectionJournal>,
  adapters: Pick<StewardshipAdapters, "now" | "deadlineMs" | "connection" | "assertActive">,
  input: z.input<typeof stewardshipCollectParamsSchema>): Promise<StewardshipCollectResult> {
  const params = stewardshipCollectParamsSchema.parse(input);
  const prior = stewardshipCollectResultSchema.safeParse(journal.receipt(params.operationId));
  if (prior.success) return prior.data;
  adapters.assertActive?.();
  const rawCursor = journal.cursor();
  const cursor = cursorSchema.safeParse(rawCursor);
  const currentCursor = cursor.success ? cursor.data : { source: "books" as const, offset: 0 };
  const engine = stewardshipConnection(adapters), now = (adapters.now ?? Date.now)();
  const current = journal.page(currentCursor.source, currentCursor.offset, engine?.clientId ?? null);
  let unavailableReason: string | null = engine ? null : "Private Transmission identity is unavailable; no daemon query was attempted.";
  let rows: z.infer<typeof torrentSchema>[] = [];
  if (engine && current.bindings.length) {
    try {
      const deadlineMs = z.number().int().min(1).max(15_000).parse(adapters.deadlineMs ?? 15_000);
      const signal = AbortSignal.timeout(deadlineMs);
      const result = await Promise.race([engine.get([...new Set(current.bindings.map((b) => b.hash))], fields),
        new Promise<never>((_resolve, reject) => signal.addEventListener("abort", () => reject(new Error("Observation deadline exceeded")), { once: true }))]);
      rows = z.array(torrentSchema).max(50).parse(result.torrents);
    } catch { unavailableReason = "Private Transmission telemetry is unavailable or unsupported; existing seed data and records were not changed."; }
  }
  adapters.assertActive?.();
  const observations = new Map<string, StewardshipObservation>();
  for (const target of current.bindings) {
    let observed = emptyObservation(target, now, "engine-unavailable", unavailableReason ?? "Private engine is unavailable.");
    if (!unavailableReason) {
      const matches = rows.filter((row) => row.hashString.toLowerCase() === target.hash);
      if (!matches.length) observed = emptyObservation(target, now, "missing-record", "The exact owned hash was absent from the daemon response; no replacement was added.");
      else {
        const row = matches[0]!;
        try {
          if (matches.length !== 1 || row.downloadDir !== target.directory || !row.labels.includes(managedRoots[target.media].label)) throw new Error("Binding mismatch");
          await journal.verify(target);
          observed = observation(target, row, now, journal.history(target)?.latest ?? null);
        } catch { observed = emptyObservation(target, now, "binding-unverified", "Daemon label, exact download layout or filesystem ownership no longer matches the private binding; health is not attributed to this record."); }
      }
    }
    observations.set(target.key, observed);
  }
  return journal.transaction(() => {
    adapters.assertActive?.();
    const replay = stewardshipCollectResultSchema.safeParse(journal.receipt(params.operationId));
    if (replay.success) return replay.data;
    const rechecked = journal.page(currentCursor.source, currentCursor.offset, engine?.clientId ?? null);
    const valid = new Map(rechecked.bindings.map((target) => [target.key, target]));
    let observedCount = 0;
    for (const target of current.bindings) {
      if (valid.get(target.key)?.bindingDigest !== target.bindingDigest) continue;
      const candidate = observations.get(target.key)!;
      const history = journal.history(target);
      if (history && Date.parse(history.latest.observedAt) > now) continue;
      journal.observe(target.key,
        { latest: candidate, history: [...(history?.history ?? []), candidate].slice(-8) });
      const ref = rechecked.rows.get(target.key);
      if (ref) journal.index(target, ref, candidate);
      const row = rows.find(item => item.hashString.toLowerCase() === target.hash);
      journal.evidence({ bindingKey: target.key, bindingDigest: target.bindingDigest,
        observedAt: candidate.observedAt, ownershipVerified: candidate.ownership === "verified-private-binding",
        complete: candidate.complete === true && !!row && completeTransmissionSeed(row),
        actualSeedSeconds: candidate.actualSeedSeconds, trackerStats: row?.trackerStats });
      observedCount++;
    }
    const result = stewardshipCollectResultSchema.parse({ ...params, collectedAt: new Date(now).toISOString(), ...currentCursor,
      observedCount, excludedCount: current.excludedCount, unavailableReason });
    journal.complete(result);
    const last = stewardshipCollectResultSchema.safeParse(journal.last());
    if (!last.success || Date.parse(last.data.collectedAt) <= now) journal.latest(result);
    if (engine && !unavailableReason && JSON.stringify(journal.cursor()) === JSON.stringify(rawCursor))
      journal.advance(current.nextOffset !== null ? { source: currentCursor.source, offset: current.nextOffset }
        : { source: currentCursor.source === "books" ? "screen" : "books", offset: 0 });
    return result;
  });
}
