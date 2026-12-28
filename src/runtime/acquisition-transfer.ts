import { setTimeout as sleep } from "node:timers/promises";
import { distinctReadings } from "../application/progress";
import type { LibraryStore } from "../db/library-store";
import type { BookCatalog } from "../library/book-catalog";
import type { MovieRepo } from "../movies/repo";
import type { TvRepo } from "../tv/repo";
import { bookDownloadClient, bookTransfer, type BookDownloadClient } from "../media/book-torrents";
import type { TorrentClient } from "../media/torrent-client";
import { adminTorrentKey, readAdminTorrents, type AdminTorrentSource, type AdminTransmissionReader } from "./admin-torrents";
import { transferEvent, transferIntervalMs, type AcquisitionTransferScope as Scope, type AcquisitionTransferSample as Sample } from "./acquisition-transfer-contracts";

type BookTransferReads = Pick<LibraryStore, "activeBookDownloads"> & Parameters<typeof bookTransfer>[0];
type TransferAuthorization = {
  readonly catalog: Pick<BookCatalog, "getBookRow" | "claims">;
  readonly movies: Pick<MovieRepo, "requestById">;
  readonly tv: Pick<TvRepo, "showRequests">;
};
type TransferReads = BookTransferReads & Parameters<typeof bookDownloadClient>[0]
  & {
    progress(format: "movie" | "tv", ids: number[]): ReadonlyMap<number, {
      status: string; managed?: AdminTorrentSource["binding"][];
    }>;
    readSettings(): Parameters<typeof readAdminTorrents>[1] | null;
    readonly movies: Pick<MovieRepo, "requestById" | "latestAcquisition" | "latestTransferStage" | "downloads">;
    readonly tv: Pick<TvRepo, "showDownloadingAcquisitions" | "downloadBindings">;
  };

export function canWatchTransfer(repo: TransferAuthorization, userId: number, scope: Scope) {
  if (scope.media === "book") {
    const book = repo.catalog.getBookRow(scope.id);
    return !!book && repo.catalog.claims({id:book.id,addedAt:book.added_at}).some(c=>c.userId===userId);
  }
  if (scope.media === "movie") {
    const request = repo.movies.requestById(scope.id);
    return request?.user_id === userId && request.withdrawn_at === null;
  }
  return repo.tv.showRequests(scope.id, userId).some(r => r.withdrawn_at === null);
}

type Reading = {bytesDone:number|null; sizeBytes:number|null; bytesPerSecond:number|null};

function aggregate(readings: Reading[]): Sample | null {
  let done=0, size=0, speed:number|null=0, eta:number|null=0;
  for (const row of readings) {
    const {bytesDone,sizeBytes,bytesPerSecond}=row;
    if (bytesDone===null || sizeBytes===null || bytesDone<0 || bytesDone>sizeBytes) return null;
    done+=bytesDone;
    size+=sizeBytes;
    if (bytesDone===sizeBytes) continue;
    speed=speed===null || bytesPerSecond===null ? null : speed+bytesPerSecond;
    eta=eta===null || !bytesPerSecond ? null : Math.max(eta,Math.ceil((sizeBytes-bytesDone)/bytesPerSecond));
  }
  if (done>=size) return null;
  const result=transferEvent.safeParse({sample:{bytesDone:done,sizeBytes:size,bytesPerSecond:speed,etaSeconds:eta}});
  return result.success ? result.data.sample : null;
}

// Pin every consumer before sharing a client read. A changed grant, location or
// membership invalidates the sample, including parts that finished IO earlier.
export async function readBookTransfers(repo: BookTransferReads, scope: number | number[],
  clientFor: (releaseId:number) => BookDownloadClient, limit = Infinity) {
  const current = () => repo.activeBookDownloads(scope).map(row => {
    try {
      if (row.info_hash && row.registration_id !== null) {
        if (row.placement) return {row,binding:{registrationId:row.registration_id,info_hash:row.info_hash}};
        const { binding } = bookTransfer(repo,{id:row.release_id,info_hash:row.info_hash});
        if (binding.registrationId === row.registration_id) return {row,binding};
      }
    } catch { /* Missing custody is not a live observation. */ }
    return {row,binding:null};
  });
  const before = current();
  const reads = new Map<number, ReturnType<BookDownloadClient["inspect"]>>();
  for (const {row,binding} of before) {
    if (binding && reads.size < limit && !reads.has(binding.registrationId))
      reads.set(binding.registrationId,clientFor(row.release_id).inspect(binding.info_hash,row.placement ?? undefined));
  }
  const results = await Promise.all(before.map(async ({row,binding}) => {
    const snapshot = binding ? await reads.get(binding.registrationId)?.catch(() => null) : null;
    if (!snapshot || snapshot.seedOnly) return {row,snapshot:null};
    const {bytesDone,sizeBytes,downloadBytesPerSecond} = snapshot;
    const valid = [bytesDone,sizeBytes,downloadBytesPerSecond].every(n => n === null || (Number.isSafeInteger(n) && n >= 0))
      && sizeBytes !== 0 && (bytesDone === null || sizeBytes === null || bytesDone <= sizeBytes);
    return {row, snapshot: valid ? snapshot : null};
  }));
  return JSON.stringify(before) === JSON.stringify(current()) ? results : null;
}

export async function readTransfer(repo: TransferReads, scope: Scope, transmission?: AdminTransmissionReader | null,
  client?:TorrentClient): Promise<Sample | null> {
  if (scope.media==="book") {
    const parts = await readBookTransfers(repo,scope.id,id => bookDownloadClient(repo,client,id));
    return parts && aggregate(distinctReadings(parts));
  }
  let sources: AdminTorrentSource[];
  let stillCurrent: (() => boolean) | undefined;
  if (scope.media === "movie") {
    const current = () => {
      const request = repo.movies.requestById(scope.id);
      if (!request || request.withdrawn_at !== null) return null;
      const acquisition = repo.movies.latestAcquisition(request.target_id);
      if (!acquisition || acquisition.finished_at) return null;
      const active = repo.progress("movie", [acquisition.id]).get(acquisition.id);
      if (!active || !["queued", "running"].includes(active.status)) return null;
      if (active.managed) return active.managed.length === 1 ?
        { acquisition: acquisition.id, binding: active.managed[0]! } : null;
      if (repo.movies.latestTransferStage(request.target_id, acquisition.id) !== "downloading") return null;
      const bindings = repo.movies.downloads(request.target_id, acquisition.id).filter(row => row.ownership_tag === "Podible Movies");
      const selectedKey = acquisition.decision_json ? JSON.parse(acquisition.decision_json)?.selection?.offerKey : null;
      const matching = selectedKey ? bindings.filter(row => row.offer_key === selectedKey) : bindings;
      return matching.length === 1 ? { acquisition: acquisition.id, binding: matching[0]! } : null;
    };
    const selected = current();
    if (!selected) return null;
    stillCurrent = () => JSON.stringify(current()) === JSON.stringify(selected);
    sources = [{ media: "movie", binding: selected.binding }];
  } else {
    const current = () => {
      const active = repo.tv.showDownloadingAcquisitions(scope.id);
      const statuses = repo.progress("tv", active.map(a => a.id));
      const ids = active.filter(a => ["queued", "running"].includes(statuses.get(a.id)?.status ?? "")).map(a => a.id);
      const tagged = ids.filter(id => !statuses.get(id)?.managed);
      const bindings = ids.flatMap(id => statuses.get(id)?.managed ?? []);
      if (tagged.length) bindings.push(...repo.tv.downloadBindings(tagged).map(row => ({ ...row, id: row.torrentId })));
      return { ids, bindings };
    };
    const selected = current();
    // One claim can disappear while another still grants access to the show.
    stillCurrent = () => JSON.stringify(current()) === JSON.stringify(selected);
    sources = selected.bindings.map(binding => ({ media: "tv", binding }));
  }
  const settings = sources.length ? repo.readSettings() : null;
  if (!settings) return null;
  const { observations } = await readAdminTorrents(sources, settings, Date.now(), transmission);
  if (stillCurrent && !stillCurrent()) return null;
  if (new Set(sources.map(adminTorrentKey)).size !== observations.size) return null;
  const active = [...observations.values()].filter(row => row.active && !row.seedOnly &&
    ["downloading", "download-queued"].includes(row.state) && row.bytesDone < row.sizeBytes);
  return aggregate(active);
}

const caches = new WeakMap<TransferReads, Map<string, { at: number; result: Promise<Sample | null> }>>();
export async function* transferSamples(repo: TransferReads, scope: Scope, authorized: () => boolean, signal: AbortSignal,
  transmission?: AdminTransmissionReader | null, client?:TorrentClient,
  wait = (signal:AbortSignal) => sleep(transferIntervalMs,undefined,{signal,ref:false})) {
  let cache = caches.get(repo);
  if (!cache) caches.set(repo, cache = new Map());
  const key = `${scope.media}:${scope.id}`;
  while (!signal.aborted && authorized()) {
    const now = Date.now();
    let cached = cache.get(key);
    if (!cached || now - cached.at >= transferIntervalMs) {
      if (cache.size >= 256) cache.delete(cache.keys().next().value!);
      cache.set(key, cached = { at: now, result: readTransfer(repo, scope, transmission,client).catch(() => null) });
    }
    const sample = await cached.result;
    if (signal.aborted || !authorized()) break;
    yield { sample };
    try { await wait(signal); }
    catch (error) { if (!signal.aborted) throw error; }
  }
}
