import { setTimeout as sleep } from "node:timers/promises";
import type { BooksRepo } from "../repo";
import { bookDownloadClient } from "../media/book-torrents";
import type { TorrentClient } from "../media/torrent-client";
import { adminTorrentKey, readAdminTorrents, type AdminTorrentSource, type AdminTransmissionReader } from "../rpc/admin-torrents";
import { transferEvent, transferIntervalMs, type AcquisitionTransferScope as Scope, type AcquisitionTransferSample as Sample } from "./acquisition-transfer-contracts";

export function canWatchTransfer(repo: BooksRepo, userId: number, scope: Scope) {
  if (scope.media === "book") {
    const book = repo.catalog.getBookRow(scope.id);
    return !!book && repo.catalog.claims({id:book.id,addedAt:book.added_at}).some(c=>c.userId===userId);
  }
  if (scope.media === "movie") {
    const request = repo.movies.requestById(scope.id);
    return request?.user_id === userId && request.withdrawn_at === null;
  }
  return Boolean(repo.tv.publishedEpisodeIds(scope.id).length || repo.tv.showRequests(scope.id, userId).some(r => r.withdrawn_at === null));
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

export async function readTransfer(repo: BooksRepo, scope: Scope, transmission?: AdminTransmissionReader | null,
  client?:TorrentClient): Promise<Sample | null> {
  if (scope.media==="book") {
    const pending=(status?:string)=>status==="snatched" || status==="downloading";
    const releases=repo.bookReleases.forBook(scope.id).filter(r=>pending(r.status) && r.info_hash &&
      repo.listReleaseDownloadJobs(r.id).some(job=>job.status==="queued" || job.status==="running"));
    if (!releases.length) return null;
    const settings=repo.getSettings();
    const readings=await Promise.all(releases.map(async r=>{
      const snapshot=await bookDownloadClient(repo,settings,client,r.id).inspect(r.info_hash!);
      if (snapshot.seedOnly || !pending(repo.bookReleases.get(r.id)?.status)) return null;
      return {bytesDone:snapshot.bytesDone,sizeBytes:snapshot.sizeBytes,bytesPerSecond:snapshot.downloadBytesPerSecond};
    }));
    return readings.includes(null) ? null : aggregate(readings.filter(r=>r!==null));
  }
  let sources: AdminTorrentSource[];
  if (scope.media === "movie") {
    const request = repo.movies.requestById(scope.id);
    if (!request || request.withdrawn_at !== null) return null;
    const acquisition = repo.movies.latestAcquisition(request.target_id);
    if (!acquisition || acquisition.finished_at || acquisition.job_id === null ||
        !["queued", "running"].includes(repo.getJobStatus(acquisition.job_id) ?? "")) return null;
    if (repo.movies.latestTransferStage(request.target_id, acquisition.id) !== "downloading") return null;
    const bindings = repo.movies.downloads(request.target_id, acquisition.id).filter(row => row.ownership_tag === "Podible Movies");
    const selectedKey = acquisition.decision_json ? JSON.parse(acquisition.decision_json)?.selection?.offerKey : null;
    const matching = selectedKey ? bindings.filter(row => row.offer_key === selectedKey) : bindings;
    const binding = matching.length === 1 ? matching[0] : undefined;
    sources = binding ? [{ media: "movie", binding }] : [];
  } else {
    const active = repo.tv.showDownloadingAcquisitions(scope.id);
    const statuses = repo.getJobStatuses(active.map(a => a.job_id));
    const ids = active.filter(a => ["queued", "running"].includes(statuses.get(a.job_id) ?? "")).map(a => a.id);
    sources = ids.length ? repo.tv.downloadBindings(ids)
      .map(row => ({ media: "tv", binding: { ...row, id: row.torrentId } })) : [];
  }
  const settings = sources.length ? repo.readSettings() : null;
  if (!settings) return null;
  const { observations } = await readAdminTorrents(sources, settings, Date.now(), transmission);
  if (new Set(sources.map(adminTorrentKey)).size !== observations.size) return null;
  const active = [...observations.values()].filter(row => row.active && !row.seedOnly &&
    ["downloading", "download-queued"].includes(row.state) && row.bytesDone < row.sizeBytes);
  return aggregate(active);
}

const caches = new WeakMap<BooksRepo, Map<string, { at: number; result: Promise<Sample | null> }>>();
export async function* transferSamples(repo: BooksRepo, scope: Scope, authorized: () => boolean, signal: AbortSignal,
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
