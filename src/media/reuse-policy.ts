import type { BookRow, JobRow } from "../app-types";
import type { MovieTarget } from "../movies/repo";
import type { TvTarget } from "../tv/types";
import type { RetentionResource, ResourceKey } from "./retention";
import type { ReleaseHealthRepo } from "./release-health";
import { seedJobPayload } from "@podible/application/reuse-command";
import type { BookFormat, LibraryFormat } from "@podible/application/formats";
import type { CrossSeedScope, SeedReceipt } from "./cross-seed-state";
import type { ReusePlan } from "./reuse-plan";

type Health = { releaseHealth: Pick<ReleaseHealthRepo, "isContentFileBlocked" | "isLibraryFileBlocked" | "isOfferBlocked"> };

// Registered items already carry lifecycle file IDs. Only legacy inventory
// keys need translation and the extra, pre-publication torrent proof.
export function sourceBlocked(repo:Health, scoped:boolean, id:string, torrent?:string) {
  return scoped ? repo.releaseHealth.isContentFileBlocked(id,torrent) : repo.releaseHealth.isLibraryFileBlocked(id);
}

export function seedBlocked(repo:Health, scoped:boolean, key:string, plan:ReusePlan) {
  return repo.releaseHealth.isOfferBlocked({key,infoHash:plan.candidate.identity.v1 ?? null}) ||
    plan.files.some(({source})=>source && sourceBlocked(repo,scoped,source.id,source.sourceTorrentId));
}

export type ReuseDemand = {
  catalog: { getBookRow(id: number): BookRow | null };
  movies: { target(id: number): MovieTarget | null };
  tv: { target(id: number): TvTarget | null };
  retention: { get(key: ResourceKey): RetentionResource | null };
};

export function canReuse(repo: { crossSeed: { hasFiles(scope: CrossSeedScope): boolean } } & ReuseDemand, scope: CrossSeedScope) {
  return repo.crossSeed.hasFiles(scope) && reusePolicy[scope.media].demandProblem(repo, scope.targetId) === null;
}

type ReusePolicy = {
  demandProblem(repo: ReuseDemand, id: number): string | null;
  lockKey(id: number): string;
};

export function bookLockKey(media: BookFormat, id: number) {
  return `book:${id}:media:${media}`;
}

export function videoLockKey(media: "movie" | "tv", id: number) {
  return `${media}-target:${id}`;
}

function book(media: BookFormat): ReusePolicy {
  return {
    demandProblem: (repo, id) => repo.catalog.getBookRow(id) ? null : "Reuse book is missing",
    lockKey: id => bookLockKey(media, id),
  };
}

function video(media: "movie" | "tv"): ReusePolicy {
  return {
    demandProblem(repo, id) {
      const intent = repo.retention.get({ namespace: `${media}-target`, id: String(id) });
      const catalog = media === "movie" ? repo.movies : repo.tv;
      return catalog.target(id) && intent?.desiredPresence !== "evicted"
        ? null : "Reuse target is missing or intentionally evicted";
    },
    lockKey: id => media === "tv" ? "reuse:tv:" + id : videoLockKey(media, id),
  };
}

// Only TV serializes add/bind by hash. Other formats must share the
// acquisition lane until they can safely check reuse alongside a download.
export const reusePolicy = {
  audio: book("audio"),
  ebook: book("ebook"),
  movie: video("movie"),
  tv: video("tv"),
} satisfies Record<LibraryFormat, ReusePolicy>;


export function seedAdmission(repo: {
  ownsSeed(job: JobRow): boolean;
  crossSeed: { seedReceipt(id: string): SeedReceipt | null };
}, job: JobRow) {
  let payload:unknown;
  try { payload = JSON.parse(job.payload_json ?? "null"); } catch { return null; }
  const {data} = seedJobPayload.safeParse(payload);
  if (!data || !repo.ownsSeed(job)) return null;
  const receipt = repo.crossSeed.seedReceipt(data.operationId);
  if (receipt?.jobId !== job.id) return null;
  const {command} = receipt;
  const key = "scope" in command ? reusePolicy[command.scope.media].lockKey(command.scope.targetId)
    : "work:"+command.grant.workId;
  return {key,receipt};
}
