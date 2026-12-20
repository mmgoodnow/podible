import type { BooksRepo } from "../repo";
import { itemCommand } from "./item-family";
import { z } from "zod";
import type { BookFormat, LibraryFormat } from "./formats";
import type { CrossSeedScope } from "./cross-seed-state";
import type { ReusePlan } from "./reuse-plan";

type Health = Pick<BooksRepo,"releaseHealth">;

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
  catalog: Pick<BooksRepo["catalog"], "getBookRow">;
  movies: Pick<BooksRepo["movies"], "target">;
  tv: Pick<BooksRepo["tv"], "target">;
  retention: Pick<BooksRepo["retention"], "get">;
};

export function canReuse(repo: { crossSeed: Pick<BooksRepo["crossSeed"], "hasFiles"> } & ReuseDemand, scope: CrossSeedScope) {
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

const request = z.union([itemCommand,z.strictObject({operationId:z.string().uuid()})]);

// A job either owns a ranking reservation or already has a retained offer.
// Never infer which from the presence of receipts minted during selection.
export function seedAdmission(repo:BooksRepo, job:Parameters<BooksRepo["reuseBinding"]>[0]) {
  const binding = repo.reuseBinding(job);
  if (!binding) return null;
  let payload:unknown;
  try { payload = JSON.parse(job.payload_json ?? "null"); } catch { return null; }
  const {data} = request.safeParse(payload);
  if (!data) return null;
  if ("action" in data) return data.action==="reuse" && data.id===binding.attempt && data.workId===binding.workId
    ? {key:"work:"+data.workId,receipt:null} : null;
  if (binding.attempt !== null) return null;
  const receipt = repo.crossSeed.receipt(data.operationId);
  if (receipt?.jobId !== job.id) return null;
  const {media,targetId} = receipt.command.scope;
  return {key:reusePolicy[media].lockKey(targetId),receipt};
}
