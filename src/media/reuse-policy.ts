import type { BookFormat, LibraryFormat } from "@podible/application/formats";
import type { ReleaseHealthRepo } from "./release-health";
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

export function bookLockKey(media: BookFormat, id: number) {
  return `book:${id}:media:${media}`;
}

export function videoLockKey(media: "movie" | "tv", id: number) {
  return `${media}-target:${id}`;
}

// The same target lock protects an item during either acquisition or reuse.
export function targetLock(scope: { media: LibraryFormat, targetId: number } |
  { item: string, format: string, work: string }) {
  const media = "media" in scope ? scope.media : scope.format;
  const target = "targetId" in scope ? scope.targetId : Number(scope.item.split(":")[1]);
  if (media === "audio" || media === "ebook") return bookLockKey(media, target);
  if (media === "movie" || media === "tv") return videoLockKey(media, target);
  if ("work" in scope) return "work:" + scope.work;
  throw Error("Unknown reuse target");
}
