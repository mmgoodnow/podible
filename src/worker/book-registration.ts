import type { MediaType } from "../app-types";
import type { BookRegistration } from "../library/service";
import { registrationOnly } from "../library/book-releases";
import { reconcileBookAdd } from "../media/book-torrents";
import { registrationReference, releaseOfferFromResult } from "../media/offers";
import type { BookProgress } from "./book-operation";
import { assertWorkerActive, type WorkerContext } from "./context";

// Only one part per format can be between daemon submission and binding.
// Keep that intent alongside the approved group, not in the public event.
export function bookRegistration(ctx: WorkerContext, previousJobId: number, progress: BookProgress, media: MediaType,
  baseline: string): BookRegistration {
  const plan = () => {
    const current = progress.read(media);
    if (!current || current === "queued" || !current.approved) throw new Error("Missing approved book selection");
    return { ...current, approved: current.approved };
  };
  return {
    previousJobId,
    remainingChoices: plan().approved.remainingChoices,
    restore(part, offer) {
      const { adding, approved } = plan();
      const submitted = approved.submitted?.find(entry => entry.part === part);
      if (submitted) {
        const { releaseId, key, cache } = submitted;
        const binding = ctx.repo.bookTorrents.get(cache.infoHash);
        if (key !== offer.key || !binding?.releaseIds.includes(releaseId) ||
            ctx.repo.bookReleases.get(releaseId)?.info_hash !== cache.infoHash)
          throw new Error("Submitted book part changed ownership");
        return ctx.repo.registrationCache.resolve(cache, offer.provider);
      }
      if (!adding || part < adding.part) return;
      if (part !== adding.part || adding.key !== offer.key) throw new Error("Book registration changed parts");
      return ctx.repo.registrationCache.resolve(adding.cache, offer.provider);
    },
    pin(part, offer, binding, bytes) {
      const current = plan();
      if (current.adding) {
        const saved = current.adding;
        if (saved.part !== part || saved.key !== offer.key || saved.cache.infoHash !== binding.info_hash ||
            saved.rootToken !== binding.root_token || saved.clientId !== binding.client_id || saved.rootPath !== binding.root_path)
          throw new Error("Book registration moved before binding");
        return;
      }
      ctx.repo.transaction(() => {
        const cache = registrationReference(ctx.repo, offer, bytes, binding.info_hash);
        if (!cache) throw new Error("Cannot pin book registration metadata");
        progress.save(media, {...current, adding:{part, key:offer.key, cache, baseline, admissionFormat:media,
          clientId:binding.client_id, rootToken:binding.root_token, rootPath:binding.root_path}});
      });
    },
    bound(part, releaseId) {
      const { adding, ...rest } = plan();
      if (adding?.part !== part) return;
      // In the transaction that queues the child, keep the exact descriptor
      // until all siblings are queued. Retrying a group is not a new search.
      const submitted = [...(rest.approved.submitted ?? []), { part, releaseId, key: adding.key, cache: adding.cache }];
      progress.save(media, { ...rest, approved: { ...rest.approved, submitted } });
    },
  };
}

export async function reconcileBookRegistration(ctx: WorkerContext, progress: BookProgress, bookId: number,
  media: MediaType, baseline: string, allowed: () => boolean, reason: "initial" | "upgrade" | "recovery") {
  const plan = progress.read(media);
  if (!plan || plan === "queued" || !plan.adding) return;
  const {adding, ...rest} = plan;
  const infoHash = adding.cache.infoHash;
  if (!plan.approved) throw new Error("Missing pending registration approval");
  const group = plan.decision.selections[plan.approved.position];
  const part = group?.parts[adding.part];
  if (!part || part.mediaType !== media || releaseOfferFromResult(part).key !== adding.key ||
      (part.infoHash && part.infoHash.toLowerCase() !== infoHash))
    throw new Error("Book registration no longer matches selection");
  const {repo} = ctx;
  let stopped = false;
  if (adding.admissionFormat && adding.admissionFormat !== media) throw new Error("Registration format changed");
  await reconcileBookAdd(repo, ctx.bookTorrentClient, bookId, {...adding, infoHash},
    () => assertWorkerActive(ctx), present => repo.transaction(() => {
      if (!present) {
        progress.save(media, rest);
        return;
      }
      if (allowed() && adding.baseline === baseline && !repo.releaseHealth.isOfferBlocked({key:adding.key, infoHash}) &&
          !group.parts.some(p => repo.releaseHealth.isOfferBlocked(releaseOfferFromResult(p)))) return;

      // Account for a confirmed add even when we must not resume it or
      // publish it. A prior binding belongs to its original consumer.
      const existing = repo.bookReleases.byInfoHash(infoHash,media);
      if (existing && (existing.book_id !== bookId || existing.media_type !== media))
        throw new Error("Book registration already belongs to another item");
      const release = existing ?? repo.bookReleases.create({
        reason, bookId, mediaType:media, infoHash, provider:part.provider, providerGuid:part.guid,
        title:part.title, sizeBytes:part.sizeBytes, url:part.url, status:"failed",
      });
      repo.bookTorrents.attach(infoHash, release.id);
      if (!existing) repo.bookReleases.setStatus(release.id, "failed", registrationOnly);
      progress.save(media, rest);
      stopped = true;
    }),repo.registrationCache.pinned(adding.cache,releaseOfferFromResult(part).provider).metadata.files);
  return stopped ? {position:plan.approved.position, infoHash} : undefined;
}
