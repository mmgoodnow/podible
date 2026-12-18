import { partRegistration } from "@podible/engine/parts";
import type { MediaType } from "../app-types";
import type { BookRegistration } from "../library/service";
import { registrationOnly } from "../library/book-releases";
import { reconcileBookAdd } from "../media/book-torrents";
import { reconcileRegistration, type RegistrationCheck } from "./settle-add";
import { registrationReference, releaseOfferFromResult } from "../media/offers";
import type { BookProgress } from "./book-operation";
import { assertWorkerActive, type WorkerContext } from "./context";

type Selection = Exclude<ReturnType<BookProgress["read"]>, undefined | "queued">;

function journal(progress:BookProgress, media:MediaType, plan = progress.read(media)) {
  if (!plan || plan === "queued" || !plan.approved) throw new Error("Missing approved book selection");
  const {adding,approved,...review} = plan;
  const parts = partRegistration(adding,approved.submitted);
  return {
    ...parts, plan, remainingChoices:approved.remainingChoices,
    bind(part:number, id:number|null, admission?:{baseline:string; eligible:boolean}) {
      const next = parts.settle(part,id,admission);
      if (!next) return;
      progress.save(media,{...review,approved:{...approved,submitted:next.submitted}},adding);
      if (next.stopped) return {position:approved.position, infoHash:adding!.cache.infoHash};
    },
  };
}

export function bookRegistration({repo}: WorkerContext, previousJobId: number, progress: BookProgress, media: MediaType,
  baseline: string): BookRegistration {
  const current = () => journal(progress,media);
  return {
    previousJobId, remainingChoices:current().remainingChoices,
    restore(part, offer) {
      const pin = current().restore(part,offer.key);
      if (!pin) return;
      const {infoHash} = pin.cache;
      if ("releaseId" in pin && (!repo.bookTorrents.get(infoHash)?.releaseIds.includes(pin.releaseId) ||
          repo.bookReleases.get(pin.releaseId)?.info_hash !== infoHash))
        throw new Error("Submitted book part changed ownership");
      return repo.registrationCache.resolve(pin.cache,offer.provider);
    },
    pin(part, offer, binding, bytes) {
      const {plan,intent} = current();
      const pin = intent(part,offer.key,binding.info_hash,{
        baseline,clientId:binding.client_id,rootToken:binding.root_token,rootPath:binding.root_path,
      });
      if (!pin) return;
      repo.transaction(() => {
        const cache = registrationReference(repo, offer, bytes, binding.info_hash);
        if (!cache) throw new Error("Cannot pin book registration metadata");
        progress.save(media,{...plan,adding:{...pin,cache,admissionFormat:media}});
      });
    },
    bound(part, releaseId) { current().bind(part,releaseId); },
  };
}

type Reason = "initial" | "upgrade" | "recovery";

export function pendingBookRegistration(ctx:WorkerContext, bookId:number, media:MediaType, plan:Selection,
  reason:Reason, acknowledge?:(releaseId:number|null, eligible:boolean)=>void):RegistrationCheck {
  const {adding} = plan;
  if (!adding) throw new Error("Missing pending registration");
  const infoHash = adding.cache.infoHash;
  if (!plan.approved) throw new Error("Missing pending registration approval");
  const group = plan.decision.selections[plan.approved.position];
  const part = group?.parts[adding.part];
  if (!part || part.mediaType !== media || releaseOfferFromResult(part).key !== adding.key ||
      (part.infoHash && part.infoHash.toLowerCase() !== infoHash))
    throw new Error("Book registration no longer matches selection");
  const {repo} = ctx;
  if (adding.admissionFormat && adding.admissionFormat !== media) throw new Error("Registration format changed");
  const validate = () => assertWorkerActive(ctx);
  return {
    identity:{clientId:adding.clientId,infoHash},validate,
    async observe(commit) {
      const {metadata} = repo.registrationCache.pinned(adding.cache,part.provider);
      await reconcileBookAdd(repo,ctx.bookTorrentClient,bookId,{...adding,infoHash},validate,metadata.files,commit);
    },
    bind() {
      const existing = repo.bookReleases.byInfoHash(infoHash,media);
      if (existing && (existing.book_id !== bookId || existing.media_type !== media))
        throw new Error("Book registration already belongs to another item");
      const release = existing ?? repo.bookReleases.create({
        reason, bookId, mediaType:media, infoHash, provider:part.provider, providerGuid:part.guid,
        title:part.title, sizeBytes:part.sizeBytes, url:part.url, status:"failed",
      });
      repo.bookTorrents.attach(infoHash, release.id);
      if (!existing) repo.bookReleases.setStatus(release.id, "failed", registrationOnly);
      return release.id;
    },
    acknowledge(id) {
      if (typeof id === "string") throw new Error("Invalid book release");
      acknowledge?.(id,!group.parts.some(p => repo.releaseHealth.isOfferBlocked(releaseOfferFromResult(p))) &&
        !repo.releaseHealth.isOfferBlocked({key:adding.key,infoHash}));
    },
  };
}

export async function reconcileBookRegistration(ctx: WorkerContext, progress: BookProgress, bookId: number,
  media: MediaType, baseline: string, allowed: () => boolean, reason:Reason) {
  const plan = progress.read(media);
  if (!plan || plan === "queued" || !plan.adding) return;
  const {bind} = journal(progress,media,plan);
  let stopped: ReturnType<typeof bind>;
  const check = pendingBookRegistration(ctx,bookId,media,plan,reason,(release,eligible) => {
    stopped = bind(plan.adding!.part,release,{baseline,eligible:release !== null && allowed() && eligible});
  });
  await reconcileRegistration(ctx.repo,check);
  return stopped;
}
