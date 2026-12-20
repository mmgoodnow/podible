import type { Stores } from "../runtime/capabilities";
import type { WorkerTask } from "./context";
import { partRegistration } from "@podible/engine/parts";
import type { MediaType } from "../app-types";
import type { BookRegistration } from "../library/service";
import { reservedAddId } from "../media/torrent-use";
import { bookAddObservation } from "../media/book-torrents";
import { reconcileRegistration, type RegistrationCheck } from "./settle-add";
import { registrationReference, releaseOfferFromResult } from "../media/offers";
import type { BookProgress } from "./book-operation";
import { assertActive as assertWorkerActive } from "@podible/application/capabilities";

type Selection = NonNullable<ReturnType<BookProgress["read"]>>;

function journal(progress:BookProgress, plan = progress.read()) {
  if (!plan || !plan.approved) throw new Error("Missing approved book selection");
  const {adding,approved,...review} = plan;
  const parts = partRegistration(adding,approved.submitted);
  return {
    ...parts, plan,
    bind(part:number, id:number|null, admission?:{baseline:string; eligible:boolean}) {
      const next = parts.settle(part,id,admission);
      if (!next) return;
      progress.save({...review,approved:{...approved,submitted:next.submitted}},adding);
      return next.stopped;
    },
  };
}

export function bookRegistration({repo}: Stores<"bookTorrents" | "bookReleases" | "registrationCache" | "transaction">, writerId: number, progress: BookProgress,
  baseline: string): BookRegistration {
  const current = () => journal(progress);
  return {
    writerId,
    restore(part, offer) {
      const pin = current().restore(part,offer.key);
      if (!pin) return;
      const {infoHash} = pin.cache;
      if ("releaseId" in pin && (!repo.bookTorrents.get(infoHash)?.releaseIds.includes(pin.releaseId) ||
          repo.bookReleases.get(pin.releaseId)?.info_hash !== infoHash))
        throw new Error("Submitted book part changed ownership");
      return repo.registrationCache.pinned(pin.cache,offer.provider);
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
        progress.save({...plan,adding:{...pin,cache,admissionFormat:progress.media}});
      });
    },
    bound(part, releaseId) { current().bind(part,releaseId); },
  };
}

type Reason = "initial" | "upgrade" | "recovery";

type PendingRegistration = WorkerTask<"registrationCache" | "bookReleases" | "bookTorrents" | "releaseHealth" | "catalog" | "reuseTorrent">;
export function pendingBookRegistration(ctx: PendingRegistration, writer:number, bookId:number, media:MediaType, plan:Selection,
  reason:Reason, acknowledge?:(releaseId:number|null, eligible:boolean)=>void):RegistrationCheck {
  const {adding} = plan;
  if (!adding) throw new Error("Missing pending registration");
  const infoHash = adding.cache.infoHash;
  if (!plan.approved) throw new Error("Missing pending registration approval");
  const group = plan.attempts[plan.approved.position]?.selection;
  const part = group?.parts[adding.part];
  if (!part || part.mediaType !== media || releaseOfferFromResult(part).key !== adding.key ||
      (part.infoHash && part.infoHash.toLowerCase() !== infoHash))
    throw new Error("Book registration no longer matches selection");
  const {repo} = ctx;
  if (adding.admissionFormat && adding.admissionFormat !== media) throw new Error("Registration format changed");
  const identity = {clientId:adding.clientId,infoHash};
  return {
    identity,operationId:reservedAddId(identity,adding.admissionFormat ? "book-add:" + media : "book-add"),
    ...bookAddObservation(repo,ctx.bookTorrentClient,bookId,{...adding,infoHash},() => assertWorkerActive(ctx),
      () => repo.registrationCache.pinned(adding.cache,part.provider).metadata.files),
    bind() {
      const existing = repo.bookReleases.byInfoHash(infoHash,media);
      if (existing && (existing.book_id !== bookId || existing.media_type !== media))
        throw new Error("Book registration already belongs to another item");
      const release = existing ?? repo.bookReleases.create({
        reason, writer, bookId, mediaType:media, infoHash, provider:part.provider, providerGuid:part.guid,
        title:part.title, sizeBytes:part.sizeBytes, url:part.url, status:"cancelled",
      });
      repo.bookTorrents.attach(infoHash, release.id);
      return release.id;
    },
    acknowledge(id) {
      if (typeof id === "string") throw new Error("Invalid book release");
      acknowledge?.(id,!group.parts.some(p => repo.releaseHealth.isOfferBlocked(releaseOfferFromResult(p))) &&
        !repo.releaseHealth.isOfferBlocked({key:adding.key,infoHash}));
    },
  };
}

export async function reconcileBookRegistration(ctx: PendingRegistration & { repo: Parameters<typeof reconcileRegistration>[0] }, progress: BookProgress, writer:number, bookId: number,
  media: MediaType, baseline: string, allowed: () => boolean, reason:Reason) {
  const plan = progress.read();
  if (!plan || !plan.adding) return;
  const {bind} = journal(progress,plan);
  const {adding} = plan;
  let receipt: {proof:"bound"|"absent"; stopped?:boolean} | undefined;
  const check = pendingBookRegistration(ctx,writer,bookId,media,plan,reason,(release,eligible) => {
    const stopped = bind(adding.part,release,{baseline,eligible:release !== null && allowed() && eligible});
    if (stopped === undefined) throw Error("Missing pending part");
    receipt = {proof:release === null ? "absent" : "bound",stopped};
  });
  await reconcileRegistration(ctx.repo,check);
  if (!receipt) throw Error("Missing book registration settlement");
  return {...receipt,key:adding.key,infoHash:adding.cache.infoHash};
}
