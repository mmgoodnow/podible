import type { BookReleases } from "../library/book-releases";
import type { BookTorrentsRepo } from "../media/book-torrents";
import type { ReleaseHealthRepo } from "../media/release-health";
import type { RegistrationCache } from "../db/registration-cache";
import type { DownloadDescriptor, PinnedDownload } from "../media/transfer-manager";
import type { SyncTransactionCallback } from "../db-transaction";
import { partRegistration } from "@podible/engine/parts";
import type { MediaType } from "../app-types";
import type { BookRegistration } from "../library/service";
import { reservedAddId } from "../media/torrent-use";
import { bookAddObservation } from "../media/book-torrents";
import type { RegistrationCheck } from "./settle-add";
import { registrationReference, releaseOfferFromResult } from "../media/offers";
import type { BookProgress } from "./book-progress";

type Selection = NonNullable<ReturnType<BookProgress["read"]>>;

function journal(progress:Pick<BookProgress,"read"|"save"|"media">, plan = progress.read()) {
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

type Cache = RegistrationCache<DownloadDescriptor["metadata"]>;
export function bookRegistration(repo: {
  transaction<T>(write:SyncTransactionCallback<T>):T;
  bookTorrents:Pick<BookTorrentsRepo,"get">;
  bookReleases:Pick<BookReleases,"get">;
  registrationCache:Pick<Cache,"registration"|"pinned">;
}, writerId: number, progress: Pick<BookProgress,"read"|"save"|"media">,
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

type PendingRegistration = Parameters<typeof bookAddObservation>[0] & {
  active():void;
  client(root:string):PinnedDownload["client"];
  registrationCache:Pick<Cache,"pinned">;
  bookReleases:Pick<BookReleases,"byInfoHash"|"create">;
  bookTorrents:Pick<BookTorrentsRepo,"attach">;
};

export function pendingPart(plan:Selection, media:MediaType) {
  const {adding} = plan;
  if (!adding) throw new Error("Missing pending registration");
  const infoHash = adding.cache.infoHash;
  if (!plan.approved) throw new Error("Missing pending registration approval");
  const group = plan.attempts[plan.approved.position]?.selection;
  const part = group?.parts[adding.part];
  if (!part || part.mediaType !== media || releaseOfferFromResult(part).key !== adding.key ||
      (part.infoHash && part.infoHash.toLowerCase() !== infoHash))
    throw new Error("Book registration no longer matches selection");
  if (adding.admissionFormat && adding.admissionFormat !== media) throw new Error("Registration format changed");
  return {adding,part,group,infoHash};
}

export type Settlement = Pick<RegistrationCheck,"validate"|"pinned"|"bind">;
export type Pending = Pick<RegistrationCheck,"identity"> & {admissionFormat?:MediaType};
export function bookSettlement({validate,pinned,bind}:Settlement, {identity,admissionFormat}:Pending):RegistrationCheck {
  return {
    identity, operationId:reservedAddId(identity,admissionFormat ? "book-add:" + admissionFormat : "book-add"),
    validate,pinned,bind,
  };
}

export function pendingBookRegistration(repo: PendingRegistration, writer:number, bookId:number, media:MediaType, plan:Selection,
  reason:Reason) {
  const {adding,part,infoHash} = pendingPart(plan, media);
  const identity = {clientId:adding.clientId,infoHash};
  const {clientId,rootToken,rootPath} = adding;
  const observation = bookAddObservation({
    bookTorrents:{get:hash=>repo.bookTorrents.get(hash),layout:binding=>repo.bookTorrents.layout(binding)},
    reuseTorrent:ref=>repo.reuseTorrent(ref),
  },()=>repo.client(rootPath),bookId,{clientId,rootToken,rootPath,infoHash},repo.active,
    () => repo.registrationCache.pinned(adding.cache,part.provider).metadata.files);
  const dependencies:Settlement = {
    ...observation,
    bind(ref) {
      observation.validate();
      if (ref.clientId !== adding.clientId || ref.nativeId !== infoHash) throw Error("Book registration changed");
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
  };
  return {dependencies,input:{identity,admissionFormat:adding.admissionFormat}};
}

type Recovery = {
  releaseHealth:Pick<ReleaseHealthRepo,"isOfferBlocked">;
  settle(plan:Selection,reason:Reason,acknowledge:NonNullable<RegistrationCheck["acknowledge"]>):Promise<void>;
};
export async function reconcileBookRegistration(ctx: Recovery, progress: Pick<BookProgress,"read"|"save"|"media">,
  baseline: string, allowed: () => boolean, reason:Reason) {
  const plan = progress.read();
  if (!plan || !plan.adding) return;
  const {bind} = journal(progress,plan);
  const {adding} = plan;
  let receipt: {proof:"bound"|"absent"; stopped?:boolean} | undefined;
  const {group,infoHash} = pendingPart(plan,progress.media);
  await ctx.settle(plan,reason,release => {
    if (typeof release === "string") throw new Error("Invalid book release");
    const eligible = !group.parts.some(p => ctx.releaseHealth.isOfferBlocked(releaseOfferFromResult(p))) &&
      !ctx.releaseHealth.isOfferBlocked({key:adding.key,infoHash});
    const stopped = bind(adding.part,release,{baseline,eligible:release !== null && allowed() && eligible});
    if (stopped === undefined) throw Error("Missing pending part");
    receipt = {proof:release === null ? "absent" : "bound",stopped};
  });
  if (!receipt) throw Error("Missing book registration settlement");
  return {...receipt,key:adding.key,infoHash:adding.cache.infoHash};
}
