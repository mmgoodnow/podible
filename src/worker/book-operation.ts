import { operationFailure } from "../job-outcome";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { MediaType, ReleaseRow } from "../app-types";
import { IndexerSearchError } from "../media/indexer-errors";
import { bookInputs } from "./acquire";
import { restoreBookRanking, saveBookRanking } from "./book-selection";
import { offer, pinned, attached, selection } from "../media/book-ranking";
import { requestedForJob } from "./book-demand";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { resume, RejectedRelease } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import type { TorrentSnapshot } from "../media/torrent-client";
import { observeTransfers } from "@podible/engine/observation";
import { TorrentNotFoundError } from "../media/torrent-client";
import { matchesTorrent } from "../media/download-lifecycle";
import { bookRecovery } from "./book-recovery";
import { bookImportStages, type BookSource } from "./imports";
import { assertWorkerActive, type WorkerContext } from "./context";
import { bookDownloadClient, bookTransfer, bookGroupReader, type BookTorrentBinding } from "../media/book-torrents";
import { transferStage, transferAttachment } from "./transfer-wait";
import { pendingBookRegistration } from "./book-registration";

type Attachment = z.infer<typeof attached>;

export interface BookProgress {
  readonly attachment?:Attachment;
  restore(pin:Attachment):Attachment;
  bind(key:string,position:number,releases:ReleaseRow[]):Attachment;
  downloadParts(pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>):ReturnType<typeof downloadParts>;
  clear():void;
  readonly media: MediaType;
  withdrawn(skipped: boolean): void;
  read(): (z.infer<typeof offer> & {rankingId:string}) | undefined;
  save(value: unknown, settled?: z.infer<typeof offer>["adding"]): string;
  finish(): void;
}

function checkpoint(job:JobRow, raw:string|null) {
  const state = selection.parse(raw === null ? {v:1,book:job.book_id} : JSON.parse(raw));
  if (state.book !== job.book_id || state.book !== JSON.parse(job.payload_json!).bookId)
    throw new Error("Book request changed");
  if (state.completed && (state.attached || state.selection)) throw Error("Book checkpoint changed format");
  return state;
}

function checked(media:MediaType, value:unknown) {
  const selected = offer.parse(value);
  if (selected.decision.selections.some(group =>
    group.parts.some(p => p.mediaType !== media))) throw new Error("Wrong format selected");
  return selected;
}

function restore(repo:WorkerContext["repo"], job:JobRow, media:MediaType, saved:z.infer<typeof pinned>) {
  const review = restoreBookRanking(repo,job.id,saved.rankingId,saved.approved?.position ?? 0);
  return {...checked(media,{...saved,...review}),rankingId:saved.rankingId};
}

export const bookAcquisition: AcquisitionAdapter = {
  failure:"book-acquisition-failed",
  settlement({ctx,claim,job}) {
    const state = checkpoint(job,claim.state_json);
    const media = ctx.repo.assertBookReservation(job,true);
    const saved = state.selection;
    if (!media || !saved?.adding) throw new Error("Missing pending registration");
    const plan = restore(ctx.repo,job,media,saved);
    const repair = JSON.parse(job.payload_json!).repairReviewJobId;
    return pendingBookRegistration(ctx,job.id,state.book,media,plan,
      repair ? "recovery" : saved.approved?.assessment ? "upgrade" : "initial");
  },
  prepare({ctx,claim,job,active}, waitsFor) {
    const {repo} = ctx;
    const observing = claim.stage === transferStage;
    const state = checkpoint(job,observing ? JSON.stringify(transferAttachment(claim)) : claim.state_json);
    if ((observing || claim.stage === "inspect") && !state.attached) throw Error("Missing acquisition outputs");
    let inspecting = claim.stage === "inspect";
    const media = repo.assertBookReservation(job);
    if ((claim.stage === "register") !== !!state.selection?.adding)
      throw Error("Book registration checkpoint changed");
    if (!media && !state.completed) throw Error("Missing book reservation");
    if (!media || state.completed) return {load:async () => null};
    let skipped = false, cancelled = false;
    const progress: BookProgress = {
      media,
      get attachment() { return state.attached; },
      restore(pin) {
        // Recovery can skip observation entirely for a blocked transfer.
        if (observing) waitsFor.resumeGroup(pin.parts.map(saved => {
          const {source} = boundSource(ctx,job,saved);
          const {binding,ref} = bookTransfer(repo,source);
          if (binding.registrationId !== saved.registration) throw Error("Book transfer changed");
          return {...ref,id:binding.transferId};
        }));
        return pin;
      },
      bind(key,position,releases) {
        active();
        const parts = releases.map(release => pinSource(ctx,job,release));
        state.attached = attached.parse({key,position,parts});
        repo.operations.checkpoint(claim,z.json().parse(state),"attached");
        return state.attached;
      },
      clear() {
        delete state.attached;
        inspecting = false;
        repo.operations.checkpoint(claim,z.json().parse(state),"select");
      },
      downloadParts(pin,wanted,canReplace) {
        if (!isDeepStrictEqual(state.attached,pin)) throw Error("Book choice changed");
        return downloadParts(ctx,job,pin,wanted,canReplace,inspecting,
          transfers => waitsFor.group(transfers,z.json().parse(state)),
          () => repo.operations.checkpoint(claim,z.json().parse(state),"inspect"));
      },
      withdrawn(missingDemand) { skipped = missingDemand; cancelled = true; },
      read() {
        const saved = state.selection;
        return saved ? restore(repo,job,media,saved) : undefined;
      },
      save(value, settled) {
        active();
        const prior = state.selection;
        if (!isDeepStrictEqual(prior?.adding,settled))
          throw new Error("Unsettled book registration");
        return repo.transaction(() => {
          const selected = checked(media,value);
          const {approved, adding} = selected;
          const id = saveBookRanking(repo,job.id,selected,prior?.rankingId);
          const receipt = pinned.parse({rankingId:id,...(approved && {approved}),...(adding && {adding})});
          repo.operations.checkpoint(claim, z.json().parse({...state,selection:receipt}), adding ? "register" : "select");
          state.selection = receipt;
          return id;
        });
      },
      finish() {
        active();
        if (state.selection?.adding) throw new Error("Unsettled book registration");
        delete state.attached;
        delete state.selection;
        state.completed = true;
        repo.operations.checkpoint(claim,z.json().parse(state),"select");
      },
    };
    return {load: () => bookInputs(ctx,job,progress), complete() {
      if (state.selection?.adding) throw new Error("Unsettled book registration");
      // A new request can join right up to the terminal write. Recheck under
      // the operation's write lock and preserve the same approved selections.
      return () => {
        if (skipped && requestedForJob(repo,job.id,state.book,media))
          return { to:"ready", stage:"select", state:z.json().parse(state) };
        // Withdrawal stops publication, but a fully committed import remains
        // a valid local source if a reader requests the edition again.
        if (cancelled && !state.attached?.parts.every(({part}) => repo.assets.findAssetByProducer(job.id,part)))
          return { to:"cancelled" };
        return { to:"done" };
      };
    }, failed(error) {
      if (!(error instanceof IndexerSearchError) || error.retryAfterMs === null) throw error;
      return waitsFor.deferProvider(Math.max(1000,error.retryAfterMs),z.json().parse(state));
    }};
  },
};

function inspectionReceipt(release:ReleaseRow, row:BookTorrentBinding|null) {
  if (row && (row.book_id !== release.book_id || !row.releaseIds.includes(release.id)))
    throw new Error("Book inspection binding changed");
  return {v:2 as const,release:release.id,hash:release.info_hash,binding:row && {
    clientId:row.client_id,rootId:row.root_id,rootPath:row.root_path,
    rootToken:row.root_token,relativePath:row.relative_path,
  }};
}

function pinSource(ctx:WorkerContext,job:JobRow,release:ReleaseRow) {
  const grant = ctx.repo.acquisitionParts.source(job,release.id);
  if (!grant || grant.infoHash !== release.info_hash || release.book_id !== job.book_id)
    throw Error("Missing acquisition output");
  const {binding} = bookTransfer(ctx.repo,release);
  return {...inspectionReceipt(release,binding),part:grant.part,registration:binding.registrationId};
}

function boundSource(ctx:WorkerContext,job:JobRow,saved:Attachment["parts"][number]) {
  const {repo} = ctx;
  const source = repo.bookReleases.get(saved.release);
  const grant = repo.acquisitionParts.source(job,saved.release);
  if (!source || !grant || grant.part !== saved.part || source.info_hash !== saved.hash ||
      grant.infoHash !== saved.hash || source.book_id !== job.book_id) throw Error("Book source changed");
  return {source,grant};
}

async function downloadParts(ctx:WorkerContext,job:JobRow,pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>,
  inspecting:boolean, subscribe:(members:{id:string;clientId:string;nativeId:string}[]) =>
    import("@podible/engine/observation").ObservationWait, inspect:()=>void) {
  const {repo} = ctx;
  const parts = pin.parts.map(saved => {
    const {source,grant} = boundSource(ctx,job,saved);
    const current = () => {
      assertWorkerActive(ctx);
      wanted();
      if (!repo.assets.findAssetByProducer(job.id,saved.part) && !isDeepStrictEqual(saved,pinSource(ctx,job,source)))
        throw Error("Book transfer changed");
    };
    current();
    return {release:source,payload:grant,assertWanted:current} satisfies BookSource;
  });
  // Don't repeat an earlier import before saving its newly finished siblings.
  // If the final write committed before a crash, replay publication from disk.
  const outstanding = parts.filter((_,i)=>!repo.assets.findAssetByProducer(job.id,pin.parts[i]!.part));
  const outputs = outstanding.length ? outstanding : parts;
  if (inspecting) return {ready:outputs};
  const members = parts.map(({release:source},i) => {
    const {binding,ref,location} = bookTransfer(repo,source);
    return {part:pin.parts[i]!.part,output:parts[i]!,binding,ref,location,source,client:bookDownloadClient(repo,ctx.bookTorrentClient,source.id),
      transfer:{...ref,id:binding.transferId}};
  });
  const first = members[0]!;
  const batch = members.length>1 && members.every(m=>m.ref.clientId===first.ref.clientId)
    ? bookGroupReader(first.binding,ctx.bookTorrentClient) : undefined;
  const active = () => parts.forEach(part=>part.assertWanted());
  const resume = (i:number) => members[i]!.client.resumeDownload(members[i]!.source.info_hash,active);
  type Batch = {ready:typeof parts;park:()=>never};
  const next = await observeTransfers<typeof first,TorrentSnapshot,RejectedRelease|Batch>({
    parts:members,wait:subscribe(members.map(m=>m.transfer)),assertActive:active,
    read:async () => batch ? batch(members.map(m=>m.ref)) : Promise.all(members.map(async m=>{
      try { return await m.client.inspect(m.source.info_hash); }
      catch(error) { if (error instanceof TorrentNotFoundError) return null; throw error; }
    })),
    validate(m,row) {
      if (!matchesTorrent(row,m.ref,m.location)) throw Error("Book transfer changed location");
    },
    record(row,i) { repo.transfers.observe(members[i]!.binding.registrationId,row); },
    blocked() {
      const part = members.find(m=>repo.releaseHealth.isOfferBlocked({key:"",infoHash:m.source.info_hash}));
      if (part) return new RejectedRelease("blocked",String(part.source.id),part.source.info_hash);
    },
    partial(complete,park) {
      const ready = complete.filter(m=>!repo.assets.findAssetByProducer(job.id,m.part)).map(m=>m.output);
      if (ready.length) return {ready,park};
    },
    online:ctx.downloadNetworkAvailable,canReplace,resume,resumeWhenStable:resume,
  });
  if (next instanceof RejectedRelease || "ready" in next) return next;
  if (next.kind !== "complete")
    return new RejectedRelease(next.kind,String(next.part.source.id),next.part.source.info_hash);
  repo.transaction(() => { active(); inspect(); });
  return {ready:outputs};
}

export const bookImport: AcquisitionAdapter = {
  failure: (_ctx,_claim,error) => operationFailure(error,"import-failed"),
  prepare({ctx,job}) {
    const {repo} = ctx;
    const release = job.release_id && repo.bookReleases.get(job.release_id);
    if (!release || release.book_id !== job.book_id) throw Error("Missing book import source");
    const payload = {...JSON.parse(job.payload_json ?? "{}"),...repo.acquisitionParts.requireDestination(job)};
    let cancelled = false;
    return {
      async load() {
        return resume({stage:"inspect",source:{release,payload},ports:{
          items:[{media:release.media_type,id:release.book_id}], assertActive:()=>assertWorkerActive(ctx),
          recovery:bookRecovery(ctx,job,release,payload,()=>{cancelled=true;}),
          ...bookImportStages(ctx,job),
        }});
      },
      complete:()=>cancelled ? "cancelled-by-recovery" : "done",
    };
  },
};
