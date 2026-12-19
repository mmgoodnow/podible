import { operationFailure } from "../job-outcome";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { MediaType, ReleaseRow } from "../app-types";
import { IndexerSearchError } from "../media/indexer-errors";
import { bookQualityAssessmentSchema } from "../library/quality";
import { registrationCacheRef } from "../db/registration-cache";
import { bookInputs } from "./acquire";
import { restoreBookRanking, saveBookRanking } from "./book-selection";
import { reviewedBooks } from "../media/book-ranking";
import { rankingId } from "../media/ranking";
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
import { bookFormats } from "../media/formats";
import { pendingBookRegistration } from "./book-registration";

const offer = reviewedBooks.extend({
  ranking: z.strictObject({
    rules: z.string().length(64), backup: z.boolean(),
    first:z.number().int().nonnegative().optional(),
  }),
  adding: z.strictObject({
    part:z.number().int().nonnegative(), key:z.string().min(1), cache:registrationCacheRef,
    clientId:z.string().min(1), rootToken:z.string().min(1), rootPath:z.string().min(1),
    baseline:z.string().length(64),
    admissionFormat: z.enum(["audio","ebook"]).optional(),
  }).optional(),
  approved: z.object({
    position: z.number().int().nonnegative(),
    assessment: bookQualityAssessmentSchema.nullable(),
    submitted: z.array(z.strictObject({
      part: z.number().int().nonnegative(), key: z.string().min(1),
      releaseId: z.number().int().positive(), cache: registrationCacheRef,
    })).optional(),
  }).optional(),
});
const pinned = offer.omit({ranking:true,decision:true,partIds:true}).extend({rankingId}).strict();
// Revision 38 also stored the ranking identity inside the approval.
const stored = z.union([pinned.extend({
  approved: offer.shape.approved.unwrap().extend({remainingChoices:rankingId.optional()}).optional(),
}).transform(({rankingId:id,approved,...rest}) => {
  if (approved?.remainingChoices !== undefined && approved.remainingChoices !== id)
    throw new Error("Mismatched book selection checkpoint");
  return pinned.parse({...rest,rankingId:id,...(approved && {approved})});
}),z.literal("queued")]);
const inspectionBinding = z.strictObject({
  clientId: z.string(), rootId: z.string(), rootPath: z.string(), rootToken: z.string(), relativePath: z.string(),
}).nullable();

const attached = z.strictObject({
  key:z.string().min(1), position:z.int().nonnegative(),
  parts:z.array(z.strictObject({v:z.literal(2),release:z.int().positive(),hash:z.string(),
    binding:inspectionBinding,part:z.int().nonnegative(),registration:z.int().positive()})).min(1),
});
type Attachment = z.infer<typeof attached>;
const selection = z.object({ v: z.literal(1), book: z.number().int().positive(),
  attached: attached.optional(), completed: z.literal(true).optional(),
  waiting: z.array(z.enum(["audio","ebook"])).max(2).optional(),
  audio: stored.optional(), ebook: stored.optional() }).strict();

export interface BookProgress {
  readonly attachment?:Attachment;
  bind(key:string,position:number,releases:ReleaseRow[]):Attachment;
  downloadParts(pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>):ReturnType<typeof downloadParts>;
  clear():void;
  readonly media: MediaType;
  withdrawn(skipped: boolean): void;
  read(): (z.infer<typeof offer> & {rankingId:string}) | undefined;
  save(value: unknown, settled?: z.infer<typeof offer>["adding"]): string;
  finish(): void;
}

type Cursor = z.infer<typeof selection>;

function checkpoint(job:JobRow, raw:string|null) {
  const state = selection.parse(raw === null ? {v:1,book:job.book_id} : JSON.parse(raw));
  if (state.book !== job.book_id || state.book !== JSON.parse(job.payload_json!).bookId)
    throw new Error("Book request changed");
  const {media} = z.object({media:z.array(z.enum(bookFormats)).optional()}).parse(JSON.parse(job.payload_json!));
  const requested = new Set(media?.length ? media : bookFormats);
  if (bookFormats.some(m => state[m] && !requested.has(m)) ||
      (state.completed && (state.attached || bookFormats.some(m => typeof state[m] === "object"))))
    throw Error("Book checkpoint changed format");
  return {state, formats:[...requested].filter(m => state[m] !== "queued")};
}

function pending(state:Cursor) {
  return bookFormats.flatMap(media => {
    const saved = state[media];
    return saved && saved !== "queued" && saved.adding ? [{media,saved}] : [];
  });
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
    const {state} = checkpoint(job,claim.state_json);
    const [first,...rest] = pending(state);
    if (!first) throw new Error("Missing pending registration");
    const {media,saved} = first;
    const plan = restore(ctx.repo,job,media,saved);
    const repair = JSON.parse(job.payload_json!).repairReviewJobId;
    const check = pendingBookRegistration(ctx,state.book,media,plan,
      repair ? "recovery" : saved.approved?.assessment ? "upgrade" : "initial");
    delete state[media];
    return rest.length ? {...check,remaining:z.json().parse(state)} : check;
  },
  prepare({ctx,claim,job,active}, waitsFor) {
    const {repo} = ctx;
    const observing = claim.stage === transferStage;
    const {state,formats} = checkpoint(job,observing ? JSON.stringify(transferAttachment(claim)) : claim.state_json);
    if ((observing || claim.stage === "inspect") && !state.attached) throw Error("Missing acquisition outputs");
    let resumeWatch = observing;
    let inspecting = claim.stage === "inspect";
    repo.assertBookReservation(job);
    delete state.waiting;
    // Only pre-split jobs may already have a completed sibling.
    const [media] = formats;
    if (formats.length > 1 || (!media && state.attached)) throw Error("Ambiguous book acquisition");
    if (!media || state.completed) return {load:async () => null};
    let skipped = false, cancelled = false;
    const progress: BookProgress = {
      media,
      get attachment() { return state.attached; },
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
        return downloadParts(ctx,job,pin,wanted,canReplace,inspecting,transfers => {
          if (resumeWatch) waitsFor.resumeGroup(transfers);
          resumeWatch = false;
          return waitsFor.group(transfers,z.json().parse(state));
        },() => repo.operations.checkpoint(claim,z.json().parse(state),"inspect"));
      },
      withdrawn(missingDemand) { skipped = missingDemand; cancelled = true; },
      read() {
        const saved = state[media];
        return saved && saved !== "queued" ? restore(repo,job,media,saved) : undefined;
      },
      save(value, settled) {
        active();
        const prior = state[media];
        if (prior === "queued" || !isDeepStrictEqual(prior?.adding,settled))
          throw new Error("Unsettled book registration");
        return repo.transaction(() => {
          const selected = checked(media,value);
          const {approved, adding} = selected;
          const id = saveBookRanking(repo,job.id,selected,prior?.rankingId);
          const receipt = pinned.parse({rankingId:id,...(approved && {approved}),...(adding && {adding})});
          repo.operations.checkpoint(claim, z.json().parse({...state,[media]:receipt}), "select");
          state[media] = receipt;
          return id;
        });
      },
      finish() {
        active();
        if (pending(state).length) throw new Error("Unsettled book registration");
        delete state.attached;
        delete state[media];
        state.completed = true;
        repo.operations.checkpoint(claim,z.json().parse(state),"select");
      },
    };
    return {load: () => bookInputs(ctx,job,progress), complete() {
      if (pending(state).length) throw new Error("Unsettled book registration");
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
      state.waiting = [media];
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

async function downloadParts(ctx:WorkerContext,job:JobRow,pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>,
  inspecting:boolean, subscribe:(members:{id:string;clientId:string;nativeId:string}[]) =>
    import("@podible/engine/observation").ObservationWait, inspect:()=>void) {
  const {repo} = ctx;
  const parts = pin.parts.map(saved => {
    const source = repo.bookReleases.get(saved.release);
    const grant = repo.acquisitionParts.source(job,saved.release);
    if (!source || !grant || grant.part !== saved.part || source.info_hash !== saved.hash ||
        grant.infoHash !== saved.hash || source.book_id !== job.book_id) throw Error("Book source changed");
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
