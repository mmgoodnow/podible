import { operationFailure } from "../job-outcome";
import type { Transition } from "../db/operations";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { MediaType, ReleaseRow } from "../app-types";
import { IndexerSearchError } from "../media/indexer-errors";
import { bookQualityAssessmentSchema } from "../library/quality";
import { registrationCacheRef } from "../db/registration-cache";
import { bookInputs } from "./acquire";
import { readBookChoices, restoreBookRanking, saveBookRanking } from "./book-selection";
import { reviewedBooks } from "../media/book-ranking";
import { rankingId } from "../media/ranking";
import { requestedForJob } from "./book-demand";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { resume, RejectedRelease } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import type { TorrentSnapshot } from "../media/torrent-client";
import { observeTransfers } from "@podible/engine/observation";
import { TorrentNotFoundError } from "../media/torrent-client";
import { matchesTorrent, downloadRemainingBytes } from "../media/download-lifecycle";
import { bookImportStages } from "./imports";
import { completeAttachment } from "./media-completion";
import { assertWorkerActive, type WorkerContext } from "./context";
import { bookDownloadClient, bookTransfer, bookGroupReader, type BookTorrentBinding } from "../media/book-torrents";
import { groupObservation } from "./transfer-group";
import { inspectionProgress, transferStage, transferAttachment } from "./transfer-wait";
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
    remainingChoices: z.string().length(64).optional(),
    position: z.number().int().nonnegative(),
    assessment: bookQualityAssessmentSchema.nullable(),
    submitted: z.array(z.strictObject({
      part: z.number().int().nonnegative(), key: z.string().min(1),
      releaseId: z.number().int().positive(), cache: registrationCacheRef,
    })).optional(),
  }).optional(),
});
const pinned = offer.omit({ranking:true,decision:true,partIds:true}).extend({rankingId}).strict();
const stored = z.union([pinned,z.literal("queued")]);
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
  attached: attached.optional(),
  waiting: z.array(z.enum(["audio","ebook"])).max(2).optional(),
  audio: stored.optional(), ebook: stored.optional() }).strict();

export interface BookProgress {
  readonly attachment?:Attachment;
  bind(key:string,position:number,releases:ReleaseRow[]):Attachment;
  downloadParts(pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>):ReturnType<typeof downloadParts>;
  clear():void;
  withdrawn(formats: MediaType[], all: boolean): void;
  read(media: MediaType): z.infer<typeof offer> | "queued" | undefined;
  save(media: MediaType, value: unknown, settled?: z.infer<typeof offer>["adding"]): string | undefined;
}

type Cursor = z.infer<typeof selection>;

function checkpoint(job:JobRow, raw:string|null) {
  const state = selection.parse(raw === null ? {v:1,book:job.book_id} : JSON.parse(raw));
  if (state.book !== job.book_id || state.book !== JSON.parse(job.payload_json!).bookId)
    throw new Error("Book request changed");
  return state;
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
  if (saved.approved && saved.approved.remainingChoices !== saved.rankingId)
    throw new Error("Mismatched book selection checkpoint");
  return checked(media,{...saved,...review});
}

export const bookAcquisition: AcquisitionAdapter = {
  failure:"book-acquisition-failed",
  recoverySource({ctx,job},ranking) {
    return {
      writer:readBookChoices(ctx.repo,ranking).sourceJob,
      pending(raw) {
        const prior = selection.parse(JSON.parse(raw));
        if (prior.book !== job.book_id) throw new Error("Registration owner changed");
        return pending(prior).some(({saved}) => saved.approved?.remainingChoices === ranking);
      },
    };
  },
  settlement({ctx,claim,job}) {
    const state = checkpoint(job,claim.state_json);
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
    const state = checkpoint(job,observing ? JSON.stringify(transferAttachment(claim)) : claim.state_json);
    if ((observing || claim.stage === "inspect") && !state.attached) throw Error("Missing acquisition outputs");
    let resumeWatch = observing;
    let inspecting = claim.stage === "inspect";
    repo.assertBookReservation(job);
    delete state.waiting;
    let format: MediaType | undefined;
    let skipped: MediaType[] = [], cancelled = false;
    const progress: BookProgress = {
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
      withdrawn(formats, all) { skipped = formats; cancelled = all; },
      read(media) {
        const saved = state[media];
        if (saved !== "queued") format = media;
        return saved && saved !== "queued" ? restore(repo,job,media,saved) : saved;
      },
      save(media, value, settled) {
        active();
        const prior = state[media] === "queued" ? undefined : state[media];
        if (!isDeepStrictEqual(prior?.adding,settled)) throw new Error("Unsettled book registration");
        return repo.transaction(() => {
          let receipt: z.infer<typeof stored> = "queued";
          if (value !== "queued") {
            const selected = checked(media,value);
            const {approved, adding} = selected;
            const id = saveBookRanking(repo,job.id,selected,prior?.rankingId);
            // Every child must use the same recovery budget, even for an empty tail.
            if (approved && !approved.submitted?.length) approved.remainingChoices = id;
            receipt = pinned.parse({rankingId:id,...(approved && {approved}),...(adding && {adding})});
          }
          if (value === "queued") delete state.attached;
          repo.operations.checkpoint(claim, z.json().parse({...state, [media]: receipt}), "select");
          state[media] = receipt;
          return receipt === "queued" ? undefined : receipt.rankingId;
        });
      },
    };
    return {load: () => bookInputs(ctx,job,progress), complete() {
      if (pending(state).length) throw new Error("Unsettled book registration");
      // A new request can join right up to the terminal write. Recheck under
      // the operation's write lock and preserve the same approved selections.
      return () => {
        if (skipped.some(media => requestedForJob(repo,job.id,state.book,media)))
          return { to:"ready", stage:"select", state:z.json().parse(state) };
        if (cancelled) return { to:"cancelled" };
        return { to:"done" };
      };
    }, failed(error) {
      if (!(error instanceof IndexerSearchError) || error.retryAfterMs === null) throw error;
      if (!format) throw error;
      state.waiting = [format];
      return waitsFor.deferProvider(Math.max(1000,error.retryAfterMs),z.json().parse(state));
    }};
  },
};

class DownloadNotWanted extends Error {}

function bookDownloadAction(repo: WorkerContext["repo"], job: JobRow, release: ReleaseRow) {
  if (job.release_id !== release.id || job.book_id !== release.book_id)
    throw new Error("Missing download authorization");
  return repo.downloadAction(job);
}

function initialDownloadProgress(job: JobRow, seen: TorrentSnapshot) {
  const telemetry = JSON.parse(job.payload_json ?? "{}").telemetry;
  const since = Date.parse(telemetry?.stagnantSince ?? "");
  if (Number.isFinite(since)) return {
    lastBytes:telemetry.lastBytesDone ?? seen.bytesDone ?? -1, progressedAt:since, startedAt:since,
  };
}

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
    return {source,stages:bookImportStages(ctx,job,source,grant,undefined,current),current};
  });
  // Don't repeat an earlier import before saving its newly finished siblings.
  // If the final write committed before a crash, replay publication from disk.
  const outstanding = parts.filter((_,i)=>!repo.assets.findAssetByProducer(job.id,pin.parts[i]!.part));
  const outputs = outstanding.length ? outstanding : parts;
  if (inspecting) return outputs;
  const members = parts.map(({source},i) => {
    const {binding,ref,location} = bookTransfer(repo,source);
    return {part:pin.parts[i]!.part,output:parts[i]!,binding,ref,location,source,client:bookDownloadClient(repo,ctx.bookTorrentClient,source.id),
      transfer:{...ref,id:"torrent:"+pin.parts[i]!.registration}};
  });
  const first = members[0]!;
  const batch = members.length>1 && members.every(m=>m.ref.clientId===first.ref.clientId)
    ? bookGroupReader(first.binding,ctx.bookTorrentClient) : undefined;
  const active = () => parts.forEach(part=>part.current());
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
  return outputs;
}

function observeEdition({ctx,job,claim,active}:Parameters<AcquisitionAdapter["prepare"]>[0], release:ReleaseRow,
  owner:ReturnType<typeof bookTransfer>, wanted:()=>void) {
  const {repo} = ctx;
  if (!repo.bookChoice(job)) return;
  const unchanged = (part:ReleaseRow, expected:typeof owner) => isDeepStrictEqual(bookTransfer(repo,part),expected);
  function assertCurrent() {
    active();
    if (!unchanged(release,owner)) throw new Error("Ordered transfer changed during observation");
    wanted();
  }
  assertCurrent();
  const read = bookGroupReader(owner.binding,ctx.bookTorrentClient);
  if (!read) return;
  return groupObservation(repo,claim,{
    name:"download",job,owner,read,assertCurrent,
    choice: writer => repo.bookChoice(writer),
    subscriber(writer) {
      const part = writer.release_id && repo.bookReleases.get(writer.release_id);
      if (!part || !["snatched","downloading"].includes(part.status)) return;
      const member = bookTransfer(repo,part);
      const {binding} = member;
      if (binding.client_id !== owner.binding.client_id || binding.root_token !== owner.binding.root_token ||
          binding.root_path !== owner.binding.root_path) return;
      return {
        ...member,registrationId:binding.registrationId,inspection:inspectionReceipt(part,binding),
        initialProgress: seen => initialDownloadProgress(writer,seen),
        current: () => repo.bookReleases.get(part.id)?.status === part.status &&
          !repo.assets.findAssetByProducer(writer.id) &&
          unchanged(part,member) &&
          !repo.releaseHealth.isOfferBlocked({key:"",infoHash:part.info_hash}) &&
          bookDownloadAction(repo,writer,part) === "keep",
      };
    },
  });
}

async function bookTransferInputs(scope:Parameters<AcquisitionAdapter["prepare"]>[0],
  release:ReleaseRow, cancelled:()=>void) {
  const {ctx,job} = scope;
  const {repo} = ctx;
  const destination = repo.acquisitionParts.requireDestination(job);
  if (job.book_id !== release.book_id) throw new Error("Import job does not own this book");
  if (job.type === "import") {
    const payload = {...JSON.parse(job.payload_json ?? "{}"),...destination};
    return resume({stage:"inspect",source:release,ports:bookImportStages(ctx,job,release,payload,cancelled)});
  }
  const hash = release.info_hash;
  if (destination.infoHash !== hash) throw new Error("Download identity changed");
  repo.bookChoice(job);
  const committed = repo.assets.findAssetByProducer(job.id);
  const wanted = () => {
    if (bookDownloadAction(repo,job,release) !== "keep") throw new DownloadNotWanted("Download no longer requested");
  };
  const identity = {release:z.literal(release.id),hash:z.literal(hash)};
  const progress = inspectionProgress(repo.operations,scope.claim,z.discriminatedUnion("v", [
    z.strictObject({v:z.literal(1),...identity}),
    z.strictObject({v:z.literal(2),...identity,binding:inspectionBinding}),
  ]));
  const receipt = progress.resume;
  const assertBinding = (expected:Extract<typeof receipt,{v:2}>) => {
    if (!isDeepStrictEqual(expected,inspectionReceipt(release,repo.bookTorrents.get(hash))))
      throw new Error("Book inspection binding changed");
  };
  if (!committed) {
    if (receipt?.v === 2) assertBinding(receipt);
    wanted();
  }
  const stages = bookImportStages(ctx,job,release,{
    preferAgentFirst:destination.preferAgentFirst, manifestationId:destination.manifestationId,
    sequenceInManifestation:destination.sequenceInManifestation, repairReviewJobId:destination.repairReviewJobId,
    audioEditionRequestId:destination.audioEditionRequestId,
  },cancelled,wanted);
  const source = {key:String(release.id),infoHash:hash};
  return resume({stage:"resume", eligibility:{
    // A committed import is acknowledged from owned files, even if the registration is gone.
    isBlocked: () => !committed && repo.releaseHealth.isOfferBlocked({key:"",infoHash:hash}),
  }, saved: committed || receipt ? {...source,read:()=>release} : {...source,attachment:bookTransfer(repo,release)}, ports:{
    ...stages,
    download(attachment) {
      const client = bookDownloadClient(repo,ctx.bookTorrentClient,release.id);
      const pinned = inspectionReceipt(release,attachment.binding);
      const current = () => { wanted(); assertBinding(pinned); };
      return completeAttachment<ReleaseRow | RejectedRelease>(ctx,"download",{
        ref:attachment.ref,location:attachment.location,assertCurrent:current,canReplace:stages.recovery.canReplace,
        observe:observeEdition(scope,release,attachment,wanted) ?? (() => client.inspect(hash)),
        initialProgress:seen => initialDownloadProgress(job,seen),
        control:{whenStable:true,resumeDownload:() => client.resumeDownload(hash,() => {
          assertWorkerActive(ctx);
          current();
        })},
        record: seen => repo.transfers.observe(attachment.binding.registrationId,seen),
        stalled(seen) {
          if (!seen) throw new Error("Missing book download observation");
          return new RejectedRelease("stalled",source.key,hash,
            `Torrent stopped making progress; state=${seen.state}; leftBytes=${downloadRemainingBytes(seen)}`);
        },
        inspection:() => repo.transaction(() => {
          assertWorkerActive(ctx);
          current();
          progress.save(pinned);
          const live = repo.bookReleases.get(release.id);
          if (!live || live.info_hash !== hash || live.status === "imported")
            throw new Error("Download changed before inspection");
          return live;
        }),
      });
    },
  }});
}

export const bookWriter: AcquisitionAdapter = {
  failure: (ctx,claim,error) => operationFailure(error,
    claim.kind === "import" || ctx.repo.operations.get(claim.id)?.stage === "inspect" ? "import-failed" : "book-transfer-failed"),
  prepare(scope) {
    const {ctx,claim,job} = scope;
    const {repo} = ctx;
    const release = job.release_id && repo.bookReleases.get(job.release_id);
    if (!release) throw new Error("Missing book transfer");
    let cancelled = false;
    return {load: () => bookTransferInputs(scope,release,() => { cancelled = true; }),
      complete: () => cancelled ? "cancelled-by-recovery" : "done", failed(error) {
      if (!(error instanceof DownloadNotWanted)) throw error;
      return (): Transition => {
        const decision = bookDownloadAction(repo,job,release);
        // Inspection can have been checkpointed in this very turn. Never
        // rewind to observation if a reader returned or authority is unclear.
        const saved = repo.operations.get(claim.id)!;
        // Quality review may outlive the request after the file import
        // committed. Acknowledge the import without promoting the edition.
        if ((decision === "settle" || decision === "cancel") && repo.assets.findAssetByProducer(job.id))
          return { to:"done" };
        if (decision !== "cancel") {
          const cursor = { stage:saved.stage,
            state:saved.state_json === null ? undefined : z.json().parse(JSON.parse(saved.state_json)) };
          return decision === "keep" ? {to:"ready",...cursor} : {to:"waiting",...cursor,deadline:Date.now()+60_000};
        }
        const current = repo.bookReleases.get(release.id);
        const owned = saved.stage === "inspect" ? current?.status === "downloaded"
          : current?.status === "snatched" || current?.status === "downloading";
        if (!current || current.info_hash !== release.info_hash || (!owned && current.status !== "cancelled"))
          throw new Error("Download ownership changed before withdrawal");
        repo.bookReleases.setStatus(release.id,"cancelled");
        return { to:"cancelled" };
      };
    }};
  },
};
