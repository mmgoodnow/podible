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
import { registrationOnly, retainedRegistration } from "../library/book-releases";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { resume, RejectedRelease } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import type { TorrentSnapshot } from "../media/torrent-client";
import { downloadRemainingBytes } from "../media/download-lifecycle";
import { bookImportStages } from "./imports";
import { completeAttachment } from "./media-completion";
import { assertWorkerActive, type WorkerContext } from "./context";
import { bookDownloadClient, bookTransfer, bookGroupReader, type BookTorrentBinding } from "../media/book-torrents";
import { groupObservation } from "./transfer-group";
import { inspectionProgress } from "./transfer-wait";
import { bookFormats } from "../media/formats";
import { pendingBookRegistration } from "./book-registration";

const offer = reviewedBooks.extend({
  ranking: z.strictObject({
    rules: z.string().length(64), backup: z.boolean(), digest: z.string().length(64),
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
const selection = z.object({ v: z.literal(1), book: z.number().int().positive(),
  waiting: z.array(z.enum(["audio","ebook"])).max(2).optional(),
  audio: stored.optional(), ebook: stored.optional() }).strict();

export interface BookProgress {
  withdrawn(formats: MediaType[], all: boolean): void;
  failed(media: MediaType, reason: unknown): void;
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
    const state = checkpoint(job,claim.state_json);
    repo.assertBookReservation(job);
    delete state.waiting;
    const waits = new Map<MediaType, number>();
    let skipped: MediaType[] = [], cancelled = false;
    const progress: BookProgress = {
      withdrawn(formats, all) { skipped = formats; cancelled = all; },
      failed(media, reason) {
        if (!(reason instanceof IndexerSearchError) || reason.retryAfterMs === null) throw reason;
        waits.set(media, reason.retryAfterMs);
      },
      read(media) {
        const saved = state[media];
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
      state.waiting = [...waits.keys()];
      return waitsFor.deferProvider(Math.max(1000,error.retryAfterMs,...waits.values()),z.json().parse(state));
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

const inspectionBinding = z.strictObject({
  clientId: z.string(), rootId: z.string(), rootPath: z.string(), rootToken: z.string(), relativePath: z.string(),
}).nullable();

function inspectionReceipt(release:ReleaseRow, row:BookTorrentBinding|null) {
  if (row && (row.book_id !== release.book_id || !row.releaseIds.includes(release.id)))
    throw new Error("Book inspection binding changed");
  return {v:2 as const,release:release.id,hash:release.info_hash,binding:row && {
    clientId:row.client_id,rootId:row.root_id,rootPath:row.root_path,
    rootToken:row.root_token,relativePath:row.relative_path,
  }};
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
        ...member,inspection:inspectionReceipt(part,binding),
        initialProgress: seen => initialDownloadProgress(writer,seen),
        current: () => repo.bookReleases.get(part.id)?.status === part.status &&
          !repo.assets.findAssetByProducer(writer.id) &&
          unchanged(part,member) &&
          !repo.releaseHealth.isOfferBlocked({key:"",infoHash:part.info_hash}) &&
          bookDownloadAction(repo,writer,part) === "keep",
        observed(complete) {
          if (complete || part.status === "snatched") repo.bookReleases.setStatus(part.id,complete ? "downloaded" : "downloading");
        },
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
        record(seen) {
          if (!seen.complete && repo.bookReleases.get(release.id)?.status === "snatched")
            repo.bookReleases.setStatus(release.id,"downloading");
        },
        stalled(seen) {
          if (!seen) throw new Error("Missing book download observation");
          return new RejectedRelease("stalled",source.key,hash,
            `Torrent stopped making progress; state=${seen.state}; leftBytes=${downloadRemainingBytes(seen)}`);
        },
        inspection:() => repo.transaction(() => {
          assertWorkerActive(ctx);
          current();
          const live = repo.bookReleases.get(release.id);
          if (!live || live.info_hash !== hash || live.status === "imported")
            throw new Error("Download changed before inspection");
          progress.save(pinned);
          return repo.bookReleases.setStatus(release.id,"downloaded");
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
        if (!current || current.info_hash !== release.info_hash || (!owned && !retainedRegistration(current)))
          throw new Error("Download ownership changed before withdrawal");
        repo.bookReleases.setStatus(release.id,"failed",registrationOnly);
        return { to:"cancelled" };
      };
    }};
  },
};
