import { operationFailure } from "../job-outcome";
import type { Transition } from "../db/operations";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { MediaType, ReleaseRow } from "../app-types";
import { IndexerSearchError } from "../media/indexer-errors";
import { bookQualityAssessmentSchema } from "../library/quality";
import { registrationCacheRef } from "../db/registration-cache";
import { fulfill } from "@podible/engine/acquisition";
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
  }).optional(),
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
const format = z.union([offer, z.literal("queued")]);
const pinned = offer.omit({ranking:true,decision:true,partIds:true}).extend({rankingId}).strict();
const stored = z.union([pinned,format]);
const selection = z.object({ v: z.literal(1), book: z.number().int().positive(),
  waiting: z.array(z.enum(["audio","ebook"])).max(2).optional(),
  audio: stored.optional(), ebook: stored.optional() }).strict();

export interface BookProgress {
  withdrawn(formats: MediaType[], all: boolean): void;
  failed(media: MediaType, reason: unknown): void;
  read(media: MediaType): z.infer<typeof format> | undefined;
  save(media: MediaType, value: unknown, settled?: z.infer<typeof offer>["adding"]): string | undefined;
}

function readSelection(repo:Parameters<typeof restoreBookRanking>[0], jobId:number, media:MediaType,
  saved:z.infer<typeof stored> | undefined) {
  if (!saved || saved === "queued" || !("rankingId" in saved)) return saved;
  const position = saved.approved?.position ?? 0;
  const plan = restoreBookRanking(repo,jobId,saved.rankingId,position);
  if (plan.decision.selections.some(group => group.parts.some(p => p.mediaType !== media)))
    throw new Error("Wrong format selected");
  return offer.parse({...saved,...plan});
}

export const bookAcquisition: AcquisitionAdapter = {
  failure:"book-acquisition-failed",
  recoverySource({ctx,job},ranking) {
    return {
      writer:readBookChoices(ctx.repo,ranking).sourceJob,
      pending(checkpoint) {
        const prior = selection.parse(JSON.parse(checkpoint));
        if (prior.book !== job.book_id) throw new Error("Registration owner changed");
        return bookFormats.some(format => {
          const plan = prior[format];
          return !!plan && plan !== "queued" && !!plan.adding && plan.approved?.remainingChoices === ranking;
        });
      },
    };
  },
  settlement({ctx,claim,job}) {
    const state = selection.parse(JSON.parse(claim.state_json ?? "null"));
    const payload = JSON.parse(job.payload_json!);
    if (state.book !== job.book_id || state.book !== payload.bookId) throw new Error("Book request changed");
    const pins = bookFormats.filter(media => {
      const plan = state[media];
      return plan && plan !== "queued" && plan.adding;
    });
    const media = pins[0];
    const plan = media && readSelection(ctx.repo,job.id,media,state[media]);
    if (!media || !plan || plan === "queued") throw new Error("Missing pending registration");
    const reason = payload.repairReviewJobId ? "recovery" : plan.approved?.assessment ? "upgrade" : "initial";
    const check = pendingBookRegistration(ctx,state.book,media,plan,reason);
    delete state[media];
    return pins.length > 1 ? {...check,remaining:z.json().parse(state)} : check;
  },
  plan({ctx,claim,job,active}, waitsFor) {
    const {repo} = ctx;
    const state = selection.parse(claim.state_json ? JSON.parse(claim.state_json) : { v: 1, book: job.book_id });
    if (state.book !== job.book_id || state.book !== JSON.parse(job.payload_json!).bookId)
      throw new Error("Book request changed");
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
        return readSelection(repo,job.id,media,state[media]);
      },
      save(media, value, settled) {
        active();
        const selected = format.parse(value);
        const prior = state[media];
        const pending = prior && prior !== "queued" ? prior.adding : undefined;
        if (!isDeepStrictEqual(pending,settled)) throw new Error("Unsettled book registration");
        if (selected !== "queued" && selected.decision.selections.some(group =>
          group.parts.some(p => p.mediaType !== media))) throw new Error("Wrong format selected");
        return repo.transaction(() => {
          let receipt: z.infer<typeof stored> = selected;
          let id: string | undefined;
          if (selected !== "queued" && selected.ranking) {
            const {ranking, approved, adding} = selected;
            id = saveBookRanking(repo,job.id,ranking.rules,approved?.position ?? 0,selected,ranking.backup,ranking.first);
            // Every child must use the same recovery budget, even for an empty tail.
            if (approved && !approved.submitted?.length) approved.remainingChoices = id;
            receipt = pinned.parse({rankingId:id,...(approved && {approved}),...(adding && {adding})});
          }
          repo.operations.checkpoint(claim, z.json().parse({...state, [media]: receipt}), "select");
          state[media] = receipt;
          return id;
        });
      },
    };
    return fulfill(() => bookInputs(ctx,job,progress), () => {
      for (const media of ["audio","ebook"] as const) {
        const plan = state[media];
        if (plan && plan !== "queued" && plan.adding) throw new Error("Unsettled book registration");
      }
      // A new request can join right up to the terminal write. Recheck under
      // the operation's write lock and preserve the same approved selections.
      return () => {
        if (skipped.some(media => requestedForJob(repo,job.id,state.book,media)))
          return { to:"ready", stage:"select", state:z.json().parse(state) };
        if (cancelled) return { to:"cancelled" };
        return { to:"done" };
      };
    }, error => {
      if (!(error instanceof IndexerSearchError) || error.retryAfterMs === null) throw error;
      state.waiting = [...waits.keys()];
      return waitsFor.deferProvider(Math.max(1000,error.retryAfterMs,...waits.values()),z.json().parse(state));
    });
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

function identityOf(release:ReleaseRow, row:BookTorrentBinding|null) {
  if (!row) return null;
  if (row.book_id !== release.book_id || !row.releaseIds.includes(release.id))
    throw new Error("Book inspection binding changed");
  return { clientId:row.client_id,rootId:row.root_id,rootPath:row.root_path,
    rootToken:row.root_token,relativePath:row.relative_path };
}

function inspectionReceipt(release:ReleaseRow, binding:z.infer<typeof inspectionBinding>) {
  return {v:2 as const,release:release.id,hash:release.info_hash,binding};
}

function observeEdition({ctx,job,claim,active}:Parameters<AcquisitionAdapter["plan"]>[0], release:ReleaseRow) {
  const {repo} = ctx;
  if (!repo.bookChoice(job) || bookDownloadAction(repo,job,release) !== "keep") return;
  const owner = bookTransfer(repo,release);
  const read = bookGroupReader(owner.binding,ctx.bookTorrentClient);
  if (!read) return;
  return groupObservation(repo,claim,{
    name:"download",job,owner,read,
    choice: writer => repo.bookChoice(writer),
    assertCurrent() {
      active();
      if (!isDeepStrictEqual(bookTransfer(repo,release),owner))
        throw new Error("Ordered transfer changed during observation");
      if (bookDownloadAction(repo,job,release) !== "keep") throw new DownloadNotWanted();
    },
    subscriber(writer) {
      const part = writer.release_id && repo.bookReleases.get(writer.release_id);
      if (!part || !["snatched","downloading"].includes(part.status)) return;
      const member = bookTransfer(repo,part);
      const {binding} = member;
      if (binding.client_id !== owner.binding.client_id || binding.root_token !== owner.binding.root_token ||
          binding.root_path !== owner.binding.root_path) return;
      const identity = identityOf(part,binding);
      return {
        ...member,inspection:inspectionReceipt(part,identity),
        initialProgress: seen => initialDownloadProgress(writer,seen),
        current: () => repo.bookReleases.get(part.id)?.status === part.status &&
          !repo.assets.findAssetByProducer(writer.id) &&
          isDeepStrictEqual(bookTransfer(repo,part),member) &&
          !repo.releaseHealth.isOfferBlocked({key:"",infoHash:part.info_hash}) &&
          bookDownloadAction(repo,writer,part) === "keep",
        observed(complete) {
          if (complete || part.status === "snatched") repo.bookReleases.setStatus(part.id,complete ? "downloaded" : "downloading");
        },
      };
    },
  });
}

async function bookTransferInputs(scope:Parameters<AcquisitionAdapter["plan"]>[0],
  release:ReleaseRow, cancelled:()=>void) {
  const {ctx,job} = scope;
  const {repo} = ctx;
  const destination = repo.acquisitionParts.requireDestination(job);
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
  const assertBinding = (expected:z.infer<typeof inspectionBinding>) => {
    if (!isDeepStrictEqual(expected,identityOf(release,repo.bookTorrents.get(hash))))
      throw new Error("Book inspection binding changed");
  };
  const receipt = progress.resume;
  if (!committed) {
    if (receipt?.v === 2) assertBinding(receipt.binding);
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
    download({ref,location,binding}) {
      const client = bookDownloadClient(repo,ctx.bookTorrentClient,release.id);
      const pinned = identityOf(release,binding);
      const current = () => { wanted(); assertBinding(pinned); };
      return completeAttachment<ReleaseRow | RejectedRelease>(ctx,"download",{
        ref,location,assertCurrent:current,canReplace:stages.recovery.canReplace,
        observe:observeEdition(scope,release) ?? (() => client.inspect(hash)),
        initialProgress:seen => initialDownloadProgress(job,seen),
        control:{whenStable:true,resume:() => client.resumeDownload(hash,() => {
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
          progress.save(inspectionReceipt(release,pinned));
          return repo.bookReleases.setStatus(release.id,"downloaded");
        }),
      });
    },
  }});
}

export const bookDownload: AcquisitionAdapter = {
  failure: (ctx,claim,error) => operationFailure(error,
    ctx.repo.operations.get(claim.id)?.stage === "inspect" ? "import-failed" : "book-transfer-failed"),
  plan(scope, {transferWait}) {
    const {ctx,claim,job} = scope;
    const {repo} = ctx;
    const release = job.release_id && repo.bookReleases.get(job.release_id);
    if (!release) throw new Error("Missing book transfer");
    const committed = () => repo.assets.findAssetByProducer(job.id);
    const action = () => bookDownloadAction(repo,job,release);
    let cancelled = false;
    return fulfill(() => bookTransferInputs({...scope,ctx:{...ctx,transferWait}},release,() => { cancelled = true; }),
      () => cancelled ? "cancelled-by-recovery" as const : "done" as const, error => {
      if (!(error instanceof DownloadNotWanted)) throw error;
      return (): Transition => {
        const decision = action();
        // Inspection can have been checkpointed in this very turn. Never
        // rewind to observation if a reader returned or authority is unclear.
        const saved = repo.operations.get(claim.id)!;
        const cursor = { stage:saved.stage,
          state:saved.state_json === null ? undefined : z.json().parse(JSON.parse(saved.state_json)) };
        if (decision === "keep") return { to:"ready", ...cursor };
        // Quality review may outlive the request after the file import
        // committed. Acknowledge the import without promoting the edition.
        if (decision !== "hold" && committed()) return { to:"done" };
        if (decision !== "cancel") return { to:"waiting", ...cursor, deadline:Date.now()+60_000 };
        const current = repo.bookReleases.get(release.id);
        const owned = saved.stage === "inspect" ? current?.status === "downloaded"
          : current?.status === "snatched" || current?.status === "downloading";
        if (!current || current.info_hash !== release.info_hash || (!owned && !retainedRegistration(current)))
          throw new Error("Download ownership changed before withdrawal");
        repo.bookReleases.setStatus(release.id,"failed",registrationOnly);
        return { to:"cancelled" };
      };
    });
  },
};
