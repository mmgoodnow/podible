import { operationFailure } from "../job-outcome";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { MediaType, ReleaseRow } from "../app-types";
import { IndexerSearchError } from "../media/indexer-errors";
import { bookQualityAssessmentSchema } from "../library/quality";
import { registrationCacheRef } from "../db/registration-cache";
import { processAcquireJob } from "./acquire";
import { readBookChoices, restoreBookRanking, saveBookRanking } from "./book-selection";
import { reviewedBooks } from "../media/book-ranking";
import { rankingId } from "../media/ranking";
import { requestedForJob } from "./book-demand";
import { registrationOnly, retainedRegistration } from "../library/book-releases";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { bookDownloadAction, DownloadNotWanted, initialDownloadProgress, processDownloadJob } from "./downloads";
import { bookTransfer, bookGroupReader, type BookTorrentBinding } from "../media/book-torrents";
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
  handedOff: z.number().int().nonnegative().optional(),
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
  save(media: MediaType, value: unknown, settled?: z.infer<typeof offer>["adding"]): void;
}

function readSelection(repo:Parameters<typeof restoreBookRanking>[0], jobId:number, media:MediaType,
  saved:z.infer<typeof stored> | undefined) {
  if (!saved || saved === "queued" || !("rankingId" in saved)) return saved;
  const position = saved.approved?.position ?? saved.handedOff ?? 0;
  const plan = restoreBookRanking(repo,jobId,saved.rankingId,position);
  if (plan.decision.selections.some(group => group.parts.some(p => p.mediaType !== media)))
    throw new Error("Wrong format selected");
  return offer.parse({...saved,...plan});
}

export const bookAcquisition: AcquisitionAdapter = {
  failure:"book-acquisition-failed",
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
  async run({ctx,claim,job,active}, waitsFor) {
    const {repo} = ctx;
    const state = selection.parse(claim.state_json ? JSON.parse(claim.state_json) : { v: 1, book: job.book_id });
    if (state.book !== job.book_id || state.book !== JSON.parse(job.payload_json!).bookId)
      throw new Error("Book request changed");
    repo.assertBookReservation(job);
    // A child can win recovery while a sibling's add is still in flight.
    // Only the original operation can settle it under the registration lock.
    const recovery = claim.state_json === null && repo.recoveries.successor(job.id);
    if (recovery) {
      const {sourceJob} = readBookChoices(repo,recovery.ranking);
      if (recovery.coordinator !== null && recovery.coordinator !== sourceJob)
        throw new Error("Registration owner changed");
      const link = repo.getJobExecution(sourceJob);
      const parent = link && repo.operations.get(link.run_id);
      if (!parent || parent.kind !== claim.kind || parent.id === claim.id)
        throw new Error("Missing registration owner");
      if (parent.state_json) {
        const prior = selection.parse(JSON.parse(parent.state_json));
        if (prior.book !== state.book) throw new Error("Registration owner changed");
        if ([prior.audio,prior.ebook].some(plan => plan && plan !== "queued" &&
            plan.adding && plan.approved?.remainingChoices === recovery.ranking)) {
          if (!["ready","running","waiting"].includes(parent.status)) throw new Error("Unresolved registration requires retry");
          return {to:"waiting",stage:claim.stage,deadline:Date.now()+5000};
        }
      }
    }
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
        repo.transaction(() => {
          const receipt = selected !== "queued" && selected.ranking ? pinned.parse({
            rankingId:saveBookRanking(repo,job.id,selected.ranking.rules,selected.approved?.position ?? selected.handedOff ?? 0,
              selected,selected.ranking.backup,selected.ranking.first),
            ...(selected.approved && {approved:selected.approved}),
            ...(selected.adding && {adding:selected.adding}),
            ...(selected.handedOff !== undefined && {handedOff:selected.handedOff}),
          }) : selected;
          repo.operations.checkpoint(claim, z.json().parse({...state, [media]: receipt}), "select");
          state[media] = receipt;
        });
      },
    };
    try {
      await processAcquireJob(ctx, job, progress);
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
    } catch (error) {
      if (!(error instanceof IndexerSearchError) || error.retryAfterMs === null) throw error;
      state.waiting = [...waits.keys()];
      return waitsFor.deferProvider(Math.max(1000,error.retryAfterMs,...waits.values()),z.json().parse(state));
    }
  },
};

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

function observeEdition({ctx,job,claim,active}:Parameters<AcquisitionAdapter["run"]>[0], release:ReleaseRow) {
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
        initialProgress: seen => initialDownloadProgress(JSON.parse(writer.payload_json ?? "{}").telemetry,seen),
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

export const bookDownload: AcquisitionAdapter = {
  failure: (ctx,claim,error) => operationFailure(error,
    ctx.repo.operations.get(claim.id)?.stage === "inspect" ? "import-failed" : "book-transfer-failed"),
  async run(scope, {transferWait}) {
    const {ctx,claim,job,active} = scope;
    const {repo} = ctx;
    const release = job.release_id && repo.bookReleases.get(job.release_id);
    if (!release) throw new Error("Missing book transfer");
    const receipt = { release: release.id, hash: release.info_hash };
    const committed = () => repo.assets.findAssetByProducer(job.id);
    const identity = { release: z.literal(receipt.release), hash: z.literal(receipt.hash) };
    const progress = inspectionProgress(repo.operations,claim,z.discriminatedUnion("v", [
      z.strictObject({ v: z.literal(1), ...identity }),
      z.strictObject({ v: z.literal(2), ...identity, binding: inspectionBinding }),
    ]));
    const inspecting = !!progress.resume;
    const assertBinding = (expected: z.infer<typeof inspectionBinding>) => {
      if (!isDeepStrictEqual(expected, identityOf(release,repo.bookTorrents.get(receipt.hash))))
        throw new Error("Book inspection binding changed");
    };
    // A committed import is acknowledged from its owned files, not the downloader.
    // Old receipts did not say whether this was a managed or legacy transfer.
    if (progress.resume?.v === 2 && !committed()) assertBinding(progress.resume.binding);
    const action = () => bookDownloadAction(repo,job,release);
    try {
      let cancelled = false;
      await processDownloadJob({...ctx,transferWait},job,{
        inspecting,
        observe: inspecting || committed() ? undefined : observeEdition(scope,release),
        inspect(observed) {
          const binding = identityOf(release,observed);
          assertBinding(binding);
          progress.save(inspectionReceipt(release,binding));
        },
        cancelled() { cancelled = true; },
      });
      return cancelled ? "cancelled-by-recovery" : "done";
    } catch (error) {
      if (!(error instanceof DownloadNotWanted)) throw error;
      if (action() === "cancel" && repo.operations.get(claim.id)?.stage !== "inspect" && !committed())
        await repo.bookTorrents.pauseWithdrawn(release.info_hash,release.id,ctx.bookTorrentClient,active);
      return () => {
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
        if (!current || current.info_hash !== receipt.hash || (!owned && !retainedRegistration(current)))
          throw new Error("Download ownership changed before withdrawal");
        repo.bookReleases.setStatus(release.id,"failed",registrationOnly);
        return { to:"cancelled" };
      };
    }
  },
};
