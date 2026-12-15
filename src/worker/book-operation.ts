import { notifyJobFailure } from "./failure";
import { operationFailure } from "../job-outcome";
import { z } from "zod";
import type { MediaType } from "../app-types";
import type { Claim } from "../db/operations";
import { IndexerSearchError } from "../media/indexer-errors";
import { bookQualityAssessmentSchema } from "../library/quality";
import { registrationCacheRef } from "../db/registration-cache";
import { processAcquireJob } from "./acquire";
import { restoreBookRanking, reviewedBooks, saveBookRanking } from "./book-selection";
import { rankingId } from "./selection";
import { requestedForJob } from "./book-demand";
import { registrationOnly, retainedRegistration } from "../library/book-releases";
import { bookTransferIntent } from "../media/book-search";
import type { WorkerContext } from "./context";
import { runJobOperation } from "./job-operation";
import { processDownloadJob } from "./downloads";
import { withTransferWait } from "./transfer-wait";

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
  save(media: MediaType, value: unknown): void;
}

type BookContext = Pick<WorkerContext, "repo" | "getSettings" | "onLog" | "bookTorrentClient">;

export function advanceBook(ctx: BookContext & Pick<WorkerContext, "modelProvider">, claim: Claim) {
  return runJobOperation(ctx.repo, claim, "book-acquisition-failed", async (repo, job, active) => {
    if (claim.kind !== "acquire") throw new Error("Invalid book operation");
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
        const saved = state[media];
        if (!saved || saved === "queued" || !("rankingId" in saved)) return saved;
        const position = saved.approved?.position ?? saved.handedOff ?? 0;
        const plan = restoreBookRanking(repo,job.id,saved.rankingId,position);
        if (plan.decision.selections.some(group => group.parts.some(p => p.mediaType !== media)))
          throw new Error("Wrong format selected");
        return offer.parse({...saved,...plan});
      },
      save(media, value) {
        active();
        const selected = format.parse(value);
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
      await processAcquireJob({ repo, getSettings: ctx.getSettings, onLog: ctx.onLog, modelProvider: ctx.modelProvider,
        bookTorrentClient: ctx.bookTorrentClient, assertOperationActive: active }, job, progress);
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
      return { to: "waiting", deadline: Date.now() + Math.ceil(Math.max(1000, error.retryAfterMs, ...waits.values())),
        stage: "wait-provider", state: z.json().parse(state) };
    }
  }, (job, code) => notifyJobFailure(ctx, job, code));
}

export function advanceBookDownload(ctx: BookContext & Pick<WorkerContext, "downloadNetworkAvailable" | "onAcquisitionChange" | "modelProvider">, claim: Claim) {
  const failure = (error: unknown) => operationFailure(error,
    ctx.repo.operations.get(claim.id)?.stage === "inspect" ? "import-failed" : "book-transfer-failed");
  return runJobOperation(ctx.repo, claim, failure, async (repo, job, active) => {
    if (claim.kind !== "download") throw new Error("Invalid book transfer");
    const release = job.release_id && repo.bookReleases.get(job.release_id);
    if (!release) throw new Error("Missing book transfer");
    const receipt = { v: 1, release: release.id, hash: release.info_hash };
    const inspecting = claim.stage === "inspect";
    if (inspecting) z.object({
      v: z.literal(1), release: z.literal(receipt.release), hash: z.literal(receipt.hash),
    }).strict().parse(JSON.parse(claim.state_json ?? "null"));
    const wanted = () => {
      const live = repo.getJob(job.id);
      if (!live || live.release_id !== release.id) throw new Error("Missing download authorization");
      return !bookTransferIntent.parse(JSON.parse(live.payload_json ?? "{}")).requiresDemand ||
        requestedForJob(repo,job.id,release.book_id,release.media_type);
    };
    const withdrawn = new Error("Download no longer requested");
    try {
      const result = await withTransferWait(repo.operations, claim, transferWait =>
        processDownloadJob({ repo, transferWait, getSettings: ctx.getSettings, onLog: ctx.onLog,
          bookTorrentClient: ctx.bookTorrentClient, downloadNetworkAvailable: ctx.downloadNetworkAvailable,
          onAcquisitionChange: ctx.onAcquisitionChange, modelProvider: ctx.modelProvider, assertOperationActive: active }, job, {
          inspecting, inspect: () => repo.operations.checkpoint(claim, receipt, "inspect"),
          assertWanted() { if (!wanted()) throw withdrawn; },
        }));
      if (result.parked || ctx.repo.operations.get(claim.id)?.status === "cancelled") return "parked";
      return { to: "done" };
    } catch (error) {
      if (error !== withdrawn) throw error;
      await repo.bookTorrents.pauseWithdrawn(release.info_hash,release.id,ctx.bookTorrentClient,active);
      return () => {
        if (wanted()) return { to:"ready", stage:claim.stage,
          state:claim.state_json === null ? undefined : z.json().parse(JSON.parse(claim.state_json)) };
        const current = repo.bookReleases.get(release.id);
        if (!current || current.info_hash !== receipt.hash ||
            (!retainedRegistration(current) && !["snatched","downloading"].includes(current.status)))
          throw new Error("Download ownership changed before withdrawal");
        repo.bookReleases.setStatus(release.id,"failed",registrationOnly);
        return { to:"cancelled" };
      };
    }
  });
}
