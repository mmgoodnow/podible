import { notifyJobFailure } from "./failure";
import { z } from "zod";
import type { MediaType } from "../app-types";
import type { Claim } from "../db/operations";
import { IndexerSearchError } from "../media/indexer-errors";
import { processAcquireJob } from "./acquire";
import type { WorkerContext } from "./context";
import { runJobOperation } from "./job-operation";
import { processDownloadJob } from "./downloads";
import { withTransferWait } from "./transfer-wait";

const part = z.object({
  mediaType: z.enum(["audio","ebook"]), title: z.string(), provider: z.string(),
  url: z.string(), guid: z.string().nullable(), infoHash: z.string().nullable(),
  sizeBytes: z.number().nullable(), seeders: z.number().nullable(), leechers: z.number().nullable(),
  raw: z.record(z.string(), z.json()),
});
const offer = z.object({
  partIds: z.array(z.array(z.number().int().positive())).nullable(),
  decision: z.object({
    mode: z.enum(["deterministic","agent"]), trigger: z.enum(["none","forced","prior_failure","low_confidence"]),
    confidence: z.number(), reason: z.string(), error: z.string().nullable(),
    selections: z.array(z.object({
      manifestation: z.object({ label: z.string().nullable(), editionNote: z.string().nullable(), language: z.string().nullable() }),
      parts: z.array(part).min(1), matchingCopies: z.array(z.array(part)).optional(),
    })),
  }),
});
const format = z.union([offer, z.literal("queued")]);
const selection = z.object({ v: z.literal(1), book: z.number().int().positive(),
  waiting: z.array(z.enum(["audio","ebook"])).max(2).optional(),
  audio: format.optional(), ebook: format.optional() }).strict();

export interface BookProgress {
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
    const progress: BookProgress = {
      failed(media, reason) {
        if (!(reason instanceof IndexerSearchError) || reason.retryAfterMs === null) throw reason;
        waits.set(media, reason.retryAfterMs);
      },
      read: media => state[media],
      save(media, value) {
        active();
        const selected = format.parse(value);
        if (selected !== "queued" && selected.decision.selections.some(group =>
          group.parts.some(p => p.mediaType !== media))) throw new Error("Wrong format selected");
        state[media] = selected;
        repo.operations.checkpoint(claim, z.json().parse(state), "select");
      },
    };
    try {
      await processAcquireJob({ repo, getSettings: ctx.getSettings, onLog: ctx.onLog, modelProvider: ctx.modelProvider,
        bookTorrentClient: ctx.bookTorrentClient, assertOperationActive: active }, job, progress);
      return { to: "done" };
    } catch (error) {
      if (!(error instanceof IndexerSearchError) || error.retryAfterMs === null) throw error;
      state.waiting = [...waits.keys()];
      return { to: "waiting", deadline: Date.now() + Math.ceil(Math.max(1000, error.retryAfterMs, ...waits.values())),
        stage: "wait-provider", state: z.json().parse(state) };
    }
  }, (job, code) => notifyJobFailure(ctx, job, code));
}

export function advanceBookDownload(ctx: BookContext & Pick<WorkerContext, "downloadNetworkAvailable" | "onAcquisitionChange">, claim: Claim) {
  return runJobOperation(ctx.repo, claim, "book-transfer-failed", async (repo, job, active) => {
    if (claim.kind !== "download") throw new Error("Invalid book transfer");
    let handoff: (() => void) | undefined;
    const result = await withTransferWait(repo.operations, claim, transferWait =>
      processDownloadJob({ repo, transferWait, getSettings: ctx.getSettings, onLog: ctx.onLog,
        bookTorrentClient: ctx.bookTorrentClient, downloadNetworkAvailable: ctx.downloadNetworkAvailable,
        onAcquisitionChange: ctx.onAcquisitionChange, assertOperationActive: active }, job, commit => { handoff = commit; }));
    // Stall recovery atomically cancels this job and may start a different acquisition.
    if (result.parked || ctx.repo.operations.get(claim.id)?.status === "cancelled") return "parked";
    // Publish the child only inside the parent's final lease-checked transaction.
    if (!handoff) throw new Error("Completed download lost its import handoff");
    const commit = handoff;
    return () => { commit(); return { to: "done" }; };
  });
}
