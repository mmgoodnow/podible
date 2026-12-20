import type { Stores } from "../runtime/capabilities";
import type { WorkerServices } from "./context";
import { jobFailure } from "../job-outcome";
import { sendPushoverNotification } from "../notify";
import type { JobRow } from "../app-types";

import { log as workerLog } from "@podible/application/capabilities";
import { z } from "zod";

const alert = z.object({
  notifyOnFailure: z.literal(true),
  media: z.array(z.enum(["audio", "ebook"])).nullish(),
  failureContext: z.string().nullish(),
});

type FailureContext = Stores<"catalog"> & Pick<WorkerServices, "getSettings" | "onLog">;

async function notifyBestEffort(ctx: Pick<FailureContext, "getSettings" | "onLog">, title: string, message: string): Promise<boolean> {
  try {
    const result = await sendPushoverNotification(ctx.getSettings(), { title, message });
    if (!result.delivered) {
      workerLog(ctx, `[notify] skipped reason=${result.reason ?? "disabled"} title=${JSON.stringify(title)}`);
      return false;
    }
    workerLog(ctx, `[notify] delivered title=${JSON.stringify(title)}`);
    return true;
  } catch {
    workerLog(ctx, `[notify] failed title=${JSON.stringify(title)}`);
    return false;
  }
}

async function maybeNotifyAcquireFailure(ctx: FailureContext, job: JobRow, message: string): Promise<void> {
  if (job.type !== "acquire") return;
  let raw: unknown;
  try { raw = JSON.parse(job.payload_json ?? "null"); } catch { return; }
  const parsed = alert.safeParse(raw);
  if (!parsed.success) return;
  const payload = parsed.data;

  const media = payload.media && payload.media.length > 0 ? payload.media.join(",") : "audio,ebook";
  const book = job.book_id ? ctx.repo.catalog.getBookRow(job.book_id) : null;
  const title = "Podible recovery failed";
  const body = [
    `Book: ${book ? `${book.title} by ${book.author}` : `book ${job.book_id ?? "unknown"}`}`,
    `Media: ${media}`,
    `Context: ${/^Auto-reacquire after stalled torrent for release \d+$/.test(payload.failureContext ?? "") ? payload.failureContext : "auto-recovery"}`,
    `Reason: ${message}`
  ].join("\n");
  await notifyBestEffort(ctx, title, body);
}

export async function notifyJobFailure(ctx: FailureContext, job: JobRow, error: unknown): Promise<void> {
  const message = jobFailure(job.type, error instanceof Error ? error.message : String(error)).message;
  await maybeNotifyAcquireFailure(ctx, job, message);
  workerLog(ctx, `[execution] job=${job.id} type=${job.type} failed error=${message}`);
}
