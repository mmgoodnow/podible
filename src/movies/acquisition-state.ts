import type { MovieStage } from "./types";
import { z } from "zod";

const id = z.number().int().positive();
const outcome = z.object({
  transfer: z.object({ downloadId: id }).optional(),
  selection: z.object({ offerKey: z.string().nullable().optional(), reason: z.string().optional() }).optional(),
  importDecision: z.object({ reason: z.string().optional() }).optional(),
});

function movieOutcome(json: string | null | undefined) {
  if (!json) return null;
  try { return outcome.parse(JSON.parse(json)); }
  catch { return null; }
}

// A failed match can also mean no disk space or exhausted attempts. Only
// an explicit wait event means the request will watch the feed for a copy.
export function movieProgress(stage: MovieStage | null, finished: boolean, json: string | null | undefined) {
  const decision = movieOutcome(json);
  const downloading = !finished && stage === "downloading";
  return {
    decision,
    acceptsDownload(id: number) {
      // Old jobs without a stage can still have live client telemetry.
      // Never substitute another attempt for a missing or malformed selection.
      if (finished || (stage !== null && !downloading) || (json && !decision)) return false;
      return !decision?.transfer || decision.transfer.downloadId === id;
    },
    stage: stage ?? "requested" as const,
    waiting: finished && stage === "waiting",
    showTransfer: downloading,
  };
}

const observation = z.object({
  bytesDone: z.number().nonnegative().nullable(), sizeBytes: z.number().nonnegative().nullable(),
  downloadBytesPerSecond: z.number().nonnegative().nullable(),
});

export function movieDownload(json?: string | null) {
  if (!json) return null;
  try {
    const { bytesDone, sizeBytes, downloadBytesPerSecond } = observation.parse(JSON.parse(json));
    return { bytesDone, sizeBytes, bytesPerSecond: downloadBytesPerSecond };
  } catch { return null; }
}
