import { z } from "zod";
import {
  computeManifestationFingerprint, processChapterAnalysisJob, type ChapterAnalysisContext,
} from "../library/chapter-analysis";
import type { ChapterExecutionContext } from "../library/chapter-execution";

const cursor = z.object({
  v: z.literal(1), fingerprint: z.string(), ebook: z.string().nullable(),
  transcript: z.string().nullable(), decisions: z.record(z.string(), z.json()),
}).strict();
type Cursor = z.infer<typeof cursor>;

export function readChapterCursor(stage: string, state: string | null) {
  const saved = cursor.parse(JSON.parse(state ?? "null"));
  if ((stage === "curate") !== Boolean(saved.transcript)) throw new Error("Chapter inputs changed");
  return saved;
}

// Only the decision namespace is writable; a curation tool cannot replace the
// selected inputs, the published transcript, or the stage being resumed.
export function chapterDecisions(saved: Cursor, checkpoint: (state: Cursor) => void): NonNullable<ChapterExecutionContext["decisions"]> {
  return {
    get(name) {
      return Object.hasOwn(saved.decisions, name) ? structuredClone(saved.decisions[name]) : undefined;
    },
    save(name, result) {
      if (name !== "chapter:curation:audible-nodes" && !name.startsWith("chapter:curation:node:"))
        throw new Error("Invalid curation decision");
      const value = z.json().parse(JSON.parse(JSON.stringify(result)));
      const decisions = { ...saved.decisions, [name]: value };
      checkpoint({ ...saved, decisions });
      saved.decisions = decisions;
    },
  };
}

type Identify = Pick<ChapterAnalysisContext, "inputs" | "assertOperationActive"> & { stage: "identify" };
type Work = { id: number; attempt_count: number; fingerprint: string; ebook: string | null; transcript: string | null };

export async function advanceChapters(ctx: Identify | ChapterAnalysisContext, job: Work | undefined) {
  ctx.assertOperationActive();
  const inputs = ctx.inputs();
  if (!inputs) return "done" as const;
  const { audio, text } = inputs;
  const fingerprint = await computeManifestationFingerprint(audio.containers);
  const ebook = text ? await computeManifestationFingerprint([text]) : null;
  ctx.assertOperationActive();
  const state: Cursor = { v: 1, fingerprint, ebook, transcript: null, decisions: {} };
  if (ctx.stage === "identify")
    return { to: "ready" as const, stage: "transcribe", state };
  if (!job || job.fingerprint !== fingerprint || job.ebook !== ebook)
    throw new Error("Chapter inputs changed");
  const path = await processChapterAnalysisJob(ctx, {
    id: job.id, attempt_count: job.attempt_count, fingerprint, ebookAssetId: text?.asset.id ?? null, transcript: job.transcript,
  });
  if (!path) return "done" as const;
  return { to: "ready" as const, stage: "curate", state: { ...state, transcript: path } };
}
