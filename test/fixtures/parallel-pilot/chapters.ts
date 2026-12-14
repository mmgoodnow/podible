import path from "node:path";
import { writeFileSync } from "node:fs";
import { z } from "zod";
import {
  CHAPTER_ANALYSIS_ALGORITHM_VERSION,
  computeManifestationFingerprint,
  persistTranscriptArtifact,
  processChapterAnalysisJob,
  storedTranscriptPayload,
  transcribeAssetWithDeps,
} from "../../../src/library/chapter-analysis";
import { chapterArtifactStep } from "../../../src/library/chapter-execution";
import type { BooksRepo } from "../../../src/repo";
import type { JobRow } from "../../../src/app-types";
import type { WorkerContext } from "../../../src/worker/context";
import type { Transition } from "../movie-machine/scheduler";
import type { Lab, Parts } from "./lab";

export function createChapterJob(repo: BooksRepo, root: string) {
  const book = repo.catalog.createBook({ title: "Parallel experiment", author: "Fixture" });
  const audio = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
  const ebook = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
  const durationMs = 165 * 60_000;
  function asset(id: number, file: string, mime: string, durationMs: number) {
    const local = path.join(root, file);
    writeFileSync(local, "synthetic");
    return repo.assets.addAsset({
      bookId: book.id,
      manifestationId: id,
      kind: "single",
      mime,
      totalSize: 9,
      durationMs,
      files: [{ path: local, size: 9, start: 0, end: 8, durationMs }],
    });
  }
  asset(audio.id, "audio.mp3", "audio/mpeg", durationMs);
  const epub = asset(ebook.id, "book.epub", "application/epub+zip", 0);
  return repo.createJob({
    type: "chapter_analysis",
    bookId: book.id,
    maxAttempts: 1,
    payload: { manifestationId: audio.id, ebookAssetId: epub.id },
  });
}

const boundary = z.object({ title: z.string(), startTime: z.number() });
type Deps = Required<NonNullable<Parameters<typeof processChapterAnalysisJob>[2]>>;
export function chapterDeps(lab: Lab, parts?: Parts): Deps {
  let started = 0;
  return {
    loadEpubEntries: async () => [],
    extractChunkClip: async ({ clipName, tempDir }) => path.join(tempDir, clipName + ".mp3"),
    transcribeChunk: async (_, clip) => {
      const i = Number(clip.match(/chunk-(\d+)-attempt/)![1]);
      const ordinal = ++started;
      if ((lab.fault === "chunks" || lab.fault === "response") && ordinal > 3) {
        // Hold the other workers outside the simulated provider. The controller
        // waits for three atomically persisted chunks before killing the process.
        if (ordinal > 4) for (;;) await Bun.sleep(100);
        await lab.checkpoint("chunks");
      }
      lab.trace("chunk:" + i);
      await Bun.sleep(25);
      lab.trace("response:" + i);
      if (ordinal === 4) await lab.checkpoint("response");
      return { words: [{ raw: "Word" + i, token: "word" + i, startMs: 20000, endMs: 20500 }], segments: [] };
    },
    runAgenticCuration: async (ctx) => {
      const chapters = [];
      const judge = async (i: number) => {
        lab.trace("judge:" + i);
        await Bun.sleep(15);
        return { title: "Chapter " + (i + 1), startTime: i * 900 };
      };
      for (const pair of [
        [0, 1],
        [2, 3],
      ]) {
        const results = parts
          ? await parts.map("boundary", pair, (i) => i, 2, boundary, judge)
          : await Promise.all(
              pair.map((i) => chapterArtifactStep(ctx, "chapter:curation:node:" + i, () => judge(i), boundary)),
            );
        chapters.push(...results);
        if (pair[0] === 0) await lab.checkpoint("curation");
      }
      return {
        result: { accepted: true, strategy: "fixture", notes: null, chapters, warnings: [], audit: [] },
        finalOutput: null,
        newItems: [],
        rawResponses: [],
      };
    },
  };
}

export const chapterState = z.discriminatedUnion("stage", [
  z.object({ stage: z.literal("start") }),
  z.object({ stage: z.enum(["transcribe", "curate"]), fingerprint: z.string() }),
  z.object({ stage: z.literal("done") }),
]);
export async function advanceChapters(
  ctx: WorkerContext,
  job: JobRow,
  state: z.infer<typeof chapterState>,
  parts: Parts,
  lab: Lab,
  guard: () => void,
): Promise<Transition<z.infer<typeof chapterState>>> {
  const { manifestationId } = z.object({ manifestationId: z.number() }).parse(JSON.parse(job.payload_json!));
  const data = ctx.repo.assets.getManifestationWithContainers(manifestationId)!;
  if (data.containers.length !== 1 || state.stage === "done")
    throw new Error("Expected one pilot audio container");
  const fingerprint = await computeManifestationFingerprint(data.containers);
  if (state.stage === "start") return { commit: () => ({ stage: "transcribe", fingerprint }) };
  if (fingerprint !== state.fingerprint) throw new Error("Chapter audio changed");
  const deps = chapterDeps(lab, parts);
  if (state.stage === "transcribe") {
    const { asset, files } = data.containers[0]!;
    // Shared production cache already persists each paid chunk by audio identity
    // and time range. No pilot_parts rows or replay needed for transcription.
    const result = await transcribeAssetWithDeps(
      ctx,
      asset,
      files,
      ctx.repo.catalog.getBookRow(job.book_id!)!,
      data.manifestation,
      ctx.getSettings(),
      deps,
      job,
      [],
    );
    guard();
    const payload = storedTranscriptPayload(result.transcriptWords, result.plans, result.transcriptSegments);
    const transcriptPath = await persistTranscriptArtifact(manifestationId, fingerprint, JSON.stringify(payload));
    return {
      commit() {
        ctx.repo.chapters.saveTranscript({
          manifestationId,
          status: "succeeded",
          source: "whisper_transcript",
          algorithmVersion: CHAPTER_ANALYSIS_ALGORITHM_VERSION,
          fingerprint,
          transcriptPath,
          error: null,
        });
        return { stage: "curate", fingerprint };
      },
    };
  }
  // The real analysis handler validates the published transcript and skips
  // transcription on a cache hit. Never silently start a replacement here.
  await processChapterAnalysisJob(ctx, job, {
    ...deps,
    transcribeChunk: async () => {
      throw new Error("Missing completed transcript");
    },
  });
  return {
    commit() {
      const analysis = ctx.repo.chapters.analysis(manifestationId);
      if (!analysis?.chapters_json || analysis.fingerprint !== fingerprint)
        throw new Error("Missing pilot chapter decisions");
      parts.clear("boundary");
      return { stage: "done" };
    },
  };
}
