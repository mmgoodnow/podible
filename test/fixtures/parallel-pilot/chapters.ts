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
