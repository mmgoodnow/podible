import { operationRow } from "../fixtures/operation-row";
import { forTranscriptReads } from "../fixtures/inputs";
import { describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { initializeApplication } from "../../src/db";
import { loadStoredManifestationTranscriptPayload, type ChapterAnalysisDeps } from "../../src/library/chapter-analysis";
import { chapterArtifactStep } from "../../src/library/chapter-execution";
import type { ChapterCurationContext } from "../../src/library/chapter-curation-tools";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { z } from "zod";
import { tickJob } from "../fixtures/native-worker";

function expire(db: Database) {
  db.exec("UPDATE operations SET due_ms=0 WHERE kind='chapter_analysis'");
}

async function fixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-chapter-durable-"));
  const dbPath = path.join(root, "library.sqlite");
  const db = new Database(dbPath);
  initializeApplication(db);
  const repo = testStores(db);
  const book = repo.catalog.createBook({ title: "Durable Chapters", author: "Test" });
  const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
  for (let i = 0; i < 2; i++) {
    const audioPath = path.join(root, `audio-${i}.mp3`);
    await writeFile(audioPath, `audio-${i}`);
    repo.assets.addAsset({ bookId: book.id, manifestationId: manifestation.id, sequenceInManifestation: i,
      kind: "single", mime: "audio/mpeg", totalSize: 7, durationMs: 60_000,
      files: [{ path: audioPath, size: 7, start: 0, end: 6, durationMs: 60_000 }] });
  }
  const epubPath = path.join(root, "book.epub");
  await writeFile(epubPath, "test epub");
  const ebookManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
  const ebook = repo.assets.addAsset({ bookId: book.id, manifestationId: ebookManifestation.id,
    kind: "single", mime: "application/epub+zip", totalSize: 9,
    files: [{ path: epubPath, size: 9, start: 0, end: 8, durationMs: 0 }] });
  const job = repo.jobs.schedule({ type: "chapter_analysis", bookId: book.id,
    payload: { manifestationId: manifestation.id, ebookAssetId: ebook.id } });
  const ctx = { db: repo.db, getSettings: () => defaultSettings({ agents: { apiKey: "fake", timeoutMs: 1000 } }), onLog() {} };
  await tickJob(ctx, job.id);
  expect(repo.operations.get(operationRow(repo.db, job.id)!.id)?.stage).toBe("transcribe");
  const advance = (chapterDeps: Partial<ChapterAnalysisDeps>, current = repo) =>
    tickJob({ ...ctx, db: current.db, chapterDeps }, job.id);
  return { root, db, dbPath, repo, manifestation, job, advance };
}

describe("durable chapter pipeline", () => {
  test.each(["chunk", "publication"])("resumes after %s checkpoint and reopening without repeating paid chunks", async (interruption) => {
    const f = await fixture();
    let interrupted = false;
    let paid = 0;
    let curated = 0;
    const deps = {
      loadEpubEntries: async () => [],
      extractChunkClip: async () => {
        if (interruption === "chunk" && paid === 1 && !interrupted) {
          interrupted = true;
          expire(f.db);
        }
        return path.join(f.root, "clip.mp3");
      },
      transcribeChunk: async () => { paid++; return { words: [{ raw: "hello", token: "hello", startMs: 1000, endMs: 2000 }], segments: [] }; },
      runAgenticCuration: async () => { curated++; return { result: null, finalOutput: null, newItems: [], rawResponses: [] }; },
    };
    try {
      if (interruption === "chunk") {
        await expect(f.advance(deps)).rejects.toThrow("lost exclusive ownership");
      } else {
        await f.advance(deps);
        expect(f.repo.chapters.transcript(f.manifestation.id)?.status).toBe("succeeded");
      }
      expect(paid).toBe(interruption === "chunk" ? 1 : 2);
      f.db.close();
      const reopened = new Database(f.dbPath);
      try {
        const repo = testStores(reopened);
        if (interruption === "chunk") await f.advance(deps, repo);
        const pending = repo.operations.get(operationRow(repo.db, f.job.id)!.id)!;
        expect(pending.stage).toBe("curate");
        expect(JSON.parse(pending.state_json!).transcript).toBe(repo.chapters.transcript(f.manifestation.id)?.transcript_path);
        expect(pending.state_json).not.toContain('"words":');
        await f.advance(deps, repo);
        expect(repo.jobs.getJob(f.job.id)?.status).toBe("succeeded");
        expect(paid).toBe(2);
        expect(curated).toBe(1);
        const transcript = await loadStoredManifestationTranscriptPayload(forTranscriptReads(repo), f.manifestation.id);
        expect(transcript?.words.map((w) => w.startMs)).toEqual([1000, 61_000]);
        expect(repo.chapters.transcript(f.manifestation.id)?.status).toBe("succeeded");
        expect(repo.chapters.analysis(f.manifestation.id)?.status).toBe("succeeded");
      } finally { reopened.close(); }
    } finally { try { f.db.close(); } catch {} await rm(f.root, { recursive: true, force: true }); }
  });

  test.each(["transcription", "curation"])("stale owner during %s cannot publish or mark failure", async (stage) => {
    const f = await fixture();
    try {
      const deps = {
        loadEpubEntries: async () => [],
        extractChunkClip: async () => path.join(f.root, "clip.mp3"),
        transcribeChunk: async () => {
          if (stage === "transcription") expire(f.db);
          return { words: [{ raw: "hello", token: "hello", startMs: 1000, endMs: 2000 }], segments: [] };
        },
        runAgenticCuration: async () => {
          expire(f.db);
          return { result: null, finalOutput: null, newItems: [], rawResponses: [] };
        },
      };
      if (stage === "curation") await f.advance(deps);
      await expect(f.advance(deps)).rejects.toThrow("lost exclusive ownership");
      expect(f.repo.chapters.analysis(f.manifestation.id)?.status).not.toBe("succeeded");
      expect(f.repo.chapters.analysis(f.manifestation.id)?.status).not.toBe("failed");
      if (stage === "transcription") expect(f.repo.chapters.transcript(f.manifestation.id)?.status).not.toBe("succeeded");
    } finally { f.db.close(); await rm(f.root, { recursive: true, force: true }); }
  });

  test("curation resumes completed node decisions after ownership loss", async () => {
    const f = await fixture();
    const calls: number[] = [];
    let resuming = false;
    const decision = z.object({ accepted: z.boolean(), node: z.number() });
    const deps = {
      loadEpubEntries: async () => [],
      extractChunkClip: async () => path.join(f.root, "clip.mp3"),
      transcribeChunk: async () => ({ words: [{ raw: "hello", token: "hello", startMs: 1000, endMs: 2000 }], segments: [] }),
      runAgenticCuration: async (ctx: ChapterCurationContext) => {
        for (const node of [1, 2]) {
          await chapterArtifactStep(ctx, `chapter:curation:node:${node}`, async () => {
            calls.push(node);
            return { accepted: true, node, evidence: "large transcript ".repeat(1000) };
          }, decision);
          if (node === 1 && calls.length === 1 && !resuming) expire(f.db);
        }
        return { result: null, finalOutput: null, newItems: [], rawResponses: [] };
      },
    };
    try {
      await f.advance(deps);
      await expect(f.advance(deps)).rejects.toThrow("lost exclusive ownership");
      const state = f.repo.operations.get(operationRow(f.repo.db, f.job.id)!.id)!.state_json!;
      expect(Object.values(JSON.parse(state).decisions)).toEqual([{ accepted: true, node: 1 }]);
      expect(state.length).toBeLessThan(1000);
      expect(state).not.toContain("large transcript");
      resuming = true;
      expect(calls).toEqual([1]);
      await f.advance(deps);
      expect(calls).toEqual([1, 2]);
      expect(f.repo.chapters.analysis(f.manifestation.id)?.status).toBe("succeeded");
    } finally { f.db.close(); await rm(f.root, { recursive: true, force: true }); }
  });

  test.each(["cancelled", "failed"])("%s replacement retains the last successful transcript", async (outcome) => {
    const f = await fixture();
    try {
      const transcriptPath = path.join(f.root, "successful-transcript.json");
      const content = JSON.stringify({ version: 1, text: "previous success", words: [{ text: "previous", token: "previous", startMs: 100, endMs: 200 }] });
      await writeFile(transcriptPath, content);
      f.repo.chapters.saveTranscript({ manifestationId: f.manifestation.id, status: "succeeded", source: "whisper_transcript",
        algorithmVersion: "existing", fingerprint: "older-audio-fingerprint", transcriptPath, error: null });
      const before = f.repo.chapters.transcript(f.manifestation.id);
      await expect(f.advance({
        loadEpubEntries: async () => [],
        extractChunkClip: async () => path.join(f.root, "clip.mp3"),
        transcribeChunk: async () => {
          if (outcome === "cancelled") expire(f.db);
          throw new Error("replacement failed");
        },
      })).rejects.toThrow(outcome === "cancelled" ? "lost exclusive ownership" : "replacement failed");
      expect(f.repo.chapters.transcript(f.manifestation.id)).toEqual(before);
      expect(await Bun.file(transcriptPath).text()).toBe(content);
    } finally { f.db.close(); await rm(f.root, { recursive: true, force: true }); }
  });
});
