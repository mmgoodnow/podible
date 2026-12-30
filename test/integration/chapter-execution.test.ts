import { storedEditionScore } from "../fixtures/book-publication";
import { operationRow } from "../fixtures/operation-row";
import { forChapterQueue, forTranscriptReads } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { initializeApplication, openDatabase } from "../../src/db";
import { loadStoredManifestationTranscriptPayload, queueChapterAnalysisForManifestation } from "../../src/library/chapter-analysis";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { testWorker } from "../fixtures/native-worker";

async function until(check: () => Promise<boolean>) {
  const deadline = Date.now() + 5000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("Chapter execution acceptance timed out");
    await Bun.sleep(15);
  }
}

test("worker transcribes a requested alternate with the active EPUB at execution", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-chapter-alternate-"));
  using db = openDatabase(path.join(root, "books.sqlite"));
  const repo = testStores(db);
  const { id: bookId } = repo.catalog.createBook({ title: "Alternate", author: "Fixture" });
  async function add(file: string, kind: "audio" | "ebook", preferredScore: number) {
    const { id } = repo.assets.addManifestation({ bookId, kind, preferredScore });
    const source = path.join(root, file);
    await writeFile(source, "fixture");
    repo.assets.addAsset({ bookId, manifestationId: id, kind: "single",
      mime: kind === "audio" ? "audio/mpeg" : "application/epub+zip", totalSize: 7, durationMs: 60000,
      files: [{ path: source, size: 7, start: 0, end: 6, durationMs: 60000 }] });
    return id;
  }
  const primary = await add("main.mp3", "audio", 1);
  const alternate = await add("alternate.mp3", "audio", -1);
  const stale = await add("wrong.epub", "ebook", 0);
  const job = await queueChapterAnalysisForManifestation(forChapterQueue(repo), bookId, alternate);
  storedEditionScore(repo.assets, stale, -1);
  await add("current.epub", "ebook", 0);
  expect((await queueChapterAnalysisForManifestation(forChapterQueue(repo), bookId, alternate))?.id).toBe(job!.id);
  const reads: string[] = [];
  const runtime = await testWorker({ db: repo.db,
    getSettings: () => defaultSettings({ agents: { apiKey: "fake", timeoutMs: 1000 } }), onLog() {},
  }, { chapterDeps: {
    extractChunkClip: async () => path.join(root, "clip.mp3"),
    transcribeChunk: async () => ({ words: [{ raw: "hello", token: "hello", startMs: 1000, endMs: 2000 }], segments: [] }),
    loadEpubEntries: async file => { reads.push(path.basename(file)); return []; },
    runAgenticCuration: async () => ({ result: null, finalOutput: null, newItems: [], rawResponses: [] }),
  } });
  try {
    await runtime.reconcile();
    await until(async () => repo.jobs.getJob(job!.id)?.status === "succeeded");
    expect(repo.chapters.analysis(alternate)?.status).toBe("succeeded");
    expect(repo.chapters.analysis(primary)).toBeNull();
    expect(new Set(reads)).toEqual(new Set(["current.epub"]));
  } finally {
    await runtime.stop();
    await rm(root, { recursive: true, force: true });
  }
}, 15_000);

test("SQLite resumes parallel chapter chunks across file-backed runtime restart", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-chapter-execution-"));
  const domainPath = path.join(root, "books.sqlite");

  let db = new Database(domainPath);
  initializeApplication(db);
  let repo = testStores(db);
  const book = repo.catalog.createBook({ title: "Chapter execution integration", author: "Fixture" });
  const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
  const audioPath = path.join(root, "audio.mp3");
  await writeFile(audioPath, "fixture audio");
  const asset = repo.assets.addAsset({
    bookId: book.id, manifestationId: manifestation.id, kind: "multi", mime: "audio/mpeg",
    totalSize: 13, durationMs: 31 * 60_000,
    files: [{ path: audioPath, size: 13, start: 0, end: 12, durationMs: 31 * 60_000 }],
  });
  const job = repo.jobs.schedule({ type: "chapter_analysis", bookId: book.id, maxAttempts: 1,
    payload: { manifestationId: manifestation.id } });
  const calls: number[] = [];
  let fixed = false;
  let overlap = false;
  let inFlight = 0;
  const deps = {
    extractChunkClip: async ({ clipName }: { clipName: string }) => path.join(root, `${clipName}.mp3`),
    transcribeChunk: async (_settings: unknown, clipPath: string) => {
      const index = Number(clipPath.match(/chunk-(\d+)-attempt/u)?.[1]);
      calls.push(index);
      inFlight++;
      overlap ||= inFlight > 1;
      try {
        if (index === 1 && !fixed) {
          // Bounded wait: prove siblings can overlap, then fail only after the
          // successful sibling is durably saved. No gate can hang shutdown.
          await Bun.sleep(200);
          throw new Error("fixture second chunk unavailable");
        }
        await Bun.sleep(30);
        return { words: [{ raw: `chunk-${index}`, token: `chunk${index}`, startMs: 20_000, endMs: 20_500 }], segments: [] };
      } finally { inFlight--; }
    },
  };
  const start = () => testWorker({ db: repo.db,
    getSettings: () => defaultSettings({ agents: { apiKey: "fake-no-network", timeoutMs: 1000 } }), onLog() {},
  }, {

    chapterDeps: deps,
  });
  let runtime: Awaited<ReturnType<typeof start>> | undefined;
  try {
    runtime = await start();
    await runtime.reconcile();
    await until(async () => {
      await runtime!.reconcile();
      return repo.jobs.getJob(job.id)?.status === "failed";
    });
    expect(overlap).toBe(true);
    expect([...calls].sort()).toEqual([0, 1]);
    const runId = operationRow(repo.db, job.id)!.id;
    expect(repo.operations.get(runId)?.stage).toBe("transcribe");
    await runtime.stop();
    runtime = undefined;
    db.close();

    db = new Database(domainPath);
    repo = testStores(db);
    fixed = true;
    repo.jobs.retry(job.id);
    runtime = await start();
    await runtime.reconcile();
    await until(async () => repo.jobs.getJob(job.id)?.status === "succeeded");
    expect(operationRow(repo.db, job.id)!.id).toBe(runId);
    expect(calls.filter((index) => index === 0)).toHaveLength(1);
    expect(calls.filter((index) => index === 1)).toHaveLength(2);
    expect(repo.chapters.analysis(manifestation.id)?.status).toBe("succeeded");
    const transcript = await loadStoredManifestationTranscriptPayload(forTranscriptReads(repo), manifestation.id);
    expect(transcript?.text).toContain("chunk-0");
    expect(transcript?.text).toContain("chunk-1");
    expect(transcript?.words).toHaveLength(2);
  } finally {
    if (runtime) await runtime.stop();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}, 15_000);
