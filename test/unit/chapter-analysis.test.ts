import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import JSZip from "jszip";

import { initializeApplication } from "../../src/db";
import {
  buildChunkPlan,
  extractGlossaryTerms,
  getBookTranscriptStatus,
  loadEpubEntries,
  loadStoredManifestationTranscriptPayload,
  mergeChunkSegments,
  normalizeTranscriptionLanguage,
  parseWhisperResponse,
  processChapterAnalysisJob,
  queueChapterAnalysisForBook,
  requestBookTranscription,
  transcriptionLanguageForBook,
} from "../../src/library/chapter-analysis";
import { buildChapters } from "../../src/library/media";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "@podible/application/settings";

async function createMinimalEpub(filePath: string): Promise<void> {
  const zip = new JSZip();
  zip.file("mimetype", "application/epub+zip", { compression: "STORE" });
  zip.file(
    "META-INF/container.xml",
    `<?xml version="1.0"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles>
    <rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/>
  </rootfiles>
</container>`
  );
  zip.file(
    "OEBPS/content.opf",
    `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="2.0" unique-identifier="BookId">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>Test Book</dc:title>
    <dc:creator>Test Author</dc:creator>
    <dc:language>en</dc:language>
    <dc:identifier id="BookId">urn:uuid:test-book</dc:identifier>
  </metadata>
  <manifest>
    <item id="ncx" href="toc.ncx" media-type="application/x-dtbncx+xml"/>
    <item id="ch1" href="chapter1.xhtml" media-type="application/xhtml+xml"/>
    <item id="ch2" href="chapter2.xhtml" media-type="application/xhtml+xml"/>
  </manifest>
  <spine toc="ncx">
    <itemref idref="ch1"/>
    <itemref idref="ch2"/>
  </spine>
</package>`
  );
  zip.file(
    "OEBPS/toc.ncx",
    `<?xml version="1.0" encoding="UTF-8"?>
<ncx xmlns="http://www.daisy.org/z3986/2005/ncx/" version="2005-1">
  <head></head>
  <docTitle><text>Test Book</text></docTitle>
  <navMap>
    <navPoint id="navPoint-1" playOrder="1">
      <navLabel><text>Opening</text></navLabel>
      <content src="chapter1.xhtml"/>
    </navPoint>
    <navPoint id="navPoint-2" playOrder="2">
      <navLabel><text>Ending</text></navLabel>
      <content src="chapter2.xhtml"/>
    </navPoint>
  </navMap>
</ncx>`
  );
  zip.file(
    "OEBPS/chapter1.xhtml",
    `<?xml version="1.0" encoding="utf-8"?>
<html xmlns="http://www.w3.org/1999/xhtml"><body><h1>Opening</h1><p>Alpha beta gamma delta epsilon zeta eta theta iota kappa lambda MuadDib mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega MuadDib alpha beta gamma delta epsilon zeta eta theta.</p></body></html>`
  );
  zip.file(
    "OEBPS/chapter2.xhtml",
    `<?xml version="1.0" encoding="utf-8"?>
<html xmlns="http://www.w3.org/1999/xhtml"><body><h1>Ending</h1><p>Iota kappa lambda MuadDib mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega alpha beta gamma delta epsilon zeta eta theta MuadDib iota kappa lambda mu nu xi omicron pi rho.</p></body></html>`
  );

  const bytes = await zip.generateAsync({ type: "uint8array" });
  await writeFile(filePath, bytes);
}

function setupRepo(): { db: Database; repo: BooksRepo } {
  const db = new Database(":memory:");
  initializeApplication(db);
  return { db, repo: new BooksRepo(db) };
}

describe("chapter analysis", () => {
  test("loads EPUB chapters through parser adapter", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-epub-test-"));
    try {
      const epubPath = path.join(root, "book.epub");
      await createMinimalEpub(epubPath);
      const entries = await loadEpubEntries(epubPath);
      expect(entries.length).toBe(2);
      expect(entries[0]?.title).toBe("Opening");
      expect(entries[1]?.title).toBe("Ending");
      expect(entries[0]?.wordCount).toBeGreaterThan(6);
      expect(entries[0]?.words[0]).toMatchObject({ text: "Opening", kind: "heading" });
      expect(entries[0]?.words[1]).toMatchObject({ text: "Alpha", kind: "body" });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  test("queues one transcript job for preferred audio without requiring an epub", async () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 100,
        durationMs: 1000,
        manifestationId: manifestation.id,
        files: [
          {
            path: "/tmp/audio-1.mp3",
            size: 100,
            start: 0,
            end: 99,
            durationMs: 1000,
            title: "Part 1",
          },
        ],
      });

      const first = await queueChapterAnalysisForBook(repo, book.id);
      const second = await queueChapterAnalysisForBook(repo, book.id);
      expect(first?.type).toBe("chapter_analysis");
      expect(second?.id).toBe(first?.id);
      expect(repo.listJobsByType("chapter_analysis").length).toBe(1);
    } finally {
      db.close();
    }
  });

  test("queues one transcript job per preferred manifestation (not per container)", async () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "GraphicAudio dramatization" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 100,
        durationMs: 1000,
        manifestationId: manifestation.id,
        sequenceInManifestation: 0,
        files: [{ path: "/tmp/red-rising-1.mp3", size: 100, start: 0, end: 99, durationMs: 1000, title: "Part 1" }],
      });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 100,
        durationMs: 1000,
        manifestationId: manifestation.id,
        sequenceInManifestation: 1,
        files: [{ path: "/tmp/red-rising-2.mp3", size: 100, start: 0, end: 99, durationMs: 1000, title: "Part 2" }],
      });

      await queueChapterAnalysisForBook(repo, book.id);
      await queueChapterAnalysisForBook(repo, book.id);

      const jobs = repo.listJobsByType("chapter_analysis");
      // One job for the whole manifestation, deduped on second call.
      expect(jobs.length).toBe(1);
      expect(JSON.parse(jobs[0]!.payload_json ?? "{}").manifestationId).toBe(manifestation.id);
    } finally {
      db.close();
    }
  });

  test("extracts compact glossary hints from epub text", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-epub-glossary-"));
    try {
      const epubPath = path.join(root, "book.epub");
      await createMinimalEpub(epubPath);
      const entries = await loadEpubEntries(epubPath);
      const glossary = extractGlossaryTerms(entries, new Set(["opening", "ending", "alpha", "beta"]));
      expect(glossary).toContain("MuadDib");
      expect(glossary).not.toContain("Opening");
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  test("normalizes transcription language tags for OpenAI", () => {
    expect(normalizeTranscriptionLanguage("eng")).toBe("en");
    expect(normalizeTranscriptionLanguage("en-US")).toBe("en");
    expect(normalizeTranscriptionLanguage("zzzz")).toBe("en");
    expect(normalizeTranscriptionLanguage("")).toBe("en");
    expect(normalizeTranscriptionLanguage(null)).toBe("en");
  });

  test("prefers manifestation language over polluted book language for transcription", () => {
    expect(transcriptionLanguageForBook({ language: "spa" })).toBe("en");
    expect(transcriptionLanguageForBook({ language: "spa" }, { language: "en" })).toBe("en");
    expect(transcriptionLanguageForBook({ language: "eng" }, { language: "es" })).toBe("es");
  });

  test("plans overlapping transcription chunks", () => {
    const chunks = buildChunkPlan(31 * 60_000);
    expect(chunks.length).toBe(2);
    expect(chunks[0]).toMatchObject({ index: 0, startMs: 0, trimStartMs: 0, trimEndMs: 15_000 });
    expect(chunks[1]?.startMs).toBe(29 * 60_000 + 30_000);
    expect(chunks[1]?.trimStartMs).toBe(15_000);
    expect(chunks[1]?.trimEndMs).toBe(0);
  });

  test("snaps chunk boundaries to nearby chapter markers", () => {
    // 62-min audio with chapter markers at 29:30 and 58:45 (close to the next nominal end).
    const durationMs = 62 * 60_000;
    const boundaries = [29.5 * 60_000, 58.75 * 60_000];
    const chunks = buildChunkPlan(durationMs, boundaries);
    // First chunk snaps end from 30:00 to 29:30 (within ±60s window).
    expect(chunks[0]?.startMs).toBe(0);
    expect(chunks[0]?.durationMs).toBe(29.5 * 60_000);
    // Second chunk starts at 29:30 - 30s overlap = 29:00. Nominal end 59:00 snaps to 58:45.
    expect(chunks[1]?.startMs).toBe(29 * 60_000);
    expect(chunks[1]?.startMs + chunks[1]!.durationMs).toBe(58.75 * 60_000);
    // Third chunk runs to the end of the 62-min audio.
    expect(chunks[2]?.startMs).toBe(58.75 * 60_000 - 30_000);
    expect(chunks[2]?.trimEndMs).toBe(0);
    expect(chunks[2]!.startMs + chunks[2]!.durationMs).toBe(durationMs);
  });

  test("merges chunk segments by midpoint ownership", () => {
    // Two adjacent 30-min chunks with a 30s overlap (seam at 29:45 per trim).
    // Chunk 0 covers 0–30min, keep [0, 29:45]. Chunk 1 covers 29:30–60min, keep [29:45, 59:45].
    const chunk0Plan = { index: 0, startMs: 0, durationMs: 30 * 60_000, trimStartMs: 0, trimEndMs: 15_000 };
    const chunk1Plan = { index: 1, startMs: 29 * 60_000 + 30_000, durationMs: 30 * 60_000, trimStartMs: 15_000, trimEndMs: 0 };
    // A seam-straddling segment: 29:40 -> 29:50 (midpoint 29:45, on the seam).
    // In chunk 0's frame: absolute 29:40-29:50 => relative (29:40, 29:50).
    // In chunk 1's frame: absolute 29:40-29:50 => relative (10s, 20s).
    const chunk0Segments = [
      { startMs: 0, endMs: 60_000, text: "hello world" },
      { startMs: 29 * 60_000 + 40_000, endMs: 29 * 60_000 + 50_000, text: "seam utterance" },
    ];
    const chunk1Segments = [
      { startMs: 10_000, endMs: 20_000, text: "seam utterance" }, // same utterance, chunk-1 frame
      { startMs: 60_000, endMs: 120_000, text: "later" },
    ];
    const merged = mergeChunkSegments([
      { plan: chunk0Plan, segments: chunk0Segments },
      { plan: chunk1Plan, segments: chunk1Segments },
    ]);
    // Seam utterance should appear exactly once.
    const seamCount = merged.filter((s) => s.text === "seam utterance").length;
    expect(seamCount).toBe(1);
    // The other segments should also be present.
    expect(merged.find((s) => s.text === "hello world")).toBeDefined();
    expect(merged.find((s) => s.text === "later")).toBeDefined();
  });

  test("rescales Whisper timestamps to real audio time when audio was sped up", () => {
    // Whisper response represents a 2x sped-up clip. A word Whisper says ends
    // at 0.5s in its own frame is really at 1.0s in the original audio.
    const response = {
      words: [
        { word: "Hello", start: 0, end: 0.5 },
        { word: "world", start: 0.5, end: 1.0 },
      ],
      segments: [{ start: 0, end: 1.0, text: "Hello world" }],
    } as unknown as Parameters<typeof parseWhisperResponse>[0];
    const parsed = parseWhisperResponse(response, 2);
    expect(parsed.words).toEqual([
      { startMs: 0, endMs: 1000, token: "hello", raw: "Hello" },
      { startMs: 1000, endMs: 2000, token: "world", raw: "world" },
    ]);
    expect(parsed.segments).toEqual([{ startMs: 0, endMs: 2000, text: "Hello world" }]);
  });

  test("parseWhisperResponse with multiplier=1 leaves timestamps untouched", () => {
    const response = {
      words: [{ word: "Hi", start: 0.25, end: 0.5 }],
      segments: [{ start: 0, end: 0.5, text: "Hi" }],
    } as unknown as Parameters<typeof parseWhisperResponse>[0];
    const parsed = parseWhisperResponse(response, 1);
    expect(parsed.words).toEqual([{ startMs: 250, endMs: 500, token: "hi", raw: "Hi" }]);
    expect(parsed.segments).toEqual([{ startMs: 0, endMs: 500, text: "Hi" }]);
  });

  test("ignores chapter markers outside the snap window", () => {
    // Marker at 15:00 is far from the 30:00 nominal boundary — should not snap.
    const chunks = buildChunkPlan(35 * 60_000, [15 * 60_000]);
    expect(chunks[0]?.durationMs).toBe(30 * 60_000);
    expect(chunks[1]?.startMs).toBe(29 * 60_000 + 30_000);
  });

  test("stores raw timestamp transcript payload and leaves chapter timings to audio metadata", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-transcript-test-"));
    const { db, repo } = setupRepo();
    try {
      await mkdir(root, { recursive: true });
      const audioPath = path.join(root, "audio.mp3");
      await writeFile(audioPath, "fake audio bytes");
      const book = repo.catalog.updateBookMetadata(repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" }).id, {
        language: "eng",
      });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const asset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 16,
        durationMs: 90_000,
        manifestationId: manifestation.id,
        files: [
          {
            path: audioPath,
            size: 16,
            start: 0,
            end: 15,
            durationMs: 90_000,
            title: "Audio",
          },
        ],
      });
      const job = repo.createJob({
        type: "chapter_analysis",
        bookId: book.id,
        payload: { manifestationId: manifestation.id },
      });

      await processChapterAnalysisJob(
        {
          repo,
          getSettings: () =>
            defaultSettings({
              agents: {
                apiKey: "test-key",
                timeoutMs: 1000,
              },
            }),
          onLog: () => undefined,
        },
        job,
        {
          extractChunkClip: async () => audioPath,
          transcribeChunk: async () => ({
            words: [
              { startMs: 0, endMs: 500, raw: "The", token: "the" },
              { startMs: 500, endMs: 1200, raw: "spice", token: "spice" },
            ],
            segments: [{ startMs: 0, endMs: 1200, text: "The spice" }],
          }),
        }
      );

      const transcript = await loadStoredManifestationTranscriptPayload(repo, manifestation.id);
      expect(transcript?.text).toBe("The spice");
      expect(transcript?.words).toEqual([
        { startMs: 0, endMs: 500, text: "The", token: "the" },
        { startMs: 500, endMs: 1200, text: "spice", token: "spice" },
      ]);
      expect(transcript?.utterances).toEqual([
        { startMs: 0, endMs: 1200, text: "The spice" },
      ]);
      expect(transcript?.chunks?.length).toBe(1);
      expect(repo.chapters.analysis(manifestation.id)?.chapters_json).toBeNull();
      expect(await buildChapters(repo, asset, repo.assets.getAssetFiles(asset.id))).toBeNull();
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("reuses completed transcript chunks when a later chunk retry fails", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-transcript-retry-"));
    const { db, repo } = setupRepo();
    try {
      await mkdir(root, { recursive: true });
      const audioPath = path.join(root, "audio.mp3");
      await writeFile(audioPath, "fake audio bytes");
      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const asset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 16,
        durationMs: 31 * 60_000,
        manifestationId: manifestation.id,
        files: [{ path: audioPath, size: 16, start: 0, end: 15, durationMs: 31 * 60_000, title: "Audio" }],
      });
      const job = repo.createJob({
        type: "chapter_analysis",
        bookId: book.id,
        payload: { manifestationId: manifestation.id },
      });

      const transcribedChunks: number[] = [];
      let failSecondChunk = true;
      const logs: string[] = [];
      const deps = {
        extractChunkClip: async (args: { clipName: string }) => path.join(root, `${args.clipName}.mp3`),
        transcribeChunk: async (_settings: unknown, clipPath: string) => {
          const chunkIndex = Number(clipPath.match(/chunk-(\d+)(?:-|\.|$)/u)?.[1] ?? -1);
          transcribedChunks.push(chunkIndex);
          if (chunkIndex === 1 && failSecondChunk) {
            await new Promise((resolve) => setTimeout(resolve, 25));
            throw new Error("simulated chunk failure");
          }
          return {
            words: [{ startMs: 20_000, endMs: 20_500, raw: `chunk-${chunkIndex}`, token: `chunk${chunkIndex}` }],
            segments: [{ startMs: 20_000, endMs: 20_500, text: `chunk ${chunkIndex}` }],
          };
        },
      };

      await expect(
        processChapterAnalysisJob(
          {
            repo,
            getSettings: () => defaultSettings({ agents: { apiKey: "test-key", timeoutMs: 1000 } }),
            onLog: (message) => logs.push(message),
          },
          job,
          deps
        )
      ).rejects.toThrow("simulated chunk failure");
      expect(transcribedChunks).toEqual(expect.arrayContaining([0, 1]));

      failSecondChunk = false;
      transcribedChunks.length = 0;
      await processChapterAnalysisJob(
        {
          repo,
          getSettings: () => defaultSettings({ agents: { apiKey: "test-key", timeoutMs: 1000 } }),
          onLog: (message) => logs.push(message),
        },
        job,
        deps
      );

      expect(transcribedChunks).toEqual([1]);
      expect(logs.some((message) => message.includes("chunk=1/2 stage=cache_hit"))).toBe(true);
      const transcript = await loadStoredManifestationTranscriptPayload(repo, manifestation.id);
      expect(transcript?.chunks?.length).toBe(2);
      expect(transcript?.text).toContain("chunk-0");
      expect(transcript?.text).toContain("chunk-1");
      expect(repo.chapters.analysis(manifestation.id)?.status).toBe("succeeded");
      expect(asset.id).toBeGreaterThan(0);
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("failed rerun preserves the last successful chapter artifact", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-chapter-rerun-"));
    const { db, repo } = setupRepo();
    try {
      await mkdir(root, { recursive: true });
      const audioPath = path.join(root, "audio.mp3");
      await writeFile(audioPath, "fake audio bytes");
      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const asset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 16,
        durationMs: 90_000,
        manifestationId: manifestation.id,
        files: [{ path: audioPath, size: 16, start: 0, end: 15, durationMs: 90_000, title: "Audio" }],
      });
      const fingerprint = "test-fingerprint";
      const chaptersJson = JSON.stringify([{ title: "Chapter 1", startTime: 0 }]);
      repo.chapters.saveAnalysis({
        manifestationId: manifestation.id,
        status: "succeeded",
        source: "whisper_transcript",
        algorithmVersion: "test-version",
        fingerprint,
        chaptersJson,
        debugJson: JSON.stringify({ previous: true }),
        resolvedBoundaryCount: 1,
        totalBoundaryCount: 1,
        error: null,
      });
      repo.chapters.saveTranscript({
        manifestationId: manifestation.id,
        status: "failed",
        source: "whisper_transcript",
        algorithmVersion: "test-version",
        fingerprint,
        error: "old failure",
      });
      const job = repo.createJob({
        type: "chapter_analysis",
        bookId: book.id,
        payload: { manifestationId: manifestation.id },
      });

      await expect(
        processChapterAnalysisJob(
          {
            repo,
            getSettings: () => defaultSettings({ agents: { apiKey: "test-key", timeoutMs: 1000 } }),
            onLog: () => undefined,
          },
          job,
          {
            extractChunkClip: async () => audioPath,
            transcribeChunk: async () => {
              throw new Error("rerun failed");
            },
          }
        )
      ).rejects.toThrow("rerun failed");

      const analysis = repo.chapters.analysis(manifestation.id);
      expect(analysis?.status).toBe("succeeded");
      expect(analysis?.chapters_json).toBe(chaptersJson);
      expect(analysis?.resolved_boundary_count).toBe(1);
      expect(repo.chapters.transcript(manifestation.id)?.status).toBe("failed");
      expect(repo.chapters.transcript(manifestation.id)?.error).toBe("rerun failed");
      expect(asset.id).toBeGreaterThan(0);
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("requestBookTranscription is idempotent and reports current/pending states", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-transcript-status-"));
    const { db, repo } = setupRepo();
    try {
      await mkdir(root, { recursive: true });
      const audioPath = path.join(root, "audio.mp3");
      await writeFile(audioPath, "fake audio bytes");
      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 16,
        durationMs: 1000,
        manifestationId: manifestation.id,
        files: [{ path: audioPath, size: 16, start: 0, end: 15, durationMs: 1000, title: null }],
      });

      const beforeApi = await getBookTranscriptStatus(repo, book.id, { apiKeyConfigured: false });
      expect(beforeApi.status).toBe("missing_config");
      expect(beforeApi.jobId).toBeNull();

      const first = await requestBookTranscription(repo, book.id, { apiKeyConfigured: true });
      expect(first.status).toBe("pending");
      expect(first.jobId).not.toBeNull();
      expect(repo.listJobsByType("chapter_analysis").length).toBe(1);

      const second = await requestBookTranscription(repo, book.id, { apiKeyConfigured: true });
      expect(second.status).toBe("pending");
      expect(second.jobId).toBe(first.jobId);
      expect(repo.listJobsByType("chapter_analysis").length).toBe(1);
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("runs agentic curation after transcription and stores chapters_json when epub is present", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-curation-wiring-"));
    const { db, repo } = setupRepo();
    try {
      await mkdir(root, { recursive: true });
      const audioPath = path.join(root, "audio.mp3");
      const epubPath = path.join(root, "book.epub");
      await writeFile(audioPath, "fake audio bytes");
      await createMinimalEpub(epubPath);

      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const audioManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const ebookManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
      const asset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 16,
        durationMs: 90_000,
        manifestationId: audioManifestation.id,
        files: [{ path: audioPath, size: 16, start: 0, end: 15, durationMs: 90_000, title: "Audio" }],
      });
      const ebookAsset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "application/epub+zip",
        totalSize: 100,
        manifestationId: ebookManifestation.id,
        files: [{ path: epubPath, size: 100, start: 0, end: 99, durationMs: 0, title: "EPUB" }],
      });

      const job = repo.createJob({
        type: "chapter_analysis",
        bookId: book.id,
        payload: { manifestationId: audioManifestation.id, ebookAssetId: ebookAsset.id },
      });

      const curatedChapters = [
        { title: "Opening", startTime: 0 },
        { title: "Part One", startTime: 10 },
        { title: "Part Two", startTime: 50 },
      ];

      await processChapterAnalysisJob(
        {
          repo,
          getSettings: () =>
            defaultSettings({
              agents: { apiKey: "test-key", timeoutMs: 1000 },
            }),
          onLog: () => undefined,
        },
        job,
        {
          extractChunkClip: async () => audioPath,
          transcribeChunk: async () => ({
            words: [{ startMs: 0, endMs: 500, raw: "The", token: "the" }],
            segments: [{ startMs: 0, endMs: 500, text: "The" }],
          }),
          runAgenticCuration: async () => ({
            result: {
              accepted: true as const,
              strategy: "test",
              notes: null,
              chapters: curatedChapters,
              warnings: [],
              audit: [],
            },
            finalOutput: null,
            newItems: [],
            rawResponses: [],
            nodeBoundaryReports: [{ epubNodeId: "part-one", epubIndex: 1, title: "Part One", expectedStartTime: 10, outcome: "accepted" }],
          }),
        }
      );

      const analysis = repo.chapters.analysis(audioManifestation.id);
      expect(analysis?.status).toBe("succeeded");
      expect(analysis?.chapters_json).not.toBeNull();
      const stored = JSON.parse(analysis!.chapters_json!);
      expect(stored).toEqual(curatedChapters);
      expect(analysis?.resolved_boundary_count).toBe(1);
      expect(analysis?.total_boundary_count).toBe(1);
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("stores curation debug summary even when no chapters are accepted", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-curation-debug-"));
    const { db, repo } = setupRepo();
    try {
      await mkdir(root, { recursive: true });
      const audioPath = path.join(root, "audio.mp3");
      const epubPath = path.join(root, "book.epub");
      await writeFile(audioPath, "fake audio bytes");
      await createMinimalEpub(epubPath);

      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const audioManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const ebookManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 16,
        durationMs: 90_000,
        manifestationId: audioManifestation.id,
        files: [{ path: audioPath, size: 16, start: 0, end: 15, durationMs: 90_000, title: "Audio" }],
      });
      const ebookAsset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "application/epub+zip",
        totalSize: 100,
        manifestationId: ebookManifestation.id,
        files: [{ path: epubPath, size: 100, start: 0, end: 99, durationMs: 0, title: "EPUB" }],
      });

      const job = repo.createJob({
        type: "chapter_analysis",
        bookId: book.id,
        payload: { manifestationId: audioManifestation.id, ebookAssetId: ebookAsset.id },
      });

      await processChapterAnalysisJob(
        {
          repo,
          getSettings: () =>
            defaultSettings({
              agents: { apiKey: "test-key", timeoutMs: 1000 },
            }),
          onLog: () => undefined,
        },
        job,
        {
          extractChunkClip: async () => audioPath,
          transcribeChunk: async () => ({
            words: [{ startMs: 0, endMs: 500, raw: "The", token: "the" }],
            segments: [{ startMs: 0, endMs: 500, text: "The" }],
          }),
          runAgenticCuration: async () => ({
            result: null,
            finalOutput: null,
            newItems: [],
            rawResponses: [],
            nodeBoundaryReports: [
              {
                epubNodeId: "chapter-2",
                epubIndex: 1,
                title: "Chapter 2",
                expectedStartTime: 42,
                outcome: "failed",
                failureKind: "bad_transcript",
                errors: ["Target opener was not present in transcript window."],
              },
            ],
            curationSummary: {
              status: "failed",
              acceptedBoundaryCount: 0,
              unresolvedBoundaryCount: 1,
              skippedBoundaryCount: 0,
              droppedBoundaryCount: 0,
              totalBoundaryCount: 1,
              chapterCount: 0,
              coverage: 0,
              budget: {
                maxAgentNodeTasks: 24,
                maxAgentCalls: 48,
                maxWallMs: 600000,
                agentNodeTasksStarted: 1,
                agentCallsStarted: 1,
                elapsedMs: 100,
                exhausted: false,
                exhaustedReason: null,
              },
              unresolvedNodes: [
                {
                  epubNodeId: "chapter-2",
                  epubIndex: 1,
                  title: "Chapter 2",
                  expectedStartTime: 42,
                  failureKind: "bad_transcript",
                  errors: ["Target opener was not present in transcript window."],
                  warnings: [],
                },
              ],
            },
          }),
        }
      );

      const analysis = repo.chapters.analysis(audioManifestation.id);
      expect(analysis?.status).toBe("succeeded");
      expect(analysis?.chapters_json).toBeNull();
      const debug = JSON.parse(analysis!.debug_json!);
      expect(debug.curation.status).toBe("failed");
      expect(debug.curation.summary.unresolvedNodes[0].failureKind).toBe("bad_transcript");
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("skips curation when no ebookAssetId in job payload", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-curation-skip-"));
    const { db, repo } = setupRepo();
    try {
      await mkdir(root, { recursive: true });
      const audioPath = path.join(root, "audio.mp3");
      await writeFile(audioPath, "fake audio bytes");

      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const asset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 16,
        durationMs: 90_000,
        manifestationId: manifestation.id,
        files: [{ path: audioPath, size: 16, start: 0, end: 15, durationMs: 90_000, title: "Audio" }],
      });

      const job = repo.createJob({
        type: "chapter_analysis",
        bookId: book.id,
        payload: { manifestationId: manifestation.id }, // no ebookAssetId
      });

      let curationCalled = false;
      await processChapterAnalysisJob(
        {
          repo,
          getSettings: () => defaultSettings({ agents: { apiKey: "test-key", timeoutMs: 1000 } }),
          onLog: () => undefined,
        },
        job,
        {
          extractChunkClip: async () => audioPath,
          transcribeChunk: async () => ({
            words: [{ startMs: 0, endMs: 500, raw: "The", token: "the" }],
            segments: [{ startMs: 0, endMs: 500, text: "The" }],
          }),
          runAgenticCuration: async () => {
            curationCalled = true;
            throw new Error("should not be called");
          },
        }
      );

      expect(curationCalled).toBe(false);
      expect(repo.chapters.analysis(manifestation.id)?.chapters_json).toBeNull();
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("requestBookTranscription returns missing_audio when no audio asset", async () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const result = await requestBookTranscription(repo, book.id, { apiKeyConfigured: true });
      expect(result.status).toBe("missing_audio");
      expect(result.jobId).toBeNull();
      expect(repo.listJobsByType("chapter_analysis").length).toBe(0);
    } finally {
      db.close();
    }
  });
});
