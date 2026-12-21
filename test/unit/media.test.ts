import { forBuildManifestationChapters, forTranscriptReads } from "../fixtures/inputs";
import { spawn } from "node:child_process";
import { mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import JSZip from "jszip";

import { initializeApplication } from "../../src/db";
import {
  applyTranscriptLabels,
  buildManifestationChapters,
  isGenericChapterLabel,
  pickTranscriptLabelForWindow,
  streamAudioAsset,
  streamAudioManifestation,
} from "../../src/library/media";
import { selectPreferredAudioManifestation, selectPreferredDownloadableEbookAsset } from "@podible/books/quality";
import { selectPreferredEpubAsset } from "../../src/library/chapter-analysis";
import { testStores, type TestStores } from "../fixtures/stores";
import type { AssetRow, ManifestationRow } from "../../src/app-types";

function setupRepo(): { db: Database; repo: TestStores } {
  const db = new Database(":memory:");
  initializeApplication(db);
  return { db, repo: testStores(db) };
}

async function runCommand(command: string, args: string[]): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const child = spawn(command, args, { stdio: ["ignore", "ignore", "pipe"] });
    const stderr: Buffer[] = [];
    child.stderr.on("data", (chunk) => stderr.push(Buffer.from(chunk)));
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) {
        resolve();
        return;
      }
      reject(new Error(`${command} exited with code ${code}: ${Buffer.concat(stderr).toString("utf8")}`));
    });
  });
}

async function commandSucceeds(command: string, args: string[]): Promise<boolean> {
  try {
    await runCommand(command, args);
    return true;
  } catch {
    return false;
  }
}

function asset(overrides: Partial<AssetRow>): AssetRow {
  return {
    id: 1,
    book_id: 1,
    kind: "single",
    mime: "audio/mpeg",
    total_size: 100,
    duration_ms: 1000,
    source_release_id: null,
    manifestation_id: null,
    sequence_in_manifestation: 0,
    import_note: null,
    created_at: "2026-01-01T00:00:00.000Z",
    updated_at: "2026-01-01T00:00:00.000Z",
    ...overrides,
  };
}

function manifestation(overrides: Partial<ManifestationRow>): ManifestationRow {
  return {
    id: 1,
    book_id: 1,
    kind: "audio",
    label: null,
    edition_note: null,
    selection_note: null,
    language: null,
    duration_ms: 1000,
    total_size: 100,
    preferred_score: 0,
    created_at: "2026-01-01T00:00:00.000Z",
    updated_at: "2026-01-01T00:00:00.000Z",
    ...overrides,
  };
}

async function createChapterMarkerEpub(filePath: string): Promise<void> {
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
    <item id="ch3" href="chapter3.xhtml" media-type="application/xhtml+xml"/>
  </manifest>
  <spine toc="ncx">
    <itemref idref="ch1"/>
    <itemref idref="ch2"/>
    <itemref idref="ch3"/>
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
      <navLabel><text>I: The Traveler</text></navLabel>
      <content src="chapter1.xhtml"/>
    </navPoint>
    <navPoint id="navPoint-2" playOrder="2">
      <navLabel><text>II: Red Royal</text></navLabel>
      <content src="chapter2.xhtml"/>
    </navPoint>
    <navPoint id="navPoint-3" playOrder="3">
      <navLabel><text>III: Grey Thief</text></navLabel>
      <content src="chapter3.xhtml"/>
    </navPoint>
  </navMap>
</ncx>`
  );
  zip.file("OEBPS/chapter1.xhtml", `<html xmlns="http://www.w3.org/1999/xhtml"><body><h1>I: The Traveler</h1><p>One.</p></body></html>`);
  zip.file("OEBPS/chapter2.xhtml", `<html xmlns="http://www.w3.org/1999/xhtml"><body><h1>II: Red Royal</h1><p>Two.</p></body></html>`);
  zip.file("OEBPS/chapter3.xhtml", `<html xmlns="http://www.w3.org/1999/xhtml"><body><h1>III: Grey Thief</h1><p>Three.</p></body></html>`);

  const bytes = await zip.generateAsync({ type: "uint8array" });
  await writeFile(filePath, bytes);
}

describe("manifestation selection", () => {
  test("prefers a single-container m4b audio manifestation over a multi mp3 one", () => {
    const chosen = selectPreferredAudioManifestation([
      {
        manifestation: manifestation({ id: 100, kind: "audio" }),
        containers: [asset({ id: 1, kind: "multi", mime: "audio/mpeg", duration_ms: 5000, manifestation_id: 100 })],
      },
      {
        manifestation: manifestation({ id: 101, kind: "audio" }),
        containers: [asset({ id: 2, kind: "single", mime: "audio/mp4", duration_ms: 4000, manifestation_id: 101 })],
      },
    ]);
    expect(chosen?.manifestation.id).toBe(101);
  });

  test("ignores ebook manifestations entirely", () => {
    const chosen = selectPreferredAudioManifestation([
      {
        manifestation: manifestation({ id: 100, kind: "ebook" }),
        containers: [asset({ id: 1, kind: "single", mime: "application/epub+zip" })],
      },
    ]);
    expect(chosen).toBeNull();
  });

  test("uses preferred_score as the dominant tiebreak", () => {
    const chosen = selectPreferredAudioManifestation([
      {
        manifestation: manifestation({ id: 100, kind: "audio", preferred_score: 0 }),
        containers: [asset({ id: 1, kind: "single", mime: "audio/mp4", duration_ms: 4000 })],
      },
      {
        // Worse-scoring container, but a much higher preferred_score.
        manifestation: manifestation({ id: 101, kind: "audio", preferred_score: 1000 }),
        containers: [asset({ id: 2, kind: "multi", mime: "audio/mpeg", duration_ms: 1000 })],
      },
    ]);
    expect(chosen?.manifestation.id).toBe(101);
  });

  test("a two-container manifestation is selectable and reports both containers", () => {
    const chosen = selectPreferredAudioManifestation([
      {
        manifestation: manifestation({ id: 100, kind: "audio" }),
        containers: [
          asset({ id: 1, kind: "single", mime: "audio/mpeg", duration_ms: 30 * 60_000, sequence_in_manifestation: 0 }),
          asset({ id: 2, kind: "single", mime: "audio/mpeg", duration_ms: 45 * 60_000, sequence_in_manifestation: 1 }),
        ],
      },
    ]);
    expect(chosen?.containers.length).toBe(2);
    expect(chosen?.containers.map((c) => c.id)).toEqual([1, 2]);
  });

  test("an empty-containers manifestation is excluded", () => {
    const chosen = selectPreferredAudioManifestation([
      { manifestation: manifestation({ id: 100, kind: "audio" }), containers: [] },
    ]);
    expect(chosen).toBeNull();
  });
});

describe("media asset selection", () => {
  test("selects downloadable ebook with PDF fallback but EPUB preference", () => {
    const pdf = asset({
      id: 4,
      kind: "single",
      mime: "application/pdf",
      created_at: "2026-01-03T00:00:00.000Z",
    });
    const epub = asset({
      id: 5,
      kind: "single",
      mime: "application/epub+zip",
      created_at: "2026-01-01T00:00:00.000Z",
    });

    expect(selectPreferredEpubAsset([pdf])).toBeNull();
    expect(selectPreferredDownloadableEbookAsset([pdf])?.id).toBe(4);
    expect(selectPreferredDownloadableEbookAsset([pdf, epub])?.id).toBe(5);
  });

});

describe("chapter label heuristics", () => {
  test("recognizes generic chapter labels", () => {
    expect(isGenericChapterLabel("Chapter 1")).toBe(true);
    expect(isGenericChapterLabel("Chapter One")).toBe(true);
    expect(isGenericChapterLabel("chapter 42")).toBe(true);
    expect(isGenericChapterLabel("Ch. 5")).toBe(true);
    expect(isGenericChapterLabel("001")).toBe(true);
    expect(isGenericChapterLabel("14")).toBe(true);
    expect(isGenericChapterLabel("Track 01")).toBe(true);
    expect(isGenericChapterLabel("Part 2")).toBe(true);
    expect(isGenericChapterLabel("Prologue")).toBe(false);
    expect(isGenericChapterLabel("Chapter 1: The Beginning")).toBe(false);
    expect(isGenericChapterLabel("")).toBe(false);
  });

  test("picks first utterance whose midpoint falls in the window", () => {
    const utterances = [
      { startMs: 0, endMs: 1500, text: "This is Audible." },
      { startMs: 4500, endMs: 7000, text: "Corina Press and Harper Audio present" },
      { startMs: 15_000, endMs: 20_000, text: "The Long Game includes mentions and descriptions of suicide and depression." },
      { startMs: 24_000, endMs: 28_000, text: "This book is for the Shane and Ilya fans." },
      { startMs: 32_000, endMs: 34_000, text: "Chapter 1 July" },
    ];
    expect(pickTranscriptLabelForWindow(utterances, 0, 15_700)).toBe("This is Audible");
    expect(pickTranscriptLabelForWindow(utterances, 15_700, 24_100)).toBe(
      "The Long Game includes mentions and descriptions of suicide…"
    );
    expect(pickTranscriptLabelForWindow(utterances, 24_100, 32_100)).toBe("This book is for the Shane and Ilya fans");
    expect(pickTranscriptLabelForWindow(utterances, 32_100, 840_800)).toBe("Chapter 1 July");
  });

  test("returns null when no utterance falls in the window", () => {
    const utterances = [{ startMs: 0, endMs: 1000, text: "Intro" }];
    expect(pickTranscriptLabelForWindow(utterances, 5000, 10_000)).toBeNull();
  });

  test("marks unlabeled generic chapters as 'Unknown (<original>)' when a transcript is present", () => {
    const timings = [
      { id: "ch0", title: "Chapter 1", startMs: 0, endMs: 10_000 },
      { id: "ch1", title: "Chapter 2", startMs: 10_000, endMs: 20_000 },
      { id: "ch2", title: "Prologue", startMs: 20_000, endMs: 30_000 }, // non-generic, should not be touched
    ];
    // Transcript only has content for chapter 2's window.
    const utterances = [{ startMs: 12_000, endMs: 14_000, text: "Hello world" }];
    const labeled = applyTranscriptLabels(timings, utterances);
    expect(labeled[0]?.title).toBe("Unknown (Chapter 1)");
    expect(labeled[1]?.title).toBe("Hello world");
    expect(labeled[2]?.title).toBe("Prologue");
  });

  test("leaves chapters untouched when no utterances are available at all", () => {
    const timings = [{ id: "ch0", title: "Chapter 1", startMs: 0, endMs: 10_000 }];
    const labeled = applyTranscriptLabels(timings, []);
    expect(labeled[0]?.title).toBe("Chapter 1");
  });
});

describe("manifestation media", () => {
  test("builds chapter boundaries across multiple containers", async () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "GraphicAudio dramatization" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "multi",
        mime: "audio/mpeg",
        totalSize: 10,
        durationMs: 1500,
        manifestationId: manifestation.id,
        sequenceInManifestation: 0,
        files: [{ path: "/tmp/part-one.mp3", size: 10, start: 0, end: 9, durationMs: 1500, title: "Part One" }],
      });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "multi",
        mime: "audio/mpeg",
        totalSize: 20,
        durationMs: 2500,
        manifestationId: manifestation.id,
        sequenceInManifestation: 1,
        files: [{ path: "/tmp/part-two.mp3", size: 20, start: 0, end: 19, durationMs: 2500, title: "Part Two" }],
      });

      const target = repo.assets.getManifestationWithContainers(manifestation.id);
      expect(target).toBeTruthy();
      const chapters = await buildManifestationChapters(forBuildManifestationChapters(repo), target!.manifestation, target!.containers);

      expect(chapters?.chapters).toEqual([
        { startTime: 0, title: "Part One" },
        { startTime: 1.5, title: "Part Two" },
      ]);
    } finally {
      db.close();
    }
  });

  test("uses chapter filenames when imported file titles are generic parts", async () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Project Hail Mary", author: "Andy Weir" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "multi",
        mime: "audio/mpeg",
        totalSize: 20,
        durationMs: 3000,
        manifestationId: manifestation.id,
        files: [
          { path: "/tmp/00 - Intro & Dedication.mp3", size: 10, start: 0, end: 9, durationMs: 1000, title: "Part 1" },
          { path: "/tmp/01 - Chapter 1.mp3", size: 10, start: 10, end: 19, durationMs: 2000, title: "Part 2" },
        ],
      });

      const target = repo.assets.getManifestationWithContainers(manifestation.id);
      expect(target).toBeTruthy();
      const chapters = await buildManifestationChapters(forBuildManifestationChapters(repo), target!.manifestation, target!.containers);

      expect(chapters?.chapters).toEqual([
        { startTime: 0, title: "Intro & Dedication" },
        { startTime: 1, title: "Chapter 1" },
      ]);
    } finally {
      db.close();
    }
  });

  test("uses stored chapters_json from chapter_analysis to build manifestation chapters", async () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "A Darker Shade of Magic", author: "V. E. Schwab" });
      const audioManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const audio = repo.assets.addAsset({
        bookId: book.id,
        kind: "multi",
        mime: "audio/mpeg",
        totalSize: 30,
        durationMs: 3_000_000,
        manifestationId: audioManifestation.id,
        files: [
          { path: "/tmp/audio-0.mp3", size: 10, start: 0, end: 9, durationMs: 1_000_000, title: "001" },
          { path: "/tmp/audio-1.mp3", size: 10, start: 10, end: 19, durationMs: 1_000_000, title: "002" },
          { path: "/tmp/audio-2.mp3", size: 10, start: 20, end: 29, durationMs: 1_000_000, title: "003" },
        ],
      });
      repo.chapters.saveAnalysis({
        manifestationId: audioManifestation.id,
        status: "succeeded",
        source: "test",
        algorithmVersion: "test",
        fingerprint: "test",
        chaptersJson: JSON.stringify([
          { startTime: 0, title: "Opening credits" },
          { startTime: 120, title: "I: The Traveler" },
          { startTime: 1000, title: "II: Red Royal", source: "epub_position_estimate" },
          { startTime: 2000, title: "III: Grey Thief", source: "curated" },
          { startTime: 2900, title: "Closing credits" },
        ]),
        debugJson: null,
        resolvedBoundaryCount: 4,
        totalBoundaryCount: 4,
        error: null,
      });

      const target = repo.assets.getManifestationWithContainers(audioManifestation.id);
      const chapters = await buildManifestationChapters(forBuildManifestationChapters(repo), target!.manifestation, target!.containers);

      expect(chapters?.chapters).toEqual([
        { startTime: 0, title: "Opening credits" },
        { startTime: 120, title: "I: The Traveler" },
        { startTime: 1000, title: "II: Red Royal", source: "epub_position_estimate" },
        { startTime: 2000, title: "III: Grey Thief", source: "curated" },
        { startTime: 2900, title: "Closing credits" },
      ]);
    } finally {
      db.close();
    }
  });

  test("streams a multi-container manifestation as one virtual audio file", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-manifestation-stream-"));
    const { db, repo } = setupRepo();
    try {
      const partOnePath = path.join(root, "part-one.mp3");
      const partTwoPath = path.join(root, "part-two.mp3");
      await writeFile(partOnePath, "PARTONE");
      await writeFile(partTwoPath, "PARTTWO");

      const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "GraphicAudio dramatization" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "multi",
        mime: "audio/mpeg",
        totalSize: 7,
        durationMs: 1000,
        manifestationId: manifestation.id,
        sequenceInManifestation: 0,
        files: [{ path: partOnePath, size: 7, start: 0, end: 6, durationMs: 1000, title: "Part One" }],
      });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "multi",
        mime: "audio/mpeg",
        totalSize: 7,
        durationMs: 1000,
        manifestationId: manifestation.id,
        sequenceInManifestation: 1,
        files: [{ path: partTwoPath, size: 7, start: 0, end: 6, durationMs: 1000, title: "Part Two" }],
      });

      const target = repo.assets.getManifestationWithContainers(manifestation.id);
      expect(target).toBeTruthy();
      const response = await streamAudioManifestation(new Request("http://localhost/stream"), forBuildManifestationChapters(repo), target!.manifestation, target!.containers);
      const text = new TextDecoder().decode(await response.arrayBuffer());

      expect(response.status).toBe(206);
      expect(text).toContain("PARTONE");
      expect(text).toContain("PARTTWO");
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test.each(["one asset", "separate assets"])("remuxes MP4 audio parts in %s into a valid ranged M4B stream", async layout => {
    if (!(await commandSucceeds("ffmpeg", ["-version"]))) return;

    const root = await mkdtemp(path.join(os.tmpdir(), "podible-manifestation-mp4-stream-"));
    const previousDerivedDir = process.env.PODIBLE_DERIVED_DIR;
    process.env.PODIBLE_DERIVED_DIR = path.join(root, "derived");
    const { db, repo } = setupRepo();
    try {
      const ext = layout === "one asset" ? "m4b" : "m4a";
      const partOnePath = path.join(root, `part-one.${ext}`);
      const partTwoPath = path.join(root, `part-two.${ext}`);
      await runCommand("ffmpeg", [
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:duration=0.1",
        "-c:a",
        "aac",
        partOnePath,
      ]);
      await runCommand("ffmpeg", [
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=660:duration=0.1",
        "-c:a",
        "aac",
        partTwoPath,
      ]);
      const partOneSize = (await stat(partOnePath)).size;
      const partTwoSize = (await stat(partTwoPath)).size;

      const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "Two-part M4B" });
      const first = { path: partOnePath, size: partOneSize, start: 0, end: partOneSize - 1, durationMs: 100, title: "Part One" };
      const second = { path: partTwoPath, size: partTwoSize, start: 0, end: partTwoSize - 1, durationMs: 100, title: "Part Two" };
      const common = { bookId: book.id, mime: "audio/mp4", manifestationId: manifestation.id };
      if (layout === "one asset") {
        const totalSize = partOneSize + partTwoSize;
        repo.assets.addAsset({ ...common, kind: "multi", totalSize, durationMs: 200,
          files: [first, { ...second, start: partOneSize, end: totalSize - 1 }] });
      } else {
        for (const [sequenceInManifestation, file] of [first, second].entries())
          repo.assets.addAsset({ ...common, kind: "single", totalSize: file.size, durationMs: 100, sequenceInManifestation, files: [file] });
      }

      const target = repo.assets.getManifestationWithContainers(manifestation.id);
      expect(target).toBeTruthy();
      const response = await streamAudioManifestation(new Request("http://localhost/stream/m/1.m4a"), forBuildManifestationChapters(repo), target!.manifestation, target!.containers);
      const bytes = new Uint8Array(await response.arrayBuffer());
      const typeBox = new TextDecoder().decode(bytes.slice(4, 8));

      expect(response.status).toBe(200);
      expect(response.headers.get("content-type")).toBe("audio/mp4");
      expect(typeBox).toBe("ftyp");

      // Decode the served bytes, not just the MP4 header. Each 50 ms window
      // should contain the corresponding input tone (440 Hz then 660 Hz).
      const decoded = Bun.spawnSync(["ffmpeg", "-v", "error", "-i", "pipe:0", "-ac", "1", "-ar", "8000", "-f", "s16le", "pipe:1"], { stdin: bytes });
      expect(decoded.exitCode).toBe(0);
      const pcm = new Int16Array(decoded.stdout.buffer, decoded.stdout.byteOffset, decoded.stdout.byteLength / 2);
      expect(pcm.length).toBeGreaterThanOrEqual(1600);
      const cycles = (samples: Int16Array) => samples.filter((sample, i) => sample > 0 && samples[i - 1]! <= 0).length;
      expect(cycles(pcm.slice(320, 720))).toBeWithin(20, 25);
      expect(cycles(pcm.slice(-720, -320))).toBeWithin(31, 36);

      if (layout === "one asset") {
        const { asset, files } = target!.containers[0]!;
        const direct = await streamAudioAsset(new Request("http://localhost/stream", {
          headers: { Range: `bytes=${bytes.length - 32}-` },
        }), forTranscriptReads(repo), asset, files);
        expect(direct.status).toBe(206);
        expect(new Uint8Array(await direct.arrayBuffer())).toEqual(bytes.slice(-32));
      }

      const rangeResponse = await streamAudioManifestation(
        new Request("http://localhost/stream/m/1.m4a", { headers: { Range: "bytes=0-15" } }),
        forBuildManifestationChapters(repo),
        target!.manifestation,
        target!.containers
      );
      const rangeBytes = new Uint8Array(await rangeResponse.arrayBuffer());
      expect(rangeResponse.status).toBe(206);
      expect(rangeResponse.headers.get("content-range")).toMatch(/^bytes 0-15\/\d+$/);
      expect(rangeBytes.byteLength).toBe(16);
      expect(new TextDecoder().decode(rangeBytes.slice(4, 8))).toBe("ftyp");
    } finally {
      if (previousDerivedDir === undefined) {
        delete process.env.PODIBLE_DERIVED_DIR;
      } else {
        process.env.PODIBLE_DERIVED_DIR = previousDerivedDir;
      }
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });
});
