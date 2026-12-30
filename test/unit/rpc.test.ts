import { claimOperation } from "../fixtures/operation-row";
import { reportImportIssue } from "../../src/application/library";
import { fixture as libraryFixture } from "../fixtures/pressure";
import { scenario } from "../architecture/lifecycle-library";
import { external } from "../architecture/lifecycle-client";
import { managedClient } from "../../src/media/managed-transmission";
import { rpcContext } from "../fixtures/rpc";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { AttemptStore } from "@podible/lifecycle/store";
import { readBookSelection } from "../../src/media/book-selection";
import { model } from "../fixtures/model";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { storedBookTorrent } from "../fixtures/book-transfer";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import { lstat, mkdir, mkdtempDisposable, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { randomBytes } from "node:crypto";

import { describe, expect, spyOn, test } from "bun:test";
import * as openLibrary from "../../src/library/openlibrary";
import { Database } from "bun:sqlite";
import bencode from "bencode";
import JSZip from "jszip";

import { initializeApplication } from "../../src/db";
import { hashSessionToken } from "../../src/auth";
import { CHAPTER_ANALYSIS_ALGORITHM_VERSION } from "../../src/library/chapter-analysis";
import { handleRpcMethod, handleRpcRequest } from "../../src/rpc";
import { testStores, type TestStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { testWorker } from "../fixtures/native-worker";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import type { TorrentClient } from "../../src/media/torrent-client";
import { startMockTorznab } from "../mocks/torznab";

type RpcCallerAuth = "none" | "user" | "admin";

function createRpcSession(repo: TestStores, role: Exclude<RpcCallerAuth, "none">) {
  const user = repo.identity.upsertUser({
    provider: "plex",
    providerUserId: role,
    username: role,
    displayName: role,
    isAdmin: role === "admin",
  });
  const token = `rpc-${role}-token-${randomBytes(8).toString("hex")}`;
  const session = repo.identity.createSession(user.id, hashSessionToken(token), new Date(Date.now() + 60_000).toISOString());
  return { token, userId: session.user_id };
}

function makeRpcContext(repo: TestStores, request: Request, auth: RpcCallerAuth = "admin", bookTorrentClient?: TorrentClient) {
  const token = auth === "none" ? undefined : createRpcSession(repo, auth).token;
  return rpcContext(repo, token, { request, startTime: Date.now() - 1000, bookTorrentClient });
}

function makeTorrentBytes(name: string): Uint8Array {
  return bencode.encode({ announce: "http://tracker/", info: {
    name, length: 10, "piece length": 16384, pieces: Buffer.from("12345678901234567890"),
  } });
}

async function callRpc(repo: TestStores, body: string | object, auth: RpcCallerAuth = "admin", bookTorrentClient?: TorrentClient) {
  const request = new Request("http://localhost/rpc", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: typeof body === "string" ? body : JSON.stringify(body),
  });
  const response = await handleRpcRequest(request, makeRpcContext(repo, request, auth, bookTorrentClient));
  expect(response.status).toBe(200);
  return (await response.json()) as any;
}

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
    <item id="ch1" href="chapter1.xhtml" media-type="application/xhtml+xml"/>
  </manifest>
  <spine>
    <itemref idref="ch1"/>
  </spine>
</package>`
  );
  zip.file(
    "OEBPS/chapter1.xhtml",
    `<?xml version="1.0" encoding="utf-8"?>
<html xmlns="http://www.w3.org/1999/xhtml"><body><p>One two three four five.</p></body></html>`
  );
  await writeFile(filePath, await zip.generateAsync({ type: "uint8array" }));
}

describe("json-rpc handler", () => {
  test("dispatches representative methods", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.ensureSettings();

    const settings = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "settings.get",
      params: {},
    });
    expect(settings.result.auth).toBeTruthy();

    const listed = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 2,
      method: "library.list",
      params: { limit: 10 },
    });
    expect(Array.isArray(listed.result.items)).toBe(true);

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const acquire = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 22,
      method: "library.acquire",
      params: {
        bookId: book.id,
        media: ["audio"],
        forceAgent: true,
        priorFailure: true,
        rejectedUrls: ["https://example.com/bad.torrent"],
      },
    });
    expect(acquire.result.acquisitionId).toMatch(/^discovery:/);
    expect(acquire.result.media).toEqual(["audio"]);
    expect(acquire.result.forceAgent).toBe(true);
    expect(acquire.result.priorFailure).toBe(true);
    expect(acquire.result.rejectedUrls).toEqual(["https://example.com/bad.torrent"]);
    expect(acquire.result.rejectedGuids).toEqual([]);
    expect(acquire.result.rejectedInfoHashes).toEqual([]);
    expect(repo.operations.get("acquisition:" + acquire.result.acquisitionId)).toMatchObject({
      kind:"acquisition",status:"ready",stage:"run",
    });
    expect(repo.jobs.bookReservations(book.id,["audio"])).toMatchObject([
      {acquisition:acquire.result.acquisitionId,items:["audio"]},
    ]);

    repo.jobs.schedule({ type: "full_library_refresh" });
    const chapter = repo.jobs.schedule({ type: "chapter_analysis", bookId: book.id, payload: { assetId: 1, ebookAssetId: 2 } });
    const jobs = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 3,
      method: "jobs.list",
      params: { limit: 5 },
    });
    expect(Array.isArray(jobs.result.jobs)).toBe(true);
    expect(jobs.result.jobs[0].id).toBe(chapter.id);
    expect(jobs.result.jobs.some((job: { type: string }) => job.type === "chapter_analysis")).toBe(true);

    const filteredJobs = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 4,
      method: "jobs.list",
      params: { limit: 5, type: "chapter_analysis" },
    });
    expect(filteredJobs.result.jobs).toHaveLength(1);
    expect(filteredJobs.result.jobs[0].id).toBe(chapter.id);
    expect(filteredJobs.result.jobs[0].type).toBe("chapter_analysis");

    db.close();
  });

  test("jobs.list serializes internal metadata hydration jobs", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const job = repo.jobs.schedule({ type: "metadata_hydration" });

    const response = await callRpc(
      repo,
      { jsonrpc: "2.0", id: 1, method: "jobs.list", params: { type: "metadata_hydration" } },
      "admin"
    );

    expect(response.error).toBeUndefined();
    expect(response.result.jobs.map((row: { id: number }) => row.id)).toEqual([job.id]);
    db.close();
  });

  test("library.inProgress returns LibraryBook-shaped rows and filters terminal books", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.ensureSettings();

    const wanted = repo.catalog.createBook({ title: "Wanted Book", author: "Author" });

    const partial = repo.catalog.createBook({ title: "Partial Book", author: "Author" });
    const partialAudio = repo.bookReleases.create({
      bookId: partial.id,
      provider: "test",
      title: "Partial audio",
      mediaType: "audio",
      infoHash: "1111111111111111111111111111111111111111",
      url: "https://example.com/partial-audio.torrent",
      status: "imported",
    });
    const partialManifestation = repo.assets.addManifestation({ bookId: partial.id, kind: "audio" });
    repo.assets.addAsset({
      bookId: partial.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 100,
      sourceReleaseId: partialAudio.id,
      manifestationId: partialManifestation.id,
      files: [
        {
          path: "/tmp/partial-audio.mp3",
          size: 100,
          start: 0,
          end: 99,
          durationMs: 1000,
          title: null,
        },
      ],
    });

    const imported = repo.catalog.createBook({ title: "Imported Book", author: "Author" });
    const importedAudio = repo.bookReleases.create({
      bookId: imported.id,
      provider: "test",
      title: "Imported audio",
      mediaType: "audio",
      infoHash: "2222222222222222222222222222222222222222",
      url: "https://example.com/imported-audio.torrent",
      status: "imported",
    });
    const importedAudioManifestation = repo.assets.addManifestation({ bookId: imported.id, kind: "audio" });
    repo.assets.addAsset({
      bookId: imported.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 100,
      sourceReleaseId: importedAudio.id,
      manifestationId: importedAudioManifestation.id,
      files: [
        {
          path: "/tmp/imported-audio.mp3",
          size: 100,
          start: 0,
          end: 99,
          durationMs: 1000,
          title: null,
        },
      ],
    });
    const importedEbook = repo.bookReleases.create({
      bookId: imported.id,
      provider: "test",
      title: "Imported ebook",
      mediaType: "ebook",
      infoHash: "3333333333333333333333333333333333333333",
      url: "https://example.com/imported-ebook.torrent",
      status: "imported",
    });
    const importedEbookManifestation = repo.assets.addManifestation({ bookId: imported.id, kind: "ebook" });
    repo.assets.addAsset({
      bookId: imported.id,
      kind: "single",
      mime: "application/epub+zip",
      totalSize: 100,
      sourceReleaseId: importedEbook.id,
      manifestationId: importedEbookManifestation.id,
      files: [
        {
          path: "/tmp/imported-ebook.epub",
          size: 100,
          start: 0,
          end: 99,
          durationMs: 0,
          title: null,
        },
      ],
    });

    const errored = repo.catalog.createBook({ title: "Errored Book", author: "Author" });
    repo.bookReleases.create({
      bookId: errored.id,
      provider: "test",
      title: "Errored audio",
      mediaType: "audio",
      infoHash: "4444444444444444444444444444444444444444",
      url: "https://example.com/errored-audio.torrent",
      status: "failed",
    });
    repo.bookReleases.create({
      bookId: errored.id,
      provider: "test",
      title: "Errored ebook",
      mediaType: "ebook",
      infoHash: "5555555555555555555555555555555555555555",
      url: "https://example.com/errored-ebook.torrent",
      status: "failed",
    });

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "library.inProgress",
      params: {},
    });

    expect(Array.isArray(result.result.items)).toBe(true);
    const rows = result.result.items as Array<any>;
    const ids = rows.map((row) => row.id).sort((a, b) => a - b);
    expect(ids).toEqual([wanted.id, partial.id]);

    const partialRow = rows.find((row) => row.id === partial.id);
    expect(partialRow.status).toBe("partial");
    expect(partialRow.audioStatus).toBe("imported");
    expect(partialRow.ebookStatus).toBe("wanted");
    expect(typeof partialRow.fullPseudoProgress).toBe("number");
    expect(typeof partialRow.updatedAt).toBe("string");
    expect(partialRow.title).toBe("Partial Book");
    expect(partialRow.author).toBe("Author");
    expect(typeof partialRow.identifiers).toBe("object");

    const filtered = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 2,
      method: "library.inProgress",
      params: { bookIds: [imported.id, partial.id] },
    });
    expect(filtered.result.items.map((row: any) => row.id)).toEqual([partial.id]);

    db.close();
  });

  test("library.inProgress includes error books only while a recovery acquisition is active", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.ensureSettings();

    const book = repo.catalog.createBook({ title: "Twilight", author: "Stephenie Meyer" });
    repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "Twilight audio failed",
      mediaType: "audio",
      infoHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      url: "https://example.com/twilight-audio.torrent",
      status: "failed",
    });
    repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "Twilight ebook failed",
      mediaType: "ebook",
      infoHash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      url: "https://example.com/twilight-ebook.torrent",
      status: "failed",
    });

    const errored = repo.catalog.getBook(book.id);
    expect(errored?.status).toBe("error");

    let result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "library.inProgress",
      params: { bookIds: [book.id] },
    });
    expect(result.result.items).toEqual([]);

    const {id} = repo.jobs.admit({kind:"book",bookId:book.id,formats:["audio"],reason:"recovery"}).primary!.acquisition;


    result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 2,
      method: "library.inProgress",
      params: { bookIds: [book.id] },
    });
    expect(result.result.items.length).toBe(1);
    expect(result.result.items[0].id).toBe(book.id);
    expect(result.result.items[0].status).toBe("error");

    const claim = claimOperation(repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: "acquisition:" + id })!;
    repo.operations.advance(claim, () => {
      new AttemptStore(db).finish(id, new Date().toISOString());
      return {to:"done"};
    });

    result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 3,
      method: "library.inProgress",
      params: { bookIds: [book.id] },
    });
    expect(result.result.items).toEqual([]);

    db.close();
  });

  test("admin.wipeDatabase is unavailable to every role and preserves database state and files", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const baselineSettings = repo.settings.ensureSettings();
    repo.settings.updateSettings({
      ...baselineSettings,
      feed: { ...baselineSettings.feed, title: "Books Test Feed" },
    });

    const root = await mkdtemp(path.join(os.tmpdir(), "books-wipe-"));
    const assetPath = path.join(root, "library", "Dune.epub");
    const coverPath = path.join(root, "library", "Dune.jpg");
    await mkdir(path.dirname(assetPath), { recursive: true });
    await writeFile(assetPath, Buffer.from("epub"));
    await writeFile(coverPath, Buffer.from([0xff, 0xd8, 0xff, 0xd9]));
    const audioPath = path.join(root, "library", "Dune.mp3");
    await writeFile(audioPath, Buffer.from("audio"));

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    repo.catalog.updateBookMetadata(book.id, { coverPath });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "manual",
      providerGuid: null,
      title: "Dune.epub",
      mediaType: "ebook",
      infoHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      url: "/tmp/Dune.epub",
      status: "imported",
    });
    const ebookManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "application/epub+zip",
      totalSize: 123,
      sourceReleaseId: release.id,
      manifestationId: ebookManifestation.id,
      files: [
        {
          path: assetPath,
          size: 123,
          start: 0,
          end: 122,
          durationMs: 0,
          title: "Dune",
        },
      ],
    });
    const audioManifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 456,
      durationMs: 1000,
      manifestationId: audioManifestation.id,
      files: [
        {
          path: audioPath,
          size: 456,
          start: 0,
          end: 455,
          durationMs: 1000,
          title: "Dune Audio",
        },
      ],
    });
    repo.chapters.saveAnalysis({
      manifestationId: audioManifestation.id,
      status: "succeeded",
      source: "epub_ai",
      algorithmVersion: "test",
      fingerprint: "fp",
      chaptersJson: JSON.stringify({
        version: "1.2.0",
        chapters: [{ id: "ch0", title: "Chapter 1", startMs: 0, endMs: 1000 }],
      }),
      resolvedBoundaryCount: 1,
      totalBoundaryCount: 1,
    });
    repo.chapters.saveTranscript({
      manifestationId: audioManifestation.id,
      status: "succeeded",
      source: "whisper",
      algorithmVersion: "test",
      fingerprint: "tfp",
    });
    repo.jobs.admit({kind:"book",bookId:book.id,formats:["audio"]});
    repo.settings.setJsonState("probe_cache_v1", [{ file: assetPath, mtimeMs: 123, data: null, error: "boom" }]);

    const callers = (["admin", "user", "none"] as const).map((role) => {
      const request = new Request("http://localhost/rpc", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 99, method: "admin.wipeDatabase", params: {} }),
      });
      return { request, context: makeRpcContext(repo, request, role) };
    });
    // Create caller sessions before snapshotting, so even auth rows must remain unchanged.
    const databaseBefore = db.serialize();
    const filesBefore = await Promise.all([assetPath, audioPath, coverPath].map(async (filePath) => ({
      filePath, bytes: await Bun.file(filePath).bytes(),
    })));
    try {
      for (const { request, context } of callers) {
        const response = await handleRpcRequest(request, context);
        expect(response.status).toBe(200);
        const payload = await response.json() as { error?: { code: number; message: string }; result?: unknown };
        expect(payload.error).toEqual({ code: -32601, message: "Method not found" });
        expect(payload.result).toBeUndefined();
        expect(db.serialize()).toEqual(databaseBefore);
        for (const { filePath, bytes } of filesBefore)
          expect(await Bun.file(filePath).bytes()).toEqual(bytes);
      }
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("jobs.retry records a retry consumed by the worker and rejects non-retryable jobs", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.ensureSettings();

    const failed = repo.jobs.schedule({ type: "metadata_hydration", maxAttempts: 1 });
    repo.catalog.createBook({ title: "Retry", author: "Fixture" });
    using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata")
      .mockRejectedValueOnce(new Error("temporary failure")).mockResolvedValue({});
    const runtime = await testWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {} });
    const until = async (status: string) => {
      const deadline = Date.now() + 4_000;
      while (repo.jobs.getJob(failed.id)?.status !== status) {
        if (Date.now() > deadline) throw new Error(`Timed out waiting for ${status}`);
        await runtime.reconcile();
        await Bun.sleep(10);
      }
    };
    try {
      await until("failed");
      const retried = await callRpc(repo, {
        jsonrpc: "2.0",
        id: 1,
        method: "jobs.retry",
        params: { jobId: failed.id },
      });
      expect(retried.result.job.id).toBe(failed.id);
      expect(repo.jobs.listActivityJobs().filter(job => job.status === "queued" || job.status === "running")).toMatchObject([{ id: failed.id }]);
      await until("succeeded");
      expect(lookup).toHaveBeenCalledTimes(2);

      const queued = repo.jobs.schedule({ type: "metadata_hydration" });
      const notRetryable = await callRpc(repo, {
        jsonrpc: "2.0",
        id: 2,
        method: "jobs.retry",
        params: { jobId: queued.id },
      });
      expect(notRetryable.error.code).toBe(-32000);
      expect(notRetryable.error.data.error).toBe("not_retryable");
    } finally {
      await runtime.stop();
      db.close();
    }
  });

  test("help lists rpc methods with readOnly flags", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.ensureSettings();

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "help",
      params: {},
    });

    expect(result.result.name).toBe("podible-rpc");
    expect(result.result.version).toBe("v1");
    expect(Array.isArray(result.result.methods)).toBe(true);
    expect(result.result.methods.some((m: any) => m.name === "help" && m.readOnly === true)).toBe(true);
    expect(result.result.methods.some((m: any) => m.name === "library.create" && m.readOnly === false)).toBe(true);
    expect(result.result.methods.some((m: any) => m.name === "system.health")).toBe(true);

    db.close();
  });

  test("library.reportImportIssue preserves an unverified legacy recording without scheduling another import", async () => {
    const db = new Database(":memory:");
    await using folder = await mkdtempDisposable(path.join(os.tmpdir(), "books-report-issue-"));
    try {
      initializeApplication(db);
      const repo = testStores(db);

      const root = folder.path;
      const badPath = path.join(root, "download");
      const libraryPath = path.join(root, "library");
      await mkdir(badPath, { recursive: true });
      await writeFile(path.join(badPath, "readme.txt"), Buffer.from("wrong payload"));
      await mkdir(libraryPath, { recursive: true });
      const importedPath = path.join(libraryPath, "wrong.mp3");
      await writeFile(importedPath, Buffer.from("wrong import link target"));
      repo.settings.updateSettings(
        defaultSettings({
          auth: { mode: "plex" },
          libraryRoot: libraryPath,
        })
      );

      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      const release = repo.bookReleases.create({
        bookId: book.id,
        provider: "mock",
        providerGuid: "guid-1",
        title: "Dune Wrong",
        mediaType: "audio",
        infoHash: "abc123",
        url: "https://example.com/wrong-audio.torrent",
        status: "imported",
      });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const asset = repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 12,
        sourceReleaseId: release.id,
        manifestationId: manifestation.id,
        files: [
          {
            path: importedPath,
            sourcePath: path.join(badPath, "Dune - Part 01.mp3"),
            size: 12,
            start: 0,
            end: 11,
            durationMs: 1000,
            title: "Part 1",
          },
        ],
      });

      const result = await callRpc(repo, {
        jsonrpc: "2.0",
        id: 1,
        method: "library.reportImportIssue",
        params: {
          bookId: book.id,
          mediaType: "audio",
        },
      }, "user");

      expect(result.error.code).toBe(-32000);
      expect(db.query("SELECT * FROM operations").all()).toEqual([]);

      const failedRelease = repo.bookReleases.get(release.id);
      expect(failedRelease?.status).toBe("imported");
      expect(repo.assets.getAsset(asset.id)).not.toBeNull();
      expect(await Bun.file(importedPath).text()).toBe("wrong import link target");
    } finally {
      db.close();
    }
  });

  test("library.reportImportIssue targets imported release when releaseId is omitted", () => {
    const result = reportImportIssue({
      bookExists: () => true,
      manifestation: () => null,
      releases: () => [
        { id: 22, mediaType: "audio", status: "snatched" },
        { id: 11, mediaType: "audio", status: "imported" },
      ],
      assets: () => [{ id: 7, mime: "audio/mpeg", source_release_id: 11, manifestation_id: 3 }],
      repair(release, assets) {
        expect(release).toBe(11);
        expect(assets).toEqual([7]);
        return { jobId: 42, rejectedSourcePathsCount: assets.length };
      },
    }, { bookId: 1, mediaType: "audio" });
    expect(result).toMatchObject({ releaseId: 11, jobId: 42, deletedAssetCount: 0 });
  });

  test("library.reportImportIssue scopes reports to a manifestation when provided", () => {
    const result = reportImportIssue({
      bookExists: () => true,
      manifestation: () => ({ bookId: 1, kind: "audio" }),
      releases: () => [{ id: 11, mediaType: "audio", status: "imported" }],
      assets: () => [
        { id: 7, mime: "audio/mp4", source_release_id: 11, manifestation_id: 3 },
        { id: 8, mime: "audio/mp4", source_release_id: 11, manifestation_id: 4 },
      ],
      repair(release, assets) {
        expect(release).toBe(11);
        expect(assets).toEqual([8]);
        return { jobId: 43, rejectedSourcePathsCount: assets.length };
      },
    }, { bookId: 1, mediaType: "audio", releaseId: 11, manifestationId: 4 });
    expect(result).toMatchObject({ jobId: 43, rejectedSourcePathsCount: 1, deletedAssetCount: 0 });
  });

  test("library.requestTranscription targets the requested audio manifestation", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        agents: {
          ...defaultSettings().agents,
          apiKey: "test-key",
        },
      })
    );

    const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
    const preferred = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "Standard", preferredScore: 100 });
    const alternate = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "GraphicAudio dramatization" });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mp4",
      totalSize: 100,
      durationMs: 1000,
      manifestationId: preferred.id,
      sequenceInManifestation: 0,
      files: [{ path: "/tmp/preferred.m4b", size: 100, start: 0, end: 99, durationMs: 1000 }],
    });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mp4",
      totalSize: 100,
      durationMs: 1000,
      manifestationId: alternate.id,
      sequenceInManifestation: 0,
      files: [{ path: "/tmp/alternate.m4b", size: 100, start: 0, end: 99, durationMs: 1000 }],
    });

    const result = await callRpc(
      repo,
      {
        jsonrpc: "2.0",
        id: 1,
        method: "library.requestTranscription",
        params: {
          bookId: book.id,
          manifestationId: alternate.id,
        },
      },
      "user"
    );

    expect(result.result.status).toBe("pending");
    const jobs = repo.jobs.listJobsByType("chapter_analysis");
    expect(jobs.length).toBe(1);
    expect(JSON.parse(jobs[0]!.payload_json ?? "{}").manifestationId).toBe(alternate.id);
    expect(JSON.parse(jobs[0]!.payload_json ?? "{}").manifestationId).not.toBe(preferred.id);

    const status = await callRpc(
      repo,
      {
        jsonrpc: "2.0",
        id: 2,
        method: "library.transcriptStatus",
        params: {
          bookId: book.id,
          manifestationId: alternate.id,
        },
      },
      "user"
    );
    expect(status.result.status).toBe("pending");
    expect(status.result.jobId).toBe(jobs[0]!.id);

    db.close();
  });

  test("library.requestTranscription force queues even when transcript status is current", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-force-transcription-"));
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    try {
      repo.settings.updateSettings(
        defaultSettings({
          auth: { mode: "plex" },
          agents: {
            ...defaultSettings().agents,
            apiKey: "test-key",
          },
        })
      );

      const audioPath = path.join(root, "current.m4b");
      await writeFile(audioPath, "current audio bytes");
      const book = repo.catalog.createBook({ title: "Current Book", author: "A. Writer" });
      const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mp4",
        totalSize: 19,
        durationMs: 1000,
        manifestationId: manifestation.id,
        files: [{ path: audioPath, size: 19, start: 0, end: 18, durationMs: 1000 }],
      });

      const initialStatus = await callRpc(
        repo,
        {
          jsonrpc: "2.0",
          id: 1,
          method: "library.transcriptStatus",
          params: {
            bookId: book.id,
            manifestationId: manifestation.id,
          },
        },
        "user"
      );
      const currentFingerprint = initialStatus.result.currentFingerprint;
      expect(typeof currentFingerprint).toBe("string");

      repo.chapters.saveAnalysis({
        manifestationId: manifestation.id,
        status: "succeeded",
        source: "whisper_transcript",
        algorithmVersion: CHAPTER_ANALYSIS_ALGORITHM_VERSION,
        fingerprint: currentFingerprint,
        chaptersJson: JSON.stringify([{ title: "Chapter 1", startTime: 0 }]),
        resolvedBoundaryCount: 1,
        totalBoundaryCount: 1,
      });

      const idempotent = await callRpc(
        repo,
        {
          jsonrpc: "2.0",
          id: 2,
          method: "library.requestTranscription",
          params: {
            bookId: book.id,
            manifestationId: manifestation.id,
          },
        },
        "user"
      );
      expect(idempotent.result.status).toBe("current");
      expect(repo.jobs.listJobsByType("chapter_analysis")).toHaveLength(0);

      const forced = await callRpc(
        repo,
        {
          jsonrpc: "2.0",
          id: 3,
          method: "library.requestTranscription",
          params: {
            bookId: book.id,
            manifestationId: manifestation.id,
            force: true,
          },
        },
        "user"
      );
      expect(forced.result.status).toBe("pending");
      const jobs = repo.jobs.listJobsByType("chapter_analysis");
      expect(jobs).toHaveLength(1);
      expect(JSON.parse(jobs[0]!.payload_json ?? "{}").manifestationId).toBe(manifestation.id);
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("returns parse error for malformed json", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const result = await callRpc(repo, "{");
    expect(result.error.code).toBe(-32700);
    db.close();
  });

  test("rejects batch requests", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const result = await callRpc(repo, [
      {
        jsonrpc: "2.0",
        id: 1,
        method: "settings.get",
        params: {},
      },
    ]);
    expect(result.error.code).toBe(-32600);
    db.close();
  });

  test("returns method not found", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "nope.method",
      params: {},
    });
    expect(result.error.code).toBe(-32601);
    db.close();
  });

  test("returns invalid params", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "search.run",
      params: { query: "Dune", media: "video" },
    });
    expect(result.error.code).toBe(-32602);
    db.close();
  });

  test("requires valid params for library.acquire", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const missingBook = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "library.acquire",
      params: { bookId: 999 },
    });
    expect(missingBook.error.code).toBe(-32000);

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const invalidMedia = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 2,
      method: "library.acquire",
      params: { bookId: book.id, media: "video" },
    });
    expect(invalidMedia.error.code).toBe(-32602);

    db.close();
  });

  test("library.searchReleases persists a user-scoped indexed release search without exposing download URLs", async () => {
    const torznab = startMockTorznab({
      results: [
        { title: "Dune by Frank Herbert [ENG / M4B]", torrentId: "dune-audio", size: 1234 },
        { title: "Dune by Frank Herbert [ENG / EPUB]", torrentId: "dune-ebook", size: 456 },
      ],
      torrents: {},
    });
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        torznab: [{ name: "mock", baseUrl: torznab.baseUrl }],
      })
    );

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const result = await callRpc(
      repo,
      {
        jsonrpc: "2.0",
        id: 1,
        method: "library.searchReleases",
        params: { bookId: book.id, mediaType: "audio" },
      },
      "user"
    );

    expect(result.result.query).toBe("Dune Frank Herbert");
    expect(result.result.results).toHaveLength(2);
    expect(result.result.results[0].index).toBe(0);
    expect(result.result.results[0].title).toContain("M4B");
    expect(result.result.results[1].index).toBe(1);
    expect(result.result.results[1].title).toContain("EPUB");
    for (const release of result.result.results) {
      expect(release.url).toBeUndefined();
      expect(release.raw).toBeUndefined();
    }

    const search = repo.catalog.getReleaseSearch(result.result.searchId);
    expect(search?.book_id).toBe(book.id);
    expect(search?.media_type).toBe("audio");
    expect(JSON.parse(search?.results_json ?? "[]")[0].url).toContain("/torrent/dune-audio.torrent");

    torznab.stop();
    db.close();
  });

  test("library.createManifestationFromSearch reserves the exact selected release without doing I/O during admission", async () => {
    const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "book-rpc-")));
    const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"));
    const torrentBytes = makeTorrentBytes("dune-audio");
    const torznab = startMockTorznab({
      results: [{ title: "Dune by Frank Herbert [ENG / M4B]", torrentId: "dune-audio", size: 1234 }],
      torrents: { "dune-audio": torrentBytes },
    });
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        torznab: [{ name: "mock", baseUrl: torznab.baseUrl }],
        libraryRoot: root,
        rtorrent: {
          transport: "http-xmlrpc",
          url: "http://never-legacy.invalid/RPC2",
          username: "",
          password: "",
        },
      })
    );

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const search = await callRpc(
      repo,
      {
        jsonrpc: "2.0",
        id: 1,
        method: "library.searchReleases",
        params: { bookId: book.id, mediaType: "audio" },
      },
      "user"
    );
    const created = await callRpc(
      repo,
      {
        jsonrpc: "2.0",
        id: 2,
        method: "library.createManifestationFromSearch",
        params: {
          bookId: book.id,
          mediaType: "audio",
          searchId: search.result.searchId,
          indexes: [0],
          manifestation: { label: null, editionNote: null },
        },
      },
      "user", client
    );

    expect(created.result).toEqual({ acquisitionId: expect.any(String), idempotent: false, parts: 1 });
    const owner = created.result.acquisitionId;
    expect(repo.operations.get("acquisition:"+owner)).toMatchObject({ kind: "acquisition", status: "ready" });
    expect(client.adds).toEqual([]);
    expect(client.resumes).toEqual([]);
    const {id} = db.query<{id:string},[string]>(
      "SELECT decision_json->>'$.fixedSelection' AS id FROM lifecycle_acquisitions WHERE id=?"
    ).get(owner)!;
    const plan = readBookSelection(repo,id,book.id,"audio");
    expect(plan.selectionNote).toContain("Manual selection from library release search");
    expect(plan.selection.parts.map(part=>part.title)).toEqual([search.result.results[0].title]);
    expect(repo.assets.listManifestationsByBook(book.id)).toEqual([]);
    expect(repo.bookReleases.forBook(book.id)).toEqual([]);

    torznab.stop();
    db.close();
    await rm(root, { recursive: true, force: true });
  });

  test("requires openLibraryKey for library.create", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "library.create",
      params: { title: "Dune" },
    });
    expect(result.error.code).toBe(-32602);
    db.close();
  });

  test("maps domain errors to -32000", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "library.get",
      params: { bookId: 999 },
    });
    expect(result.error.code).toBe(-32000);
    db.close();
  });

  test("library.series returns local books and Open Library search results", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async (input: unknown) => {
      const url = new URL(String(input));
      expect(url.origin).toBe("https://openlibrary.org");
      expect(url.pathname).toBe("/search.json");
      expect(url.searchParams.get("q")).toBe("series_key:OL326110L");
      expect(url.searchParams.get("fields")).toContain("series_key");
      return new Response(
        JSON.stringify({
          docs: [
            {
              key: "/works/OL82563W",
              title: "Harry Potter and the Philosopher's Stone",
              author_name: ["J. K. Rowling"],
              first_publish_year: 1997,
              language: ["eng"],
              series_key: ["OL326110L"],
              series_name: ["Harry Potter"],
              series_position: ["1"],
            },
            {
              key: "/works/OL82586W",
              title: "Harry Potter and the Chamber of Secrets",
              author_name: ["J. K. Rowling"],
              first_publish_year: 1998,
              language: ["eng"],
              series_key: ["OL326110L"],
              series_name: ["Harry Potter"],
              series_position: ["2"],
            },
          ],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } }
      );
    }) as typeof fetch;

    try {
      const db = new Database(":memory:");
      initializeApplication(db);
      const repo = testStores(db);
      const second = repo.catalog.createBook({ title: "Harry Potter and the Chamber of Secrets", author: "J. K. Rowling" });
      const first = repo.catalog.createBook({ title: "Harry Potter and the Philosopher's Stone", author: "J. K. Rowling" });
      repo.catalog.updateBookMetadata(second.id, { series: [{ key: "OL326110L", name: "Harry Potter", position: "2" }] });
      repo.catalog.updateBookMetadata(first.id, { series: [{ key: "OL326110L", name: "Harry Potter", position: "1" }] });

      const result = await callRpc(
        repo,
        {
          jsonrpc: "2.0",
          id: 1,
          method: "library.series",
          params: { seriesKey: "/series/OL326110L", limit: 10 },
        },
        "user"
      );

      expect(result.error).toBeUndefined();
      expect(result.result.series).toEqual({ key: "OL326110L", name: "Harry Potter", position: null });
      expect(result.result.libraryBooks.map((book: any) => book.title)).toEqual([
        "Harry Potter and the Philosopher's Stone",
        "Harry Potter and the Chamber of Secrets",
      ]);
      expect(result.result.openLibraryBooks.map((book: any) => book.openLibraryKey)).toEqual(["/works/OL82563W", "/works/OL82586W"]);
      expect(result.result.openLibraryBooks[0].series).toEqual([{ key: "OL326110L", name: "Harry Potter", position: "1" }]);
      db.close();
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("library.author returns local books and Open Library works by the author", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async (input: unknown) => {
      const url = new URL(String(input));
      expect(url.origin).toBe("https://openlibrary.org");
      expect(url.pathname).toBe("/search.json");
      expect(url.searchParams.get("q")).toBe('author:"Hugh Howey"');
      return Response.json({
        docs: [
          {
            key: "/works/OL16800608W",
            title: "Wool",
            author_name: ["Hugh Howey"],
            first_publish_year: 2011,
          },
          {
            key: "/works/OL17377506W",
            title: "Sand",
            author_name: ["Hugh Howey"],
            first_publish_year: 2014,
          },
          {
            key: "/works/OL99999999W",
            title: "Sand",
            author_name: ["Hugh Howey"],
            first_publish_year: 2014,
          },
          {
            key: "/works/OL88888888W",
            title: "חול",
            author_name: ["Hugh Howey"],
            first_publish_year: 2014,
            editions: { docs: [{ language: ["he"] }] },
          },
        ],
      });
    }) as typeof fetch;

    try {
      const db = new Database(":memory:");
      initializeApplication(db);
      const repo = testStores(db);
      const wool = repo.catalog.createBook({ title: "Wool", author: "Hugh Howey" });
      repo.catalog.updateBookMetadata(wool.id, {
        identifiers: { openlibrary: "/works/OL16800608W" },
      });
      repo.catalog.createBook({ title: "Unrelated", author: "Another Writer" });

      const result = await callRpc(
        repo,
        {
          jsonrpc: "2.0",
          id: 1,
          method: "library.author",
          params: { authorName: "Hugh Howey", limit: 20 },
        },
        "user"
      );

      expect(result.error).toBeUndefined();
      expect(result.result.author).toBe("Hugh Howey");
      expect(result.result.libraryBooks.map((book: any) => book.title)).toEqual(["Wool"]);
      expect(result.result.openLibraryBooks.map((book: any) => book.title)).toEqual(["Sand", "Wool"]);
      db.close();
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("library.rehydrate stores structured series metadata from the Open Library work", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async (input: unknown) => {
      const url = new URL(String(input));
      if (url.pathname === "/search.json") {
        return Response.json({
          docs: [
            {
              key: "/works/OL82563W",
              title: "Harry Potter and the Philosopher's Stone",
              author_name: ["J. K. Rowling"],
            },
          ],
        });
      }
      if (url.pathname === "/works/OL82563W.json") {
        return Response.json({
          description: "A young wizard begins school.",
          series: [{ series: { key: "/series/OL326110L" }, position: "1" }],
        });
      }
      if (url.pathname === "/series/OL326110L.json") {
        return Response.json({ name: "Harry Potter" });
      }
      throw new Error(`Unexpected Open Library request: ${url}`);
    }) as typeof fetch;

    try {
      const db = new Database(":memory:");
      initializeApplication(db);
      const repo = testStores(db);
      const book = repo.catalog.createBook({ title: "Harry Potter and the Philosopher's Stone", author: "J. K. Rowling" });
      repo.catalog.updateBookMetadata(book.id, { identifiers: { openlibrary: "/works/OL82563W" } });

      const result = await callRpc(
        repo,
        {
          jsonrpc: "2.0",
          id: 1,
          method: "library.rehydrate",
          params: { bookId: book.id },
        },
        "admin"
      );

      expect(result.error).toBeUndefined();
      expect(result.result.updatedBookIds).toEqual([book.id]);
      expect(repo.catalog.getBook(book.id)?.series).toEqual([{ key: "OL326110L", name: "Harry Potter", position: "1" }]);
      db.close();
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("only administrators can delete a shared book; withdrawal affects the caller only", async () => {
    using db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const caller = createRpcSession(repo, "user");
    const other = createRpcSession(repo, "admin");
    const book = repo.catalog.createBook({ title: "Shared", author: "Test", addedByUserId: other.userId });
    const params = { bookId: book.id };
    const rpc = (method: string) => callRpc(repo, { jsonrpc: "2.0", id: 1, method, params }, "user");
    repo.catalog.recordRequest(book.id, caller.userId);
    expect((await rpc("library.delete")).error).toBeDefined();
    expect(repo.catalog.claims(repo.catalog.getBook(book.id)!)).toHaveLength(2);
    expect((await rpc("library.withdraw")).result.withdrawn).toBe(true);
    expect(repo.catalog.claims(repo.catalog.getBook(book.id)!)).toMatchObject([{userId: other.userId}]);
  });

  test("library.delete removes library records and durably queues view cleanup without unlinking stored files", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-delete-"));
    const assetPath = path.join(root, "book.mp3");
    const coverPath = path.join(root, "cover.jpg");
    await writeFile(assetPath, Buffer.from("test-audio"));
    await writeFile(coverPath, Buffer.from([0xff, 0xd8, 0xff, 0xd9]));

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    repo.catalog.updateBookMetadata(book.id, { coverPath });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "Dune audio",
      mediaType: "audio",
      infoHash: "abc123",
      url: "https://example.com/dune-audio.torrent",
      status: "downloaded",
    });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 10,
      sourceReleaseId: release.id,
      manifestationId: manifestation.id,
      files: [
        {
          path: assetPath,
          size: 10,
          start: 0,
          end: 9,
          durationMs: 1000,
          title: null,
        },
      ],
    });

    const result = await callRpc(
      repo,
      {
        jsonrpc: "2.0",
        id: 1,
        method: "library.delete",
        params: { bookId: book.id },
      },
      "admin"
    );
    expect(result.result.deletedBookId).toBe(book.id);
    expect(result.result.deletedAssetFileCount).toBe(0);
    expect(repo.catalog.getBook(book.id)).toBeNull();
    expect(repo.bookReleases.forBook(book.id)).toEqual([]);
    expect(repo.assets.listAssetsByBook(book.id)).toEqual([]);

    expect(JSON.parse(repo.jobs.latestJobByType("reconcile")!.payload_json!)).toEqual({ bookViewOnly: true });
    expect(await Bun.file(assetPath).text()).toBe("test-audio");
    expect(await Bun.file(coverPath).exists()).toBe(true);

    db.close();
  });

  test("an acquisition with a half-downloaded audiobook reports live progress in the library and download detail", async () => {
    await using f = await libraryFixture();
    const app = await scenario(f, "rpc-book-progress");
    const { id:bookId } = f.repo.catalog.createBook({ title:"Low Tide",author:"Reed",addedByUserId:f.user.id });
    await app.present([{media:"audio",title:"Low Tide Reed M4B",path:"Low Tide Reed.m4b",file:"audio.m4b",incomplete:true}]);
    const { acquisitionId } = await app.rpc("library.acquire", {bookId,media:["audio"]});
    await app.run();
    expect(app.count("accepted")).toBe(1);
    using _providers = external(f.root,"finish");
    const client = managedClient("books",path.join(f.settings.libraryRoot,".podible","downloads"));
    const rpc = async (method:string,params:object) => {
      const response = await callRpc(f.repo,{jsonrpc:"2.0",id:1,method,params},"admin",client);
      expect(response.error).toBeUndefined();
      return response.result;
    };
    const size = Bun.file(path.join(f.root,"audio.m4b")).size;
    const bytesDone = Math.floor(size / 2);
    const download = await rpc("downloads.get",{jobId:f.repo.jobs.acquisitionReceipt(acquisitionId)});
    expect(download).toMatchObject({release_status:"downloading",downloadProgress:{bytesDone,sizeBytes:size}});
    expect(download.downloadProgress.fraction).toBeCloseTo(0.5,3);
    expect(download.downloadProgress.percent).toBeCloseTo(50,1);
    expect(download.fullPseudoProgress).toBeCloseTo(55,1);
    const {book} = await rpc("library.get",{bookId});
    const {items} = await rpc("library.inProgress",{bookIds:[bookId]});
    expect(book.audioStatus).toBe("downloading");
    expect(book.fullPseudoProgress).toBeCloseTo(27.5,1);
    expect(items).toMatchObject([{id:bookId,fullPseudoProgress:book.fullPseudoProgress}]);
  }, 30_000);

  test("library.get and library.inProgress exclude live download fractions without an owner", async () => {
    await using root=await mkdtempDisposable(path.join(os.tmpdir(),"rpc-progress-"));
    using db=new Database(":memory:");
    initializeApplication(db);
    const repo=testStores(db);
    const libraryRoot=await realpath(root.path);
    const client=new MockBookTorrentClient(path.join(libraryRoot,".podible","downloads"));
    repo.settings.updateSettings(defaultSettings({libraryRoot}));
    const book = repo.catalog.createBook({ title: "Twilight", author: "Stephenie Meyer" });
    {
      const binding = await storedBookTorrent(repo, repo.settings.ensureSettings().libraryRoot, book.id,
        bookTorrentMetainfo("audio.mp3", Buffer.alloc(1000)), client);
      Object.assign(client.records.get(binding.info_hash)!.snapshot,
        { state: "downloading", bytesDone: 500, downloadBytesPerSecond: 100 });
      const release = repo.bookReleases.create({
        bookId: book.id, provider: "test", title: "Audio fixture", mediaType: "audio",
        infoHash: binding.info_hash, url: "https://example.com/audio.torrent", status: "downloading",
      });
      repo.bookTorrents.attach(binding.info_hash, release.id);
    }
    const ebookRelease = repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "Twilight Ebook",
      mediaType: "ebook",
      infoHash: "def123def123def123def123def123def123def1",
      url: "https://example.com/twilight-ebook.torrent",
      status: "imported",
    });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "application/epub+zip",
      totalSize: 123,
      sourceReleaseId: ebookRelease.id,
      manifestationId: manifestation.id,
      files: [
        {
          path: "/tmp/twilight.epub",
          size: 123,
          start: 0,
          end: 122,
          durationMs: 0,
          title: null,
        },
      ],
    });

    const baseline = repo.catalog.getBook(book.id);
    expect(baseline?.status).toBe("partial");
    expect(baseline?.audioStatus).toBe("downloading");
    expect(baseline?.ebookStatus).toBe("imported");
    expect(baseline?.fullPseudoProgress).toBe(60);
    const expectedProgress = 60;

    const getResult = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "library.get",
      params: { bookId: book.id },
    },"admin",client);
    expect(getResult.result.book.status).toBe("partial");
    expect(getResult.result.book.audioStatus).toBe("downloading");
    expect(getResult.result.book.ebookStatus).toBe("imported");
    expect(getResult.result.book.fullPseudoProgress).toBe(expectedProgress);

    const inProgressResult = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 2,
      method: "library.inProgress",
      params: { bookIds: [book.id] },
    },"admin",client);
    expect(inProgressResult.result.items.length).toBe(1);
    expect(inProgressResult.result.items[0].id).toBe(book.id);
    expect(inProgressResult.result.items[0].fullPseudoProgress).toBe(expectedProgress);
  });

  test("import.manual admits the release and writer atomically and never substitutes changed files", async () => {
    using db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    await using root = await mkdtempDisposable(path.join(os.tmpdir(),"manual-pin-"));
    repo.settings.updateSettings(defaultSettings({libraryRoot:path.join(root.path,"library"),agents:{apiKey:"fixture"}}));
    const book = repo.catalog.createBook({title:"Pinned",author:"Reader"});
    const file = path.join(root.path,"book.pdf");
    await writeFile(file,"original");
    const queue = () => callRpc(repo,{jsonrpc:"2.0",id:1,method:"import.manual",
      params:{bookId:book.id,mediaType:"ebook",path:root.path,selectedPaths:["book.pdf"]}});
    db.exec(`CREATE TRIGGER stop_local BEFORE INSERT ON operations WHEN NEW.kind='local_files'
      BEGIN SELECT RAISE(ABORT,'admission interrupted'); END`);
    expect((await queue()).error).toBeDefined();
    expect(repo.bookReleases.forBook(book.id)).toEqual([]);
    expect(repo.jobs.listJobsByType("local_files")).toEqual([]);
    db.exec("DROP TRIGGER stop_local");
    const {jobId} = (await queue()).result;
    const review = model([]);
    await rm(file);
    await writeFile(file,"modified");
    await writeFile(path.join(root.path,"better.epub"),"other");
    const before = repo.jobs.getJob(jobId)!.payload_json;
    expect(JSON.parse(before!).localProof).toBeString();
    repo.jobs.cancel(jobId);
    expect((await callRpc(repo, {jsonrpc:"2.0",id:2,method:"jobs.retry",params:{jobId}})).result.job.status).toBe("queued");
    expect(repo.jobs.getJob(jobId)!.payload_json).toBe(before);
    await expect(operationDispatcher({db, getSettings:()=>repo.settings.ensureSettings(), onLog(){}, modelProvider:review.provider})())
      .rejects.toThrow("Selected local book files changed");
    expect(review.calls).toEqual([]);
    expect(repo.jobs.listJobsByType("acquire")).toEqual([]);
    expect(repo.assets.listAssetsByBook(book.id)).toEqual([]);
  });

  test("import.manual preserves explicit volume order and replays a committed worker after losing acknowledgement", async () => {
    await using root = await mkdtempDisposable(path.join(os.tmpdir(),"manual-replay-"));
    const database = path.join(root.path,"app.sqlite");
    const db = new Database(database);
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.updateSettings(defaultSettings({libraryRoot:path.join(root.path,"library")}));
    const book = repo.catalog.createBook({title:"Volumes",author:"Reader"});
    const folder=path.join(root.path,"library");
    await mkdir(folder);
    const files = ["z.m4b","a.m4b"].map(name=>path.join(folder,name));
    for (const file of files) await writeFile(file,"fixture");
    const {jobId,release} = (await callRpc(repo,{jsonrpc:"2.0",id:1,method:"import.manual",
      params:{bookId:book.id,mediaType:"audio",path:root.path,selectedPaths:files}})).result;
    const context = (repo:TestStores) => ({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),onLog(){}});
    const proof = repo.jobs.getJob(jobId)!.payload_json;
    db.query("UPDATE operations SET max_attempts=1 WHERE receipt=?").run(jobId);
    db.exec(`CREATE TRIGGER lose_ack BEFORE UPDATE OF status ON operations
      WHEN NEW.kind='local_files' AND NEW.status='done'
      BEGIN SELECT RAISE(ABORT,'lost acknowledgement'); END`);
    await expect(operationDispatcher(context(repo))()).rejects.toThrow("lost acknowledgement");
    expect(repo.jobs.getJobStatus(jobId)).toBe("failed");
    const asset = repo.assets.findAssetByImportKey("local:" + jobId)!;
    expect(asset.kind).toBe("multi");
    expect(repo.assets.getAssetFiles(asset.id).map(file=>file.source_path)).toEqual(files);
    db.close();
    for (const file of files) await rm(file);
    using reopened = new Database(database);
    const resumed = testStores(reopened);
    reopened.exec("DROP TRIGGER lose_ack");
    expect((await callRpc(resumed, {jsonrpc:"2.0",id:2,method:"jobs.retry",params:{jobId}})).result.job.status).toBe("queued");
    expect(resumed.jobs.getJob(jobId)!.payload_json).toBe(proof);
    expect(await operationDispatcher(context(resumed))()).toBe(true);
    expect(resumed.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(resumed.bookReleases.get(release.id)?.status).toBe("imported");
    expect(resumed.assets.listAssetsByBook(book.id).map(row=>row.id)).toEqual([asset.id]);
    expect(resumed.assets.editions(book.id).audio?.manifestation.id).toBe(asset.manifestation_id!);
  });

  test("a manual selection outside the library needs a real reflink and leaves the original untouched", async () => {
    await using dir=await mkdtempDisposable(path.join(os.tmpdir(),"external-file-"));
    using db=new Database(":memory:");
    initializeApplication(db);
    const repo=testStores(db);
    repo.settings.updateSettings(defaultSettings({libraryRoot:path.join(dir.path,"library")}));
    const book=repo.catalog.createBook({title:"External",author:"Fixture"});
    const file=path.join(dir.path,"outside.pdf");
    await writeFile(file,"%PDF-fixture");
    const before=await lstat(file);
    const {jobId}=(await callRpc(repo,{jsonrpc:"2.0",id:1,method:"import.manual",
      params:{bookId:book.id,mediaType:"ebook",path:file}})).result;
    try {
      await operationDispatcher({db,getSettings:()=>repo.settings.ensureSettings(),onLog(){}})();
      expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
      const asset=repo.assets.listAssetsByBook(book.id)[0]!;
      const saved=repo.assets.getAssetFiles(asset.id)[0]!.path;
      expect((await lstat(saved)).ino).not.toBe(before.ino);
      expect(await Bun.file(saved).text()).toBe("%PDF-fixture");
    } catch (error) {
      expect(String(error)).toContain("External import requires reflink support");
      expect(repo.assets.listAssetsByBook(book.id)).toEqual([]);
      expect(repo.jobs.getJobStatus(jobId)).not.toBe("succeeded");
    }
    expect(await lstat(file)).toMatchObject({ino:before.ino,mode:before.mode,nlink:1});
    expect(await Bun.file(file).text()).toBe("%PDF-fixture");
  });

  test("import.manual queues folder repair without rejecting a committed import", async () => {
    using db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const root = await mkdtemp(path.join(os.tmpdir(), "books-manual-repair-"));
    try {
      const libraryRoot = path.join(root, "library");
      await mkdir(libraryRoot);
      await writeFile(path.join(libraryRoot, "Author"), "do not replace");
      const source = path.join(libraryRoot, "fixture.pdf");
      await writeFile(source, "%PDF-1.4\nfixture");
      repo.settings.updateSettings(defaultSettings({ libraryRoot, auth: { mode: "plex" } }));
      const book = repo.catalog.createBook({ title: "Fixture", author: "Author" });
      const result = await callRpc(repo, {
        jsonrpc: "2.0", id: 1, method: "import.manual",
        params: { bookId: book.id, mediaType: "ebook", path: source },
      });
      const {release,jobId} = result.result;
      expect(release.status).toBe("downloaded");
      expect(repo.jobs.listJobsByType("local_files").map(job=>job.id)).toEqual([jobId]);
      await operationDispatcher({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),onLog(){}})();
      expect(repo.bookReleases.get(release.id)?.status).toBe("imported");
      expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
      expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
      expect(repo.jobs.listJobsByType("reconcile").map(row => JSON.parse(row.payload_json!)))
        .toEqual([{ bookViewOnly: true }]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  test("import.manual creates a release and imports local file", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-manual-import-"));
    const libraryRoot = path.join(root, "library");
    const sourceDir = path.join(libraryRoot, "incoming");
    await mkdir(sourceDir, { recursive: true });
    await mkdir(libraryRoot, { recursive: true });
    const sourceFile = path.join(sourceDir, "twilight.epub");
    await createMinimalEpub(sourceFile);

    repo.settings.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        libraryRoot,
      })
    );

    const book = repo.catalog.createBook({ title: "Twilight", author: "Stephenie Meyer" });
    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "import.manual",
      params: {
        bookId: book.id,
        mediaType: "ebook",
        path: sourceFile,
      },
    });

    expect(result.result.release.book_id).toBe(book.id);
    expect(result.result.release.status).toBe("downloaded");
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(0);
    const job = repo.jobs.getJob(result.result.jobId)!;
    expect(job).toMatchObject({type:"local_files",book_id:book.id,release_id:result.result.release.id,status:"queued"});
    await operationDispatcher({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),onLog(){}})();
    expect(repo.bookReleases.get(job.release_id!)?.status).toBe("imported");
    expect(repo.assets.findAssetByImportKey("local:" + job.id)?.id).toBeGreaterThan(0);

    const assets = repo.assets.listAssetsByBook(book.id);
    expect(assets.length).toBe(1);
    const files = repo.assets.getAssetFiles(assets[0].id);
    expect(files.length).toBe(1);
    expect(await Bun.file(files[0].path).exists()).toBe(true);

    db.close();
  });

  test("agent.search.plan returns deterministic planning payload", async () => {
    using empty = Bun.serve({hostname:"127.0.0.1",port:0,fetch:() => new Response("<rss><channel/></rss>")});
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        torznab: [{name:"Empty",baseUrl:empty.url.origin}],
      })
    );

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "agent.search.plan",
      params: {
        query: "Dune Frank Herbert",
        media: "audio",
      },
    });

    expect(result.result.resultCount).toBe(0);
    expect(result.result.decision.mode).toBe("deterministic");
    expect(result.result.decision.selections).toEqual([]);

    db.close();
  });

  test("import.inspect lists files and import.manual supports selectedPaths", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-manual-select-"));
    const libraryRoot = path.join(root, "library");
    const sourceDir = path.join(libraryRoot, "incoming");
    await mkdir(sourceDir, { recursive: true });
    await mkdir(libraryRoot, { recursive: true });

    const part1 = path.join(sourceDir, "01-intro.epub");
    const part2 = path.join(sourceDir, "02-main.pdf");
    const notes = path.join(sourceDir, "notes.txt");
    await writeFile(part1, Buffer.from("epub-part-1"));
    await writeFile(part2, Buffer.from("pdf-part-2"));
    await writeFile(notes, Buffer.from("ignore-me"));

    repo.settings.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        libraryRoot,
      })
    );

    const inspect = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "import.inspect",
      params: { path: sourceDir },
    });
    expect(inspect.result.path).toBe(sourceDir);
    expect(Array.isArray(inspect.result.files)).toBe(true);
    expect(inspect.result.files.length).toBe(3);
    const ebookFiles = inspect.result.files.filter((file: any) => file.supportedEbook);
    expect(ebookFiles.length).toBe(2);

    const book = repo.catalog.createBook({ title: "Box Set", author: "Example Author" });
    const imported = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 2,
      method: "import.manual",
      params: {
        bookId: book.id,
        mediaType: "ebook",
        path: sourceDir,
        selectedPaths: [part2],
      },
    });

    const job = repo.jobs.getJob(imported.result.jobId)!;
    expect(JSON.parse(job.payload_json!).selectedPaths).toEqual([part2]);
    await operationDispatcher({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),onLog(){}})();
    expect(repo.bookReleases.get(imported.result.release.id)?.status).toBe("imported");
    const assets = repo.assets.listAssetsByBook(book.id);
    expect(assets.length).toBe(1);
    expect(assets[0].kind).toBe("single");
    const files = repo.assets.getAssetFiles(assets[0].id);
    expect(files.length).toBe(1);
    expect(files[0].path).toContain(`${path.sep}.podible${path.sep}content${path.sep}`);
    expect(files[0].source_path).toBe(part2);

    db.close();
  });

  test("agent.import.plan returns deterministic selected paths", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-agent-import-plan-"));
    const sourceDir = path.join(root, "source");
    await mkdir(sourceDir, { recursive: true });
    const sourceFile = path.join(sourceDir, "book.epub");
    await writeFile(sourceFile, Buffer.from("epub-bytes"));

    const result = await callRpc(repo, {
      jsonrpc: "2.0",
      id: 1,
      method: "agent.import.plan",
      params: {
        path: sourceDir,
        mediaType: "ebook",
      },
    });

    expect(result.result.fileCount).toBe(1);
    expect(result.result.decision.mode).toBe("deterministic");
    expect(result.result.decision.selectedPaths).toEqual([sourceFile]);

    db.close();
  });

  test("derives storage paths from one root and rejects relocation of an existing library", async () => {
    const db = new Database(":memory:");
    try {
      initializeApplication(db);
      const repo = testStores(db);
      const token = createRpcSession(repo, "admin").token;
      const update = async (storageRoot: string) =>
        (await handleRpcMethod("settings.update", { settings: { ...repo.settings.ensureSettings(), storageRoot } }, rpcContext(repo, token))).json() as Promise<any>;
      expect((await update("relative")).error.code).toBe(-32602);
      expect((await update("/")).error.code).toBe(-32602);
      expect((await update("/mnt/library/")).result.libraryRoot).toBe("/mnt/library/books");
      const saved = repo.settings.ensureSettings();
      expect(saved.storageRoot).toBe("/mnt/library");
      expect(saved.movies.managedRoot).toBe("/mnt/library/movies");
      expect(saved.movies.plexViewPath).toBe("/mnt/library/movies/views/plex/movies");
      expect(saved.tv.plexViewPath).toBe("/mnt/library/tv/views/plex/tv");
      repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
      expect((await update("/mnt/other")).error.code).toBe(-32602);
      expect((await update("")).error.code).toBe(-32602);
      expect(repo.settings.ensureSettings()).toEqual(saved);
    } finally {
      db.close();
    }
  });

  test("blocks write methods in read-only rpc dispatch", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.ensureSettings();
    const request = new Request("http://localhost/rpc/settings/update");
    const response = await handleRpcMethod("settings.update", {}, makeRpcContext(repo, request), { readOnly: true });
    expect(response.status).toBe(200);
    const payload = (await response.json()) as any;
    expect(payload.error.code).toBe(-32601);
    db.close();
  });

  test("enforces public, user, and admin rpc auth levels", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    repo.settings.ensureSettings();

    const publicRequest = new Request("http://localhost/rpc/help");
    const publicResponse = await handleRpcMethod("help", {}, makeRpcContext(repo, publicRequest, "none"));
    const publicPayload = (await publicResponse.json()) as any;
    expect(publicPayload.result.name).toBe("podible-rpc");

    const userRequest = new Request("http://localhost/rpc/library/list");
    const unauthenticatedUserResponse = await handleRpcMethod("library.list", {}, makeRpcContext(repo, userRequest, "none"));
    const unauthenticatedUserPayload = (await unauthenticatedUserResponse.json()) as any;
    expect(unauthenticatedUserPayload.error.code).toBe(-32001);

    const adminRequest = new Request("http://localhost/rpc/settings/get");
    const nonAdminResponse = await handleRpcMethod("settings.get", {}, makeRpcContext(repo, adminRequest, "user"));
    const nonAdminPayload = (await nonAdminResponse.json()) as any;
    expect(nonAdminPayload.error.code).toBe(-32003);

    const adminResponse = await handleRpcMethod("settings.get", {}, makeRpcContext(repo, adminRequest, "admin"));
    const adminPayload = (await adminResponse.json()) as any;
    expect(adminPayload.result.auth.mode).toBe("plex");

    db.close();
  });

  test("auth.beginAppLogin validates redirect URIs and auth.exchange returns an app session", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    repo.settings.updateSettings(
      defaultSettings({
        ...settings,
        auth: {
          ...settings.auth,
          appRedirectURIs: ["kindling://auth/podible"],
        },
      })
    );

    const beginRequest = new Request("http://localhost/rpc", { method: "POST" });
    const invalidBegin = await handleRpcMethod(
      "auth.beginAppLogin",
      { redirectUri: "kindling://evil/callback" },
      makeRpcContext(repo, beginRequest, "none")
    );
    const invalidPayload = (await invalidBegin.json()) as any;
    expect(invalidPayload.error.code).toBe(-32602);

    const begin = await handleRpcMethod(
      "auth.beginAppLogin",
      { redirectUri: "kindling://auth/podible" },
      makeRpcContext(repo, beginRequest, "none")
    );
    const beginPayload = (await begin.json()) as any;
    expect(beginPayload.result.authorizeUrl).toContain("/auth/app/");
    expect(beginPayload.result.state).toBeTruthy();

    const user = repo.identity.upsertUser({
      provider: "plex",
      providerUserId: "plex-user-1",
      username: "reader",
      displayName: "Reader",
      isAdmin: false,
    });
    repo.identity.createAuthCode({
      codeHash: hashSessionToken("one-time-code"),
      userId: user.id,
      attemptId: beginPayload.result.attemptId,
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
    });

    const exchangeRequest = new Request("http://localhost/rpc", { method: "POST" });
    const exchange = await handleRpcMethod(
      "auth.exchange",
      { code: "one-time-code" },
      makeRpcContext(repo, exchangeRequest, "none")
    );
    const exchangePayload = (await exchange.json()) as any;
    expect(typeof exchangePayload.result.accessToken).toBe("string");
    expect(exchangePayload.result.expiresAt).toBeNull();
    expect(exchangePayload.result.user.username).toBe("reader");

    const appRequest = new Request("http://localhost/rpc", {
      headers: { Authorization: `Bearer ${exchangePayload.result.accessToken}` },
    });
    const me = await handleRpcMethod("auth.me", {}, rpcContext(repo, undefined, { request: appRequest }));
    const mePayload = (await me.json()) as any;
    expect(mePayload.result.session.kind).toBe("app");
    expect(mePayload.result.user.username).toBe("reader");

    db.close();
  });
});
