import { mkdtemp, mkdir, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

import { describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import bencode from "bencode";
import type { Model, ModelProvider, ModelRequest, ModelResponse } from "@openai/agents-core";
import { Usage } from "@openai/agents-core";

import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { ensureBookTorrentAdded } from "../../src/media/book-torrents";
import { runWorker } from "../../src/worker";
import { downloadPollDecision } from "../../src/media/download-lifecycle";
import { processAcquireJob } from "../../src/worker/acquire";
import { processDownloadJob } from "../../src/worker/downloads";
import { processImportJob } from "../../src/worker/imports";
import { startMockRtorrent } from "../mocks/rtorrent";
import { startMockTorznab } from "../mocks/torznab";
import { MockBookTorrentClient } from "../mocks/book-torrents";

function makeTorrentBytes(name: string): Uint8Array {
  return bencode.encode({ announce: "http://tracker/", info: {
    name, length: 10, "piece length": 16384, pieces: Buffer.from("12345678901234567890"),
  } });
}

/** Build an internal ModelResponse with a plain text assistant message. */
function textModelResponse(text: string): ModelResponse {
  return {
    usage: new Usage(),
    output: [
      {
        type: "message",
        role: "assistant",
        status: "completed",
        content: [{ type: "output_text", text }]
      }
    ]
  };
}

/**
 * A fake ModelProvider that drives tests with a scripted sequence of ModelResponses.
 * Captures each ModelRequest for assertion.
 */
class FakeModelProvider implements ModelProvider {
  readonly requests: ModelRequest[] = [];
  private readonly responses: ModelResponse[];

  constructor(responses: ModelResponse[]) {
    this.responses = [...responses];
  }

  getModel(_modelName?: string): Model {
    return {
      getResponse: async (request: ModelRequest): Promise<ModelResponse> => {
        this.requests.push(request);
        const response = this.responses.shift();
        if (!response) throw new Error("FakeModelProvider: no more scripted responses");
        return response;
      },
      getStreamedResponse: async function* () {
        throw new Error("FakeModelProvider: streaming not supported");
      }
    };
  }
}

describe("worker acquire auto-acquire retries", () => {
  test("marks acquire job for retry when snatch fails", async () => {
    const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "book-worker-")));
    const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"));
    client.rejectedHashes.add(infoHashFromTorrentBytes(makeTorrentBytes("dune-audio")));
    const torznab = startMockTorznab({
      results: [{ title: "Dune Audio", torrentId: "audio", size: 1234 }],
      torrents: { audio: makeTorrentBytes("dune-audio") }
    });

    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);
    repo.updateSettings(
      defaultSettings({
        libraryRoot: root,
        retention: {minimumFreeBytes:1024 ** 2},
        auth: { mode: "plex" },
        torznab: [{ name: "mock", baseUrl: torznab.baseUrl }],
        // Legacy configuration is not used for new book snatches.
        rtorrent: {
          transport: "http-xmlrpc",
          url: "http://127.0.0.1:65534/RPC2",
          username: "",
          password: ""
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const acquireJob = repo.createJob({
      type: "acquire",
      bookId: book.id,
      payload: { bookId: book.id, media: ["audio"] }
    });

    let stopWorker = false;
    const logs: string[] = [];
    const worker = runWorker(
      {
        repo,
        bookTorrentClient: client,
        getSettings: () => repo.getSettings(),
        shouldStop: () => stopWorker,
        onLog: (line) => logs.push(line)
      },
      {  }
    );

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.getJob(acquireJob.id);
        if (current?.status === "failed") break;
        db.query("UPDATE operations SET due_ms=0 WHERE kind='acquire' AND status='ready' AND failures>0").run();
        if (Date.now() - started > 4_000) {
          throw new Error("Timed out waiting for acquire job retry");
        }
        await sleep(50);
      }
      const current = repo.getJob(acquireJob.id);
      expect(current).toBeTruthy();
      expect(current?.status).toBe("failed");
      expect(current?.attempt_count).toBe(5);
      expect((current?.error ?? "").length).toBeGreaterThan(0);
      expect(repo.bookReleases.forBook(book.id).length).toBe(0);
      expect(logs.some((line) => line.includes("snatch_error="))).toBe(true);
    } finally {
      stopWorker = true;
      await Promise.race([worker, sleep(1000)]);
      torznab.stop();
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("retries acquire when one media snatch fails after another media succeeds", async () => {
    const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "book-worker-")));
    const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"));
    const audioTorrent = makeTorrentBytes("eclipse-audio");
    const ebookTorrent = makeTorrentBytes("eclipse-ebook");
    client.rejectedHashes.add(infoHashFromTorrentBytes(audioTorrent));
    const torznab = startMockTorznab({
      results: [
        { title: "Eclipse by Stephenie Meyer [ENG / M4B]", torrentId: "audio", size: 1111 },
        { title: "Eclipse by Stephenie Meyer [ENG / EPUB]", torrentId: "ebook", size: 2222 }
      ],
      torrents: { audio: audioTorrent, ebook: ebookTorrent }
    });

    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);
    repo.updateSettings(
      defaultSettings({
        libraryRoot: root,
        retention: {minimumFreeBytes:1024 ** 2},
        auth: { mode: "plex" },
        torznab: [{ name: "mock", baseUrl: torznab.baseUrl }],
        rtorrent: {
          transport: "http-xmlrpc",
          url: "http://rtorrent.mock/RPC2",
          username: "",
          password: ""
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Eclipse", author: "Stephenie Meyer" });
    const acquireJob = repo.createJob({
      type: "acquire",
      bookId: book.id,
      payload: { bookId: book.id, media: ["audio", "ebook"] }
    });

    let stopWorker = false;
    const logs: string[] = [];
    const worker = runWorker(
      {
        repo,
        bookTorrentClient: client,
        getSettings: () => repo.getSettings(),
        shouldStop: () => stopWorker,
        onLog: (line) => logs.push(line)
      },
      {  }
    );

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.getJob(acquireJob.id);
        if (current?.status === "failed") break;
        db.query("UPDATE operations SET due_ms=0 WHERE kind='acquire' AND status='ready' AND failures>0").run();
        if (Date.now() - started > 4_000) {
          throw new Error("Timed out waiting for partial acquire retry");
        }
        await sleep(50);
      }

      const current = repo.getJob(acquireJob.id);
      expect(current?.status).toBe("failed");
      expect(current?.attempt_count).toBe(5);
      expect(current?.error).toBe("provider-unavailable");

      const releases = repo.bookReleases.forBook(book.id);
      expect(releases.length).toBe(1);
      expect(releases[0]?.media_type).toBe("ebook");
      expect(repo.listJobsByType("download").length).toBe(1);

      expect(logs.some((line) => line.includes("media=audio") && line.includes("snatch_error="))).toBe(true);
      expect(logs.some((line) => line.includes("media=ebook") && line.includes("download_job="))).toBe(true);
    } finally {
      stopWorker = true;
      await Promise.race([worker, sleep(1000)]);
      torznab.stop();
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("configured auto-acquire always uses the agent and can snatch ordered multipart selections", async () => {
    const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "book-worker-")));
    const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"));
    const partOneTorrent = makeTorrentBytes("red-rising-ga-part-1");
    const partTwoTorrent = makeTorrentBytes("red-rising-ga-part-2");
    const torznab = startMockTorznab({
      results: [
        { title: "Red Rising GraphicAudio Part 1 [MP3]", torrentId: "part-1", size: 1111 },
        { title: "Red Rising GraphicAudio Part 2 [MP3]", torrentId: "part-2", size: 2222 }
      ],
      torrents: { "part-1": partOneTorrent, "part-2": partTwoTorrent }
    });

    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);
    repo.updateSettings(
      defaultSettings({
        libraryRoot: root,
        auth: { mode: "plex" },
        torznab: [{ name: "mock", baseUrl: torznab.baseUrl }],
        agents: {
          apiKey: "test-key",
          editionPreference: "prefer GraphicAudio dramatizations"
        },
        rtorrent: {
          transport: "http-xmlrpc",
          url: "http://rtorrent.mock/RPC2",
          username: "",
          password: ""
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
    const acquireJob = repo.createJob({
      type: "acquire",
      bookId: book.id,
      payload: { bookId: book.id, media: ["audio"] }
    });

    const fakeProvider = new FakeModelProvider([
      textModelResponse(JSON.stringify({ primaryQuery: "Red Rising Pierce Brown", alternateQuery: null })),
      textModelResponse(
        JSON.stringify({
          selections: [
            {
              manifestation: { label: "GraphicAudio dramatization", editionNote: "full cast" },
              parts: [0, 1]
            }
          ],
          confidence: 0.88,
          reason: "The preferred GraphicAudio edition is split across two parts."
        })
      )
    ]);

    try {
      const logs: string[] = [];
      await processAcquireJob(
        {
          repo,
          bookTorrentClient: client,
          getSettings: () => repo.getSettings(),
          onLog: (line) => logs.push(line),
          modelProvider: fakeProvider
        },
        acquireJob
      );

      const manifestations = repo.assets.listManifestationsByBook(book.id);
      expect(manifestations).toHaveLength(1);
      expect(manifestations[0]?.label).toBe("GraphicAudio dramatization");
      expect(manifestations[0]?.edition_note).toBe("full cast");

      const releases = repo.bookReleases.forBook(book.id);
      expect(releases.map((release) => release.title).sort()).toEqual([
        "Red Rising GraphicAudio Part 1 [MP3]",
        "Red Rising GraphicAudio Part 2 [MP3]"
      ]);
      const downloadPayloads = repo
        .listJobsByType("download")
        .map((job) => repo.acquisitionParts!.requireDestination(job))
        .sort((a, b) => a.sequenceInManifestation! - b.sequenceInManifestation!);
      expect(downloadPayloads).toMatchObject([
        { manifestationId: manifestations[0]?.id, sequenceInManifestation: 0, preferAgentImport: true },
        { manifestationId: manifestations[0]?.id, sequenceInManifestation: 1, preferAgentImport: true }
      ]);
      expect(JSON.stringify(fakeProvider.requests[1]?.input)).toContain("prefer GraphicAudio");
      expect(logs.some((line) => line.includes("parts=2"))).toBe(true);
    } finally {
      torznab.stop();
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe("worker import recovery", () => {
  test("download completion preserves manifestation attachment metadata for import", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);

    const metainfo = makeTorrentBytes("part-2.m4b");
    const infoHash = infoHashFromTorrentBytes(metainfo);
    const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "podible-part-")));
    const client = new MockBookTorrentClient(path.join(root,".podible","downloads"));
    repo.updateSettings(defaultSettings({libraryRoot:root}));
    const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
    await ensureBookTorrentAdded(repo,repo.getSettings(),book.id,metainfo,{bookTorrentClient:client});
    const record = client.records.get(infoHash)!;
    await writeFile(record.files[0]!.path,Buffer.alloc(10));
    Object.assign(record.snapshot,{state:"seeding",complete:true,bytesDone:10});
    const manifestation = repo.assets.addManifestation({
      bookId: book.id,
      kind: "audio",
      label: "GraphicAudio dramatization"
    });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "mock",
      providerGuid: "guid-red-part-2",
      title: "Red Rising GraphicAudio Part 2",
      mediaType: "audio",
      infoHash,
      url: "https://example.com/red-rising-part-2.torrent",
      status: "downloading"
    });
    repo.bookTorrents.attach(infoHash,release.id);
    const downloadJob = repo.createJob({
      type: "download",
      bookId: book.id,
      releaseId: release.id,
      payload: {
        infoHash,
        preferAgentImport: true,
        manifestationId: manifestation.id,
        sequenceInManifestation: 1
      }
    });

    try {
      const result = await processDownloadJob(
        {
          repo,
          bookTorrentClient: client,
          getSettings: () => repo.getSettings(),
          onLog: () => {}
        },
        downloadJob
      );

      expect(result).toBe("done");
      expect(repo.listJobsByType("import")).toHaveLength(0);
      expect(repo.assets.findAssetByImportKey(`import:${downloadJob.id}`)).toMatchObject({
        manifestation_id: manifestation.id, sequence_in_manifestation: 1, source_release_id: release.id,
      });
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  test("skips wrong-file agent reimport when only one importable file exists", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-wrong-file-single-importable-"));
    const downloadDir = path.join(root, "download");
    const libraryRoot = path.join(root, "library");
    await mkdir(downloadDir, { recursive: true });
    await mkdir(libraryRoot, { recursive: true });
    const onlyFile = path.join(downloadDir, "Red Rising.m4b");
    await writeFile(onlyFile, Buffer.from("audio"));

    repo.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        libraryRoot,
        agents: {
          ...defaultSettings().agents,
          apiKey: "test-key"
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "mock",
      providerGuid: "guid-red",
      title: "Red Rising by Pierce Brown [ENG / M4B]",
      mediaType: "audio",
      infoHash: "4444444444444444444444444444444444444444",
      url: "https://example.com/red-rising.torrent",
      status: "imported"
    });
    const importJob = repo.createJob({
      type: "import",
      bookId: book.id,
      releaseId: release.id,
      payload: {
        basePath: downloadDir,
        reason: "user_reported_wrong_file",
        userReportedIssue: true,
        rejectedSourcePaths: [onlyFile]
      }
    });

    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async () => {
      throw new Error("OpenAI should not be called for a single importable file");
    }) as unknown as typeof fetch;

    try {
      const result = await processImportJob(
        {
          repo,
          getSettings: () => repo.getSettings(),
          onLog: () => {}
        },
        importJob
      );

      expect(result).toBe("done");
      expect(repo.getJobStatus(importJob.id)).toBe("cancelled");

      const failedRelease = repo.bookReleases.get(release.id);
      expect(failedRelease?.status).toBe("failed");
      expect(String(failedRelease?.error || "")).toContain("no_alternative_single_importable_file:1");

      const acquireJobs = repo.listJobsByType("acquire").filter((job) => job.book_id === book.id);
      expect(acquireJobs).toHaveLength(1);
      const payload = JSON.parse(acquireJobs[0]!.payload_json ?? "{}");
      expect(payload.forceAgent).toBe(true);
      expect(payload.priorFailure).toBe(true);
      expect(payload.rejectedUrls).toEqual([release.url]);
      expect(payload.rejectedGuids).toEqual(["guid-red"]);
      expect(payload.rejectedInfoHashes).toEqual([release.info_hash]);
    } finally {
      globalThis.fetch = originalFetch;
      db.close();
    }
  });

  test("queues forced agent acquire when deterministic import cannot map files", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-import-recovery-"));
    const downloadDir = path.join(root, "download");
    const libraryRoot = path.join(root, "library");
    await mkdir(downloadDir, { recursive: true });
    await mkdir(libraryRoot, { recursive: true });
    await writeFile(path.join(downloadDir, "unrelated.txt"), Buffer.from("not-a-book"));

    const infoHash = infoHashFromTorrentBytes(makeTorrentBytes("import-recovery"));
    const rtorrentUrl = "http://rtorrent.mock/RPC2";

    repo.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        libraryRoot,
        rtorrent: {
          transport: "http-xmlrpc",
          url: rtorrentUrl,
          username: "",
          password: ""
        },
        agents: {
          ...defaultSettings().agents,
          apiKey: ""
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "mock",
      providerGuid: "guid-1",
      title: "Dune Wrong Payload",
      mediaType: "audio",
      infoHash,
      url: "https://example.com/wrong.torrent",
      status: "downloaded"
    });
    const importJob = repo.createJob({
      type: "import",
      bookId: book.id,
      releaseId: release.id,
      payload: { reason: "test-import-recovery" }
    });

    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async (input: unknown, init?: RequestInit) => {
      const url = String(input);
      if (url !== rtorrentUrl) {
        throw new Error(`Unexpected fetch url: ${url}`);
      }
      const body = String(init?.body ?? "");
      const method = /<methodName>([^<]+)<\/methodName>/.exec(body)?.[1] ?? "";
      const xmlValue = (() => {
        if (method === "d.name") return "<string>Dune Wrong Payload</string>";
        if (method === "d.hash") return `<string>${infoHash.toUpperCase()}</string>`;
        if (method === "d.complete") return "<i8>1</i8>";
        if (method === "d.is_active") return "<i8>0</i8>";
        if (method === "d.base_path") return `<string>${downloadDir}</string>`;
        if (method === "d.directory") return `<string>${downloadDir}</string>`;
        if (method === "d.is_multi_file") return "<i8>0</i8>";
        if (method === "f.multicall") {
          return "<array><data><value><array><data><value><string>unrelated.txt</string></value></data></array></value></data></array>";
        }
        if (method === "d.bytes_done") return "<i8>100</i8>";
        if (method === "d.size_bytes") return "<i8>100</i8>";
        if (method === "d.left_bytes") return "<i8>0</i8>";
        if (method === "d.down.rate") return "<i8>0</i8>";
        if (method === "d.message") return "<string></string>";
        throw new Error(`Unexpected rTorrent method in test: ${method}`);
      })();
      return new Response(
        `<?xml version="1.0"?><methodResponse><params><param><value>${xmlValue}</value></param></params></methodResponse>`,
        {
          status: 200,
          headers: { "Content-Type": "text/xml" }
        }
      );
    }) as unknown as typeof fetch;

    let stopWorker = false;
    const logs: string[] = [];
    const worker = runWorker(
      {
        repo,
        getSettings: () => repo.getSettings(),
        shouldStop: () => stopWorker,
        onLog: (line) => logs.push(line)
      },
      {  }
    );

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.getJob(importJob.id);
        if (current?.status === "cancelled" || current?.status === "succeeded") break;
        if (Date.now() - started > 4000) {
          throw new Error(`Timed out waiting for import recovery flow: ${JSON.stringify(current)} ${logs.join("\n")}`);
        }
        await sleep(50);
      }

      const finalImportJob = repo.getJob(importJob.id);
      expect(finalImportJob?.status).toBe("cancelled");
      expect(repo.listJobsByType("acquire").some(j => j.book_id === importJob.book_id)).toBe(true);

      const failedRelease = repo.bookReleases.get(release.id);
      expect(failedRelease?.status).toBe("failed");
      expect(String(failedRelease?.error || "")).toContain("deterministic+agent");

      const acquireJobs = repo
        .listJobsByType("acquire")
        .filter((job) => job.book_id === book.id && job.id !== importJob.id);
      expect(acquireJobs.length).toBeGreaterThan(0);
      const recoveryAcquire = acquireJobs[acquireJobs.length - 1];
      const payload = JSON.parse(recoveryAcquire.payload_json ?? "{}");
      expect(payload.bookId).toBe(book.id);
      expect(payload.media).toEqual(["audio"]);
      expect(payload.forceAgent).toBe(true);
      expect(payload.priorFailure).toBe(true);
      expect(payload.rejectedUrls).toEqual([release.url]);
      expect(payload.rejectedGuids).toEqual(["guid-1"]);
      expect(payload.rejectedInfoHashes).toEqual([release.info_hash]);
      expect(payload.requireResult).toBe(true);
      expect(payload.notifyOnFailure).toBe(true);
      expect(logs.some((line) => line.includes("queued_acquire_forced_agent=1"))).toBe(true);
    } finally {
      stopWorker = true;
      await Promise.race([worker, sleep(1000)]);
      globalThis.fetch = originalFetch;
      db.close();
    }
  });
});

describe("worker stalled torrent recovery", () => {
  test("queues forced agent reacquire when rTorrent has stalled past the shared deadline", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);
    const infoHash = infoHashFromTorrentBytes(makeTorrentBytes("stalled-download"));
    const rtorrentUrl = "http://rtorrent.mock/RPC2";

    repo.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        rtorrent: {
          transport: "http-xmlrpc",
          url: rtorrentUrl,
          username: "",
          password: ""
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "mock",
      providerGuid: "guid-stalled",
      title: "Dune Audio",
      mediaType: "audio",
      infoHash,
      url: "https://example.com/dune-audio.torrent",
      status: "downloading"
    });
    const downloadJob = repo.createJob({
      type: "download",
      bookId: book.id,
      releaseId: release.id,
      payload: { infoHash, telemetry: { stagnantSince: new Date(Date.now() - 660_000).toISOString(), lastBytesDone: 10 } }
    });

    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async (input: unknown, init?: RequestInit) => {
      const url = String(input);
      if (url !== rtorrentUrl) {
        throw new Error(`Unexpected fetch url: ${url}`);
      }
      const body = String(init?.body ?? "");
      const method = /<methodName>([^<]+)<\/methodName>/.exec(body)?.[1] ?? "";
      const xmlValue = (() => {
        if (method === "d.name") return "<string>Dune Audio</string>";
        if (method === "d.hash") return `<string>${infoHash.toUpperCase()}</string>`;
        if (method === "d.complete") return "<i8>0</i8>";
        if (method === "d.is_active") return "<i8>0</i8>";
        if (method === "d.base_path") return "<string>/downloads/dune</string>";
        if (method === "d.directory") return "<string>/downloads</string>";
        if (method === "d.is_multi_file") return "<i8>0</i8>";
        if (method === "f.multicall") return "<array><data></data></array>";
        if (method === "d.bytes_done") return "<i8>10</i8>";
        if (method === "d.size_bytes") return "<i8>100</i8>";
        if (method === "d.left_bytes") return "<i8>90</i8>";
        if (method === "d.down.rate") return "<i8>0</i8>";
        if (method === "d.message") return "<string>tracker status: torrent no longer registered</string>";
        throw new Error(`Unexpected rTorrent method in test: ${method}`);
      })();
      return new Response(
        `<?xml version="1.0"?><methodResponse><params><param><value>${xmlValue}</value></param></params></methodResponse>`,
        {
          status: 200,
          headers: { "Content-Type": "text/xml" }
        }
      );
    }) as unknown as typeof fetch;

    let stopWorker = false;
    const logs: string[] = [];
    const worker = runWorker(
      {
        repo,
        getSettings: () => repo.getSettings(),
        shouldStop: () => stopWorker,
        onLog: (line) => logs.push(line)
      },
      {  }
    );

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.getJob(downloadJob.id);
        if (current?.status === "cancelled") break;
        if (Date.now() - started > 4000) {
          throw new Error(
            `Timed out waiting for stalled download recovery: ${JSON.stringify(current)} ${logs.join("\n")}`
          );
        }
        await sleep(50);
      }

      const finalDownloadJob = repo.getJob(downloadJob.id);
      expect(finalDownloadJob?.status).toBe("cancelled");
      expect(repo.listJobsByType("acquire").some(j => j.book_id === downloadJob.book_id)).toBe(true);

      const failedRelease = repo.bookReleases.get(release.id);
      expect(failedRelease?.status).toBe("failed");
      expect(failedRelease?.error).toContain("Torrent stopped making progress");

      const acquireJobs = repo.listJobsByType("acquire").filter((job) => job.book_id === book.id);
      expect(acquireJobs.length).toBe(1);
      const payload = JSON.parse(acquireJobs[0]?.payload_json ?? "{}");
      expect(payload.media).toEqual(["audio"]);
      expect(payload.forceAgent).toBe(true);
      expect(payload.priorFailure).toBe(true);
      expect(payload.requireResult).toBe(true);
      expect(payload.notifyOnFailure).toBe(true);
      expect(payload.rejectedUrls).toEqual([release.url]);
      expect(payload.rejectedGuids).toEqual(["guid-stalled"]);
      expect(payload.rejectedInfoHashes).toEqual([release.info_hash]);
      expect(logs.some((line) => line.includes("action=recover"))).toBe(true);
    } finally {
      stopWorker = true;
      await Promise.race([worker, sleep(1000)]);
      globalThis.fetch = originalFetch;
      db.close();
    }
  });

  test("after the stall window a tracker warning still allows recovery instead of notifying", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);
    const infoHash = infoHashFromTorrentBytes(makeTorrentBytes("manual-attention"));
    const rtorrentUrl = "http://rtorrent.mock/RPC2";

    repo.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        rtorrent: {
          transport: "http-xmlrpc",
          url: rtorrentUrl,
          username: "",
          password: ""
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "mock",
      providerGuid: "guid-manual",
      title: "Dune Audio",
      mediaType: "audio",
      infoHash,
      url: "https://example.com/dune-audio.torrent",
      status: "downloading"
    });
    const downloadJob = repo.createJob({
      type: "download",
      bookId: book.id,
      releaseId: release.id,
      payload: { infoHash, telemetry: { stagnantSince: new Date(Date.now() - 660_000).toISOString(), lastBytesDone: 10 } }
    });

    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async (input: unknown, init?: RequestInit) => {
      const url = String(input);
      if (url === rtorrentUrl) {
        const body = String(init?.body ?? "");
        const method = /<methodName>([^<]+)<\/methodName>/.exec(body)?.[1] ?? "";
        const xmlValue = (() => {
          if (method === "d.name") return "<string>Dune Audio</string>";
          if (method === "d.hash") return `<string>${infoHash.toUpperCase()}</string>`;
          if (method === "d.complete") return "<i8>0</i8>";
          if (method === "d.is_active") return "<i8>0</i8>";
          if (method === "d.base_path") return "<string>/downloads/dune</string>";
          if (method === "d.directory") return "<string>/downloads</string>";
          if (method === "d.is_multi_file") return "<i8>0</i8>";
          if (method === "f.multicall") return "<array><data></data></array>";
          if (method === "d.bytes_done") return "<i8>10</i8>";
          if (method === "d.size_bytes") return "<i8>100</i8>";
          if (method === "d.left_bytes") return "<i8>90</i8>";
          if (method === "d.down.rate") return "<i8>0</i8>";
          if (method === "d.message") return "<string>tracker requires bonus credits before download</string>";
          throw new Error(`Unexpected rTorrent method in test: ${method}`);
        })();
        return new Response(
          `<?xml version="1.0"?><methodResponse><params><param><value>${xmlValue}</value></param></params></methodResponse>`,
          {
            status: 200,
            headers: { "Content-Type": "text/xml" }
          }
        );
      }
      throw new Error(`Unexpected fetch url: ${url}`);
    }) as unknown as typeof fetch;

    let stopWorker = false;
    const worker = runWorker({
      repo,
      getSettings: () => repo.getSettings(),
      shouldStop: () => stopWorker
    });

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.getJob(downloadJob.id);
        if (current?.status === "cancelled") break;
        if (Date.now() - started > 4000) {
          throw new Error("Timed out waiting for manual-attention reacquire");
        }
        await sleep(50);
      }

      const acquireJobs = repo.listJobsByType("acquire").filter((job) => job.book_id === book.id);
      expect(acquireJobs).toHaveLength(1);
      const payload = JSON.parse(acquireJobs[0]?.payload_json ?? "{}");
      expect(payload.media).toEqual(["audio"]);
      expect(payload.requireResult).toBe(true);
      expect(payload.notifyOnFailure).toBe(true);
      expect(repo.bookReleases.get(release.id)?.status).toBe("failed");
      expect(repo.listJobsByType("acquire").some(j => j.book_id === downloadJob.book_id)).toBe(true);
    } finally {
      stopWorker = true;
      await Promise.race([worker, sleep(1000)]);
      globalThis.fetch = originalFetch;
      db.close();
    }
  });

  test("notifies when an auto-reacquire job exhausts its retries", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = new BooksRepo(db);
    const pushoverBodies: string[] = [];

    repo.updateSettings(
      defaultSettings({
        auth: { mode: "plex" },
        torznab: [{name:"Empty",baseUrl:"https://empty.invalid/api"}],
        notifications: {
          delivery: "live",
          pushover: {
            enabled: true,
            apiToken: "token",
            userKey: "user"
          }
        }
      })
    );

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const acquireJob = repo.createJob({
      type: "acquire",
      bookId: book.id,
      maxAttempts: 1,
      payload: {
        bookId: book.id,
        media: ["audio"],
        forceAgent: true,
        priorFailure: true,
        requireResult: true,
        notifyOnFailure: true,
        failureContext: "Auto-reacquire after stalled torrent for release 12"
      }
    });

    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async (input: unknown, init?: RequestInit) => {
      const url = String(input);
      if (url.startsWith("https://empty.invalid/")) return new Response("<rss><channel/></rss>");
      if (url === "https://api.pushover.net/1/messages.json") {
        pushoverBodies.push(String(init?.body ?? ""));
        return new Response('{"status":1}', {
          status: 200,
          headers: { "Content-Type": "application/json" }
        });
      }
      throw new Error(`Unexpected fetch url: ${url}`);
    }) as unknown as typeof fetch;

    let stopWorker = false;
    const worker = runWorker({
      repo,
      getSettings: () => repo.getSettings(),
      shouldStop: () => stopWorker
    });

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.getJob(acquireJob.id);
        if (current?.status === "failed") break;
        db.query("UPDATE operations SET due_ms=0 WHERE kind='acquire' AND status='ready' AND failures>0").run();
        if (Date.now() - started > 4000) {
          throw new Error("Timed out waiting for acquire failure notification");
        }
        await sleep(50);
      }

      expect(repo.getJob(acquireJob.id)?.status).toBe("failed");
      expect(pushoverBodies).toHaveLength(1);
      expect(pushoverBodies[0]).toContain("Auto-reacquire+after+stalled+torrent+for+release+12");
      expect(pushoverBodies[0]).toContain("Auto-acquire+found+no+usable+release");
    } finally {
      stopWorker = true;
      await Promise.race([worker, sleep(1000)]);
      globalThis.fetch = originalFetch;
      db.close();
    }
  });
});

describe("download ETA polling", () => {
  test("uses fast poll near completion", () => {
    const { pollMs } = downloadPollDecision(
      {
        ref: { clientId: "fixture", nativeId: "a".repeat(40) },
        location: { rootId: "books", relativePath: "a".repeat(40) },
        observedAt: "2026-11-06T00:00:00.000Z",
        state: "downloading",
        complete: false,
        bytesDone: 90,
        sizeBytes: 100,
        downloadBytesPerSecond: 1,
        message: null
      },
      5000
    );
    expect(pollMs).toBe(500);
  });

  test("uses medium poll for mid ETA window", () => {
    const { pollMs } = downloadPollDecision(
      {
        ref: { clientId: "fixture", nativeId: "a".repeat(40) },
        location: { rootId: "books", relativePath: "a".repeat(40) },
        observedAt: "2026-11-06T00:00:00.000Z",
        state: "downloading",
        complete: false,
        bytesDone: 0,
        sizeBytes: 500,
        downloadBytesPerSecond: 5,
        message: null
      },
      5000
    );
    expect(pollMs).toBe(2000);
  });

  test("falls back to configured poll when rate is unavailable", () => {
    const { pollMs } = downloadPollDecision(
      {
        ref: { clientId: "fixture", nativeId: "a".repeat(40) },
        location: { rootId: "books", relativePath: "a".repeat(40) },
        observedAt: "2026-11-06T00:00:00.000Z",
        state: "downloading",
        complete: false,
        bytesDone: 50,
        sizeBytes: 100,
        downloadBytesPerSecond: 0,
        message: null
      },
      5000
    );
    expect(pollMs).toBe(5000);
  });

  test("derives left bytes when not provided", () => {
    const { pollMs } = downloadPollDecision(
      {
        ref: { clientId: "fixture", nativeId: "a".repeat(40) },
        location: { rootId: "books", relativePath: "a".repeat(40) },
        observedAt: "2026-11-06T00:00:00.000Z",
        state: "downloading",
        complete: false,
        bytesDone: 960,
        sizeBytes: 1000,
        downloadBytesPerSecond: 2,
        message: null
      },
      5000
    );
    expect(pollMs).toBe(500);
  });
});
