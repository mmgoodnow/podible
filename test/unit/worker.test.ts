import { forBookAdmission } from "../fixtures/inputs";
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
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { manualSnatch } from "../fixtures/snatch";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { runWorker } from "../../src/worker";
import { processAcquireJob } from "../fixtures/acquisition-plans";
import { tickJob } from "../fixtures/native-worker";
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
    const repo = testStores(db);
    repo.settings.updateSettings(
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
    const acquireJob = repo.jobs.createJob({
      type: "acquire",
      bookId: book.id,
      payload: { bookId: book.id, media: ["audio"] }
    });

    let stopWorker = false;
    const logs: string[] = [];
    const worker = runWorker(
      {
        db: repo.db,
        bookTorrentClient: client,
        getSettings: () => repo.settings.ensureSettings(),
        shouldStop: () => stopWorker,
        onLog: (line) => logs.push(line)
      },
      {  }
    );

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.jobs.getJob(acquireJob.id);
        if (current?.status === "failed") break;
        db.query("UPDATE operations SET due_ms=0 WHERE kind='acquire' AND status='ready' AND failures>0").run();
        if (Date.now() - started > 4_000) {
          throw new Error("Timed out waiting for acquire job retry");
        }
        await sleep(50);
      }
      const current = repo.jobs.getJob(acquireJob.id);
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
    const repo = testStores(db);
    repo.settings.updateSettings(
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
    const { admitBookFormats } = await import("../../src/library/service");
    const {jobIds} = admitBookFormats(forBookAdmission(repo),book.id);
    const acquireJob = repo.jobs.getJob(jobIds[0]!)!;

    let stopWorker = false;
    const logs: string[] = [];
    const worker = runWorker(
      {
        db: repo.db,
        bookTorrentClient: client,
        getSettings: () => repo.settings.ensureSettings(),
        shouldStop: () => stopWorker,
        onLog: (line) => logs.push(line)
      },
      {  }
    );

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.jobs.getJob(acquireJob.id);
        if (current?.status === "failed" && repo.operations.get(repo.jobs.getJobExecution(jobIds[1]!)!.run_id)?.stage === "observe-transfer") break;
        db.query("UPDATE operations SET due_ms=? WHERE kind='acquire' AND status='ready' AND failures>0").run(Date.now());
        if (Date.now() - started > 4_000) {
          throw new Error("Timed out waiting for partial acquire retry");
        }
        await sleep(50);
      }

      const current = repo.jobs.getJob(acquireJob.id);
      expect(current?.status).toBe("failed");
      expect(current?.attempt_count).toBe(5);
      expect(current?.error).toBe("provider-unavailable");

      const releases = repo.bookReleases.forBook(book.id);
      expect(releases.length).toBe(1);
      expect(releases[0]?.media_type).toBe("ebook");
      expect(repo.jobs.listReleaseDownloadJobs(releases[0]!.id).map(j=>j.id)).toEqual([jobIds[1]!]);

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
    const repo = testStores(db);
    repo.settings.updateSettings(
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
    const acquireJob = repo.jobs.createJob({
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
          db: repo.db,
          bookTorrentClient: client,
          getSettings: () => repo.settings.ensureSettings(),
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
      expect(repo.jobs.listExecutionJobs().map(job => job.id)).toEqual([acquireJob.id]);
      const downloadPayloads = releases.map(release=>repo.jobs.acquisitionParts.source(acquireJob,release.id)!)
        .sort((a,b)=>a.part-b.part);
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
    const repo = testStores(db);

    const metainfo = makeTorrentBytes("part-2.m4b");
    const infoHash = infoHashFromTorrentBytes(metainfo);
    const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "podible-part-")));
    const client = new MockBookTorrentClient(path.join(root,".podible","downloads"));
    repo.settings.updateSettings(defaultSettings({libraryRoot:root}));
    const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
    const manifestation = repo.assets.addManifestation({
      bookId: book.id,
      kind: "audio",
      label: "GraphicAudio dramatization"
    });
    const part = { provider: "mock", title: "Red Rising GraphicAudio Part 2", mediaType: "audio" as const,
      infoHash, url: "https://example.com/red-rising-part-2.torrent" };
    repo.registrationCache.put({ ...part, key: torrentCacheKeyFor(part), torrentBytes: metainfo });
    const step = operationDispatcher({ db: repo.db, bookTorrentClient: client, getSettings: () => repo.settings.ensureSettings(), onLog() {} });
    try {
      const { jobId, release } = await manualSnatch(repo, repo.settings.ensureSettings(), {
        ...part, bookId: book.id, manifestationId: manifestation.id, sequenceInManifestation: 1,
      }, { bookTorrentClient: client });
      const record = client.records.get(infoHash)!;
      await writeFile(record.files[0]!.path, Buffer.alloc(10));
      Object.assign(record.snapshot, { state: "seeding", complete: true, bytesDone: 10 });
      expect(repo.operations.signalTransfers("torrent:" + infoHash)).toBe(1);
      expect(await step()).toBe(true);
      expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
      expect(repo.jobs.listJobsByType("import")).toHaveLength(0);
      expect(repo.assets.findAssetByProducer(jobId, 0)).toMatchObject({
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
    const repo = testStores(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-wrong-file-single-importable-"));
    const downloadDir = path.join(root, "download");
    const libraryRoot = path.join(root, "library");
    await mkdir(downloadDir, { recursive: true });
    await mkdir(libraryRoot, { recursive: true });
    const onlyFile = path.join(downloadDir, "Red Rising.m4b");
    await writeFile(onlyFile, Buffer.from("audio"));

    repo.settings.updateSettings(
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
    const importJob = repo.jobs.createJob({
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
      const run = repo.jobs.getJobExecution(importJob.id)!.run_id;
      const ran = await tickJob(
        {
          db: repo.db,
          getSettings: () => repo.settings.ensureSettings(),
          onLog: () => {}
        },
        importJob.id
      );

      expect(ran).toBe(true);
      expect(repo.operations.get(run)).toMatchObject({ status: "cancelled", lease: null, failures: 0 });
      expect(repo.jobs.getJobStatus(importJob.id)).toBe("cancelled");

      const failedRelease = repo.bookReleases.get(release.id);
      expect(failedRelease?.status).toBe("failed");
      expect(failedRelease?.error).toContain("no alternative file (1 supported)");

      const acquireJobs = repo.jobs.listJobsByType("acquire").filter((job) => job.book_id === book.id);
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
      await rm(root, { recursive: true, force: true });
    }
  });

  test("queues forced agent acquire when deterministic import cannot map files", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);

    const root = await mkdtemp(path.join(os.tmpdir(), "books-import-recovery-"));
    const downloadDir = path.join(root, "download");
    const libraryRoot = path.join(root, "library");
    await mkdir(downloadDir, { recursive: true });
    await mkdir(libraryRoot, { recursive: true });
    await writeFile(path.join(downloadDir, "unrelated.txt"), Buffer.from("not-a-book"));

    const infoHash = infoHashFromTorrentBytes(makeTorrentBytes("import-recovery"));
    repo.settings.updateSettings(defaultSettings({
        auth: { mode:"plex" }, libraryRoot,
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
    const importJob = repo.jobs.createJob({
      type: "import",
      bookId: book.id,
      releaseId: release.id,
      payload: { reason: "test-import-recovery", basePath:downloadDir }
    });

    let stopWorker = false;
    const logs: string[] = [];
    const worker = runWorker(
      {
        db: repo.db,
        getSettings: () => repo.settings.ensureSettings(),
        shouldStop: () => stopWorker,
        onLog: (line) => logs.push(line)
      },
      {  }
    );

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.jobs.getJob(importJob.id);
        if (current?.status === "cancelled" || current?.status === "succeeded") break;
        if (Date.now() - started > 4000) {
          throw new Error(`Timed out waiting for import recovery flow: ${JSON.stringify(current)} ${logs.join("\n")}`);
        }
        await sleep(50);
      }

      const finalImportJob = repo.jobs.getJob(importJob.id);
      expect(finalImportJob?.status).toBe("cancelled");
      expect(repo.jobs.listJobsByType("acquire").some(j => j.book_id === importJob.book_id)).toBe(true);

      const failedRelease = repo.bookReleases.get(release.id);
      expect(failedRelease?.status).toBe("failed");
      expect(String(failedRelease?.error || "")).toContain("deterministic+agent");

      const acquireJobs = repo
        .jobs.listJobsByType("acquire")
        .filter((job) => job.book_id === book.id && job.id !== importJob.id);
      expect(acquireJobs).toHaveLength(1);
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
    } finally {
      stopWorker = true;
      await Promise.race([worker, sleep(1000)]);
      await rm(root,{recursive:true,force:true});
      db.close();
    }
  });
});

describe("worker stalled torrent recovery", () => {

  test("notifies when an auto-reacquire job exhausts its retries", async () => {
    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const pushoverBodies: string[] = [];

    repo.settings.updateSettings(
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
    const acquireJob = repo.jobs.createJob({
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
      db: repo.db,
      getSettings: () => repo.settings.ensureSettings(),
      shouldStop: () => stopWorker
    });

    try {
      const started = Date.now();
      for (;;) {
        const current = repo.jobs.getJob(acquireJob.id);
        if (current?.status === "failed") break;
        db.query("UPDATE operations SET due_ms=0 WHERE kind='acquire' AND status='ready' AND failures>0").run();
        if (Date.now() - started > 4000) {
          throw new Error("Timed out waiting for acquire failure notification");
        }
        await sleep(50);
      }

      expect(repo.jobs.getJob(acquireJob.id)?.status).toBe("failed");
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
