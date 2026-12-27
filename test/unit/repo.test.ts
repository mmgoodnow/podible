import { describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { initializeApplication } from "../../src/db";
import { storesForJobs, testStores, type TestStores } from "../fixtures/stores";
import { buildLibraryPlayback } from "../../src/application/playback";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { queueChapterAnalysisForManifestation } from "../../src/library/chapter-analysis";
import { importRouter } from "../../src/rpc/import-router";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { silentMp3 } from "../mocks/book-torrent";

function setupRepo(): { db: Database; repo: TestStores } {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  return { db, repo };
}

async function queueLocalAudio(repo: TestStores, bookId: number) {
  const directory = await mkdtemp(join(tmpdir(), "operation-input-"));
  try {
    const path = join(directory, "chapter.mp3");
    await writeFile(path, silentMp3());
    const rpc = rpcContext(repo,rpcToken(repo,"admin"));
    return await rpc.execute(importRouter.routes.manual, { bookId, mediaType:"audio", path }, "import.manual");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

describe("books repo", () => {
  test.each(["ready", "running", "waiting", "failed"])("deleting a book cannot orphan %s work", status => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({title:"Active", author:"Test"});
      const {id} = repo.jobs.admit({kind:"book",bookId:book.id,formats:["audio"]}).primary!.acquisition;
      const run = "acquisition:" + id;
      if (status !== "ready") {
        const claim = repo.operations.claimIndependent(acquisitionWork,run)!;
        if (status === "waiting") repo.operations.advance(claim, () => ({to:"waiting",stage:"run",deadline:Date.now()+60_000}));
        if (status === "failed") repo.operations.advance(claim, () => ({to:"retry",limit:1,reason:"offline",at:Date.now()}));
      }
      const before = repo.operations.get(run);
      expect(before?.status).toBe(status);
      if (status === "running") {
        expect(() => repo.catalog.deleteBook(book.id)).toThrow("still updating");
        expect(testStores(db).operations.get(run)).toEqual(before);
        expect(repo.catalog.getBookRow(book.id)).not.toBeNull();
      } else {
        expect(repo.catalog.deleteBook(book.id)).toBe(true);
        expect(testStores(db).operations.get(run)?.status).toBe("cancelled");
        expect(repo.operations.claimIndependent(acquisitionWork,run)).toBeNull();
      }
    } finally { db.close(); }
  });
  test("identity, catalog and assets roll back together and captured stores respect lease revocation", () => {
    const { db, repo } = setupRepo();
    try {
      let owned = true;
      const { identity, catalog, assets } = storesForJobs(repo.db, repo.jobs.guarded(() => { if (!owned) throw new Error("lease lost"); }));
      const person = { provider: "local" as const, providerUserId: "fixture", username: "fixture" };
      const title = { title: "Test", author: "Author" };
      const book = catalog.createBook(title);
      const edition = { bookId: book.id, kind: "audio" as const };
      expect(() => repo.jobs.transaction(() => {
        identity.upsertUser(person);
        catalog.updateBookMetadata(book.id, { description: "uncommitted" });
        assets.addManifestation(edition);
        throw new Error("rollback");
      })).toThrow("rollback");
      expect(identity.listUsers()).toHaveLength(0);
      expect(catalog.getBookRow(book.id)?.description).toBeNull();
      expect(assets.listManifestationsByBook(book.id)).toHaveLength(0);
      owned = false;
      expect(() => identity.upsertUser(person)).toThrow("lease lost");
      expect(() => catalog.deleteBook(book.id)).toThrow("lease lost");
      expect(() => assets.addManifestation(edition)).toThrow("lease lost");
      expect(repo.catalog.getBookRow(book.id)).not.toBeNull();
    } finally { db.close(); }
  });

  test("book releases use the caller's transaction and check ownership on every write", () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Work", author: "Author" });
      let owned = true;
      const releases = storesForJobs(repo.db, repo.jobs.guarded(() => { if (!owned) throw new Error("lease lost"); })).bookReleases;
      const input = { bookId: book.id, provider: "source", providerGuid: "guid", title: "Work",
        mediaType: "audio" as const, infoHash: "A".repeat(40), url: "fixture" };
      const row = releases.create(input);
      expect(releases.byInfoHash(" " + input.infoHash.toLowerCase())).toEqual(row);
      expect(releases.byProviderGuid(input.provider, "guid")).toEqual(row);
      expect(() => repo.jobs.transaction(() => {
        releases.setStatus(row.id, "downloaded");
        expect(repo.bookReleases.downloadedWithoutAssets()).toHaveLength(1);
        throw new Error("rollback");
      })).toThrow("rollback");
      owned = false;
      expect(() => releases.create(input)).toThrow("lease lost");
      expect(() => releases.setStatus(row.id, "failed")).toThrow("lease lost");
      expect(repo.bookReleases.get(row.id)).toEqual(row);
    } finally { db.close(); }
  });

  test("creates and updates settings", () => {
    const { db, repo } = setupRepo();

    const initial = repo.settings.ensureSettings();
    expect(initial.auth.mode).toBe("plex");
    expect(initial.auth.appRedirectURIs).toEqual([]);
    expect(initial).not.toHaveProperty("recovery");
    expect(initial.notifications.pushover.enabled).toBe(false);

    const next = {
      ...initial,
      libraryRoot: "/tmp/library",
      auth: { ...initial.auth, mode: "plex" as const },
      recovery: { stalledTorrentMinutes: 15 },
      notifications: {
        ...initial.notifications,
        pushover: {
          ...initial.notifications.pushover,
          enabled: true,
          apiToken: "token",
          userKey: "user"
        }
      }
    };
    const saved = repo.settings.updateSettings(next);
    expect(saved.libraryRoot).toBe("/tmp/library");
    expect(saved.auth.mode).toBe("plex");
    expect(saved.notifications.pushover.enabled).toBe(true);

    const fetched = repo.settings.ensureSettings();
    expect(fetched.libraryRoot).toBe("/tmp/library");
    expect(fetched.auth.mode).toBe("plex");
    expect(fetched).not.toHaveProperty("recovery");
    expect(fetched.notifications.pushover.userKey).toBe("user");

    db.close();
  });

  test("service receipts preserve running state and stable public IDs across reopening", () => {
    const { db, repo } = setupRepo();

    const running = repo.jobs.schedule({type:"metadata_hydration"});
    const claim = repo.operations.claim("metadata_hydration",{concurrency:1,leaseMs:60_000})!;
    const first = repo.jobs.schedule({type:"tv_sync"});
    const second = repo.jobs.schedule({type:"movie_dual_write_sync"});

    const reopened = testStores(db);
    expect(reopened.jobs.listExecutionJobs().map(job => job.id)).toEqual([running.id, first.id, second.id]);
    expect(reopened.jobs.getJob(running.id)?.status).toBe("running");
    expect(reopened.operations.get(claim.id)?.lease).toBe(claim.lease);
    expect(reopened.jobs.getJobExecution(running.id)?.run_id).toBe(claim.id);

    db.close();
  });

  test("creates users and resolves sessions by token hash", () => {
    const { db, repo } = setupRepo();
    const user = repo.identity.upsertUser({
      provider: "plex",
      providerUserId: "plex-123",
      username: "andy",
      displayName: "Andy",
      isAdmin: true
    });
    const tokenHash = randomBytes(16).toString("hex");
    repo.identity.createSession(user.id, tokenHash, new Date(Date.now() + 60_000).toISOString());
    const session = repo.identity.getSessionByTokenHash(tokenHash);
    expect(session?.user_id).toBe(user.id);
    expect(session?.username).toBe("andy");
    expect(session?.is_admin).toBe(1);
    expect(session?.kind).toBe("browser");
    db.close();
  });

  test("creates durable sessions by default while preserving explicit expirations", () => {
    const { db, repo } = setupRepo();
    const user = repo.identity.upsertUser({
      provider: "plex",
      providerUserId: "plex-durable",
      username: "durable",
      isAdmin: false
    });

    const durable = repo.identity.createSession(user.id, "durable-token-hash");
    const expiring = repo.identity.createSession(user.id, "expiring-token-hash", "2000-01-01T00:00:00.000Z");

    expect(durable.expires_at).toBeNull();
    expect(expiring.expires_at).toBe("2000-01-01T00:00:00.000Z");
    db.close();
  });

  test("stores word count on books", () => {
    const { db, repo } = setupRepo();
    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    repo.catalog.updateBookMetadata(book.id, { wordCount: 188_000 });
    const hydrated = repo.catalog.getBook(book.id);
    expect(hydrated?.wordCount).toBe(188_000);
    db.close();
  });

  test("stores series memberships and lists books in series order", () => {
    const { db, repo } = setupRepo();
    const second = repo.catalog.createBook({ title: "Book Two", author: "Author" });
    const first = repo.catalog.createBook({ title: "Book One", author: "Author" });
    const unrelated = repo.catalog.createBook({ title: "Other", author: "Author" });

    repo.catalog.updateBookMetadata(second.id, { series: [{ key: "OL1L", name: "Example Series", position: "2" }] });
    repo.catalog.updateBookMetadata(first.id, { series: [{ key: "OL1L", name: "Example Series", position: "1" }] });
    repo.catalog.updateBookMetadata(unrelated.id, { series: [{ key: "OL2L", name: "Other Series", position: "1" }] });

    expect(repo.catalog.getBook(first.id)?.series).toEqual([{ key: "OL1L", name: "Example Series", position: "1" }]);
    expect(repo.catalog.listBooksBySeries({ seriesKey: "OL1L" }).map((book) => book.title)).toEqual(["Book One", "Book Two"]);
    db.close();
  });

  test("stores and loads json app state through the main repo", () => {
    const { db, repo } = setupRepo();
    repo.settings.setJsonState("probe_cache_v1", [{ file: "/tmp/a.mp3", mtimeMs: 123, data: null, error: "boom" }]);
    expect(
      repo.settings.getJsonState<Array<{ file: string; mtimeMs: number; data: null; error: string }>>("probe_cache_v1")
    ).toEqual([{ file: "/tmp/a.mp3", mtimeMs: 123, data: null, error: "boom" }]);
    db.close();
  });

  test("explicit retry resumes one operation without replacing its verified input or changing the release", async () => {
    const { db, repo } = setupRepo();

    const book = repo.catalog.createBook({title:"Retry",author:"Fixture"});
    const {jobId, release} = await queueLocalAudio(repo,book.id);
    const original = repo.jobs.getJob(jobId)!;
    const first = repo.operations.claim("local_files",{concurrency:1,leaseMs:60_000})!;
    expect(JSON.parse(first.input_json).infoHash).toBe(release.info_hash);
    repo.operations.advance(first, () => ({to:"retry",reason:"temporary socket error",limit:1,at:Date.now()}));
    expect(repo.jobs.getJob(jobId)).toMatchObject({status:"failed",error:"temporary socket error",attempt_count:1});
    const reopened = testStores(db);
    const retried = reopened.jobs.retry(jobId);
    expect(retried).toMatchObject({id:jobId, status:"queued", error:null, attempt_count:0, payload_json:original.payload_json});
    expect(reopened.jobs.retry(jobId)).toEqual(retried);
    expect(reopened.jobs.pendingJobs()).toEqual([retried]);
    expect(reopened.bookReleases.get(release.id)).toEqual(release);
    const next = reopened.operations.claim("local_files",{concurrency:2,leaseMs:60_000})!;
    expect(next).toMatchObject({id:first.id,stage:first.stage,input_json:first.input_json,state_json:first.state_json});
    expect(next.lease).not.toBe(first.lease);
    expect(reopened.operations.claim("local_files",{concurrency:2,leaseMs:60_000})).toBeNull();

    db.close();
  });

  test("pending manifestations are not ready until playable or downloadable assets exist", () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Pending book", author: "Author" });
      const audio = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
      const ebook = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
      const reads = {
        assets: { editions: (id: number) => repo.assets.editions(id) },
        chapters: { transcript: (id: number) => repo.chapters.transcript(id) },
      };
      expect(repo.catalog.getBook(book.id)?.audioStatus).toBe("wanted");
      expect(repo.catalog.getBook(book.id)?.ebookStatus).toBe("wanted");
      expect(buildLibraryPlayback(reads, "http://localhost", book.id)).toEqual({
        audio: null,
        audioOptions: [],
        ebook: null,
      });

      const ebookAsset = repo.assets.addAsset({
        bookId: book.id,
        manifestationId: ebook.id,
        kind: "single",
        mime: "application/pdf",
        totalSize: 123,
        files: [{ path: "/tmp/pending.pdf", size: 123, start: 0, end: 122, durationMs: 0 }]
      });
      expect(repo.catalog.getBook(book.id)?.ebookStatus).toBe("imported");
      expect(repo.catalog.getBook(book.id)?.audioStatus).toBe("wanted");
      expect(buildLibraryPlayback(reads, "http://localhost", book.id)).toEqual({
        audio: null,
        audioOptions: [],
        ebook: {
          assetId: ebookAsset.id,
          downloadUrl: `http://localhost/ebook/${ebookAsset.id}`,
          mimeType: "application/pdf",
          sizeBytes: 123,
        },
      });

      repo.assets.addAsset({
        bookId: book.id,
        manifestationId: audio.id,
        kind: "single",
        mime: "audio/mpeg",
        totalSize: 100,
        durationMs: 1_000,
        files: [{ path: "/tmp/pending.mp3", size: 100, start: 0, end: 99, durationMs: 1_000 }]
      });
      expect(repo.catalog.getBook(book.id)?.audioStatus).toBe("imported");
      expect(repo.catalog.getBook(book.id)?.status).toBe("imported");
      const playback = buildLibraryPlayback(reads, "http://localhost", book.id);
      expect(playback.audio).toMatchObject({
        manifestationId: audio.id,
        streamUrl: `http://localhost/stream/m/${audio.id}.mp3`,
        transcriptUrl: null,
      });
      expect(playback.audioOptions).toEqual([playback.audio!]);
      expect(playback.ebook?.assetId).toBe(ebookAsset.id);
    } finally {
      db.close();
    }
  });

  test("derives partial status across media", () => {
    const { db, repo } = setupRepo();

    const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "Dune audio",
      mediaType: "audio",
      infoHash: "aaa111",
      url: "https://example.com/dune-audio.torrent",
      status: "downloaded"
    });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 123,
      durationMs: 1000,
      manifestationId: manifestation.id,
      files: [
        {
          path: "/tmp/a.mp3",
          size: 123,
          start: 0,
          end: 122,
          durationMs: 1000,
          title: "Part 1"
        }
      ]
    });

    const hydrated = repo.catalog.getBook(book.id);
    expect(hydrated?.audioStatus).toBe("imported");
    expect(hydrated?.ebookStatus).toBe("wanted");
    expect(hydrated?.status).toBe("partial");

    db.close();
  });

  test("deletes book with cascade and only selects exclusive artifacts", async () => {
    const { db, repo } = setupRepo();

    const book1 = repo.catalog.createBook({ title: "Book One", author: "Author" });
    const book2 = repo.catalog.createBook({ title: "Book Two", author: "Author" });
    const {release,jobId} = await queueLocalAudio(repo,book1.id);
    const run = repo.jobs.getJobExecution(jobId)!.run_id;
    expect(repo.operations.get(run)).toMatchObject({kind:"local_files",status:"ready"});

    const bookOneManifestation = repo.assets.addManifestation({ bookId: book1.id, kind: "audio" });
    repo.assets.addAsset({
      bookId: book1.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 300,
      sourceReleaseId: release.id,
      manifestationId: bookOneManifestation.id,
      files: [
        {
          path: "/tmp/book-one-only.mp3",
          size: 200,
          start: 0,
          end: 199,
          durationMs: 1000,
          title: null
        },
        {
          path: "/tmp/shared.mp3",
          size: 100,
          start: 200,
          end: 299,
          durationMs: 1000,
          title: null
        }
      ]
    });
    const bookTwoManifestation = repo.assets.addManifestation({ bookId: book2.id, kind: "audio" });
    repo.assets.addAsset({
      bookId: book2.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 100,
      manifestationId: bookTwoManifestation.id,
      files: [
        {
          path: "/tmp/shared.mp3",
          size: 100,
          start: 0,
          end: 99,
          durationMs: 1000,
          title: null
        }
      ]
    });
    repo.catalog.updateBookMetadata(book1.id, { coverPath: "/tmp/cover-shared.jpg" });
    repo.catalog.updateBookMetadata(book2.id, { coverPath: "/tmp/cover-shared.jpg" });
    const unrelated = repo.jobs.schedule({ type:"cover_generation", bookId:book2.id });

    const artifacts = repo.catalog.getBookDeleteArtifacts(book1.id);
    expect(artifacts.assetPaths).toContain("/tmp/book-one-only.mp3");
    expect(artifacts.assetPaths).not.toContain("/tmp/shared.mp3");
    expect(artifacts.transcriptPaths).toEqual([]);
    expect(artifacts.coverPath).toBeNull();

    const deleted = repo.catalog.deleteBook(book1.id);
    expect(deleted).toBe(true);
    expect(repo.catalog.getBookDeleteArtifacts(book2.id).coverPath).toBe("/tmp/cover-shared.jpg");
    expect(repo.catalog.getBook(book1.id)).toBeNull();
    expect(repo.bookReleases.get(release.id)).toBeNull();
    expect(repo.jobs.getJob(jobId)).toBeNull();
    expect(repo.operations.get(run)).toBeNull();
    expect(repo.jobs.getJob(unrelated.id)).toEqual(unrelated);
    expect(repo.assets.listAssetsByBook(book2.id)).toHaveLength(1);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(repo.assets.listAssetsByBook(book1.id)).toEqual([]);

    db.close();
  });

  test("addAsset requires an explicit manifestation", () => {
    const { db, repo } = setupRepo();
    const book = repo.catalog.createBook({ title: "Solo Book", author: "A" });
    expect(() =>
      repo.assets.addAsset({
        bookId: book.id,
        kind: "single",
        mime: "audio/mp4",
        totalSize: 1234,
        durationMs: 5000,
        files: [{ path: "/tmp/solo.m4b", size: 1234, start: 0, end: 1233, durationMs: 5000 }]
      } as Parameters<typeof repo.assets.addAsset>[0])
    ).toThrow("Asset requires an explicit manifestation");
    db.close();
  });

  test("addAsset attaches to an existing manifestation when manifestationId is provided", () => {
    const { db, repo } = setupRepo();
    const book = repo.catalog.createBook({ title: "Multi-part Book", author: "A" });
    const manifestation = repo.assets.addManifestation({
      bookId: book.id,
      kind: "audio",
      label: "GraphicAudio dramatization",
      editionNote: "full cast"
    });
    const part1 = repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 1000,
      durationMs: 30 * 60_000,
      manifestationId: manifestation.id,
      sequenceInManifestation: 0,
      files: [{ path: "/tmp/p1.mp3", size: 1000, start: 0, end: 999, durationMs: 30 * 60_000 }]
    });
    const part2 = repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 2000,
      durationMs: 45 * 60_000,
      manifestationId: manifestation.id,
      sequenceInManifestation: 1,
      files: [{ path: "/tmp/p2.mp3", size: 2000, start: 0, end: 1999, durationMs: 45 * 60_000 }]
    });
    expect(part1.manifestation_id).toBe(manifestation.id);
    expect(part2.manifestation_id).toBe(manifestation.id);
    expect(part1.sequence_in_manifestation).toBe(0);
    expect(part2.sequence_in_manifestation).toBe(1);

    const containers = repo.assets.listAssetsByManifestation(manifestation.id);
    expect(containers.map((c) => c.id)).toEqual([part1.id, part2.id]);

    // Aggregate fields recompute on second container.
    const refreshed = repo.assets.getManifestation(manifestation.id);
    expect(refreshed?.duration_ms).toBe(75 * 60_000);
    expect(refreshed?.total_size).toBe(3000);

    const bundle = repo.assets.getManifestationWithContainers(manifestation.id);
    expect(bundle?.containers.length).toBe(2);
    expect(bundle?.containers[0]!.files.length).toBe(1);
    db.close();
  });

  test("deleteAsset removes an empty manifestation", () => {
    const { db, repo } = setupRepo();
    const book = repo.catalog.createBook({ title: "Delete Me", author: "A" });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
    const asset = repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mp4",
      totalSize: 100,
      durationMs: 1000,
      manifestationId: manifestation.id,
      files: [{ path: "/tmp/delete-me.m4b", size: 100, start: 0, end: 99, durationMs: 1000 }]
    });
    expect(asset.manifestation_id).not.toBeNull();

    expect(repo.assets.deleteAsset(asset.id)).toBe(true);

    expect(repo.assets.getAsset(asset.id)).toBeNull();
    expect(repo.assets.getManifestation(asset.manifestation_id!)).toBeNull();
    expect(repo.assets.listManifestationsByBook(book.id)).toEqual([]);
    db.close();
  });

  test("deleteAsset recomputes non-empty manifestation aggregates", () => {
    const { db, repo } = setupRepo();
    const book = repo.catalog.createBook({ title: "Multi-part Book", author: "A" });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "Two parts" });
    const part1 = repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 1000,
      durationMs: 30 * 60_000,
      manifestationId: manifestation.id,
      sequenceInManifestation: 0,
      files: [{ path: "/tmp/two-parts-1.mp3", size: 1000, start: 0, end: 999, durationMs: 30 * 60_000 }]
    });
    const part2 = repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 2000,
      durationMs: 45 * 60_000,
      manifestationId: manifestation.id,
      sequenceInManifestation: 1,
      files: [{ path: "/tmp/two-parts-2.mp3", size: 2000, start: 0, end: 1999, durationMs: 45 * 60_000 }]
    });

    expect(repo.assets.deleteAsset(part1.id)).toBe(true);

    const refreshed = repo.assets.getManifestation(manifestation.id);
    expect(refreshed).not.toBeNull();
    expect(refreshed?.duration_ms).toBe(45 * 60_000);
    expect(refreshed?.total_size).toBe(2000);
    expect(repo.assets.listAssetsByManifestation(manifestation.id).map((asset) => asset.id)).toEqual([part2.id]);
    db.close();
  });

  test("deleteAsset keeps an empty manifestation until its chapter analysis releases it", async () => {
    const { db, repo } = setupRepo();
    const book = repo.catalog.createBook({ title: "Pending Import", author: "A" });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio", label: "Pending grouped edition" });
    const asset = repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: 1000,
      durationMs: 30 * 60_000,
      manifestationId: manifestation.id,
      sequenceInManifestation: 0,
      files: [{ path: "/tmp/pending-part.mp3", size: 1000, start: 0, end: 999, durationMs: 30 * 60_000 }]
    });
    const analysis = await queueChapterAnalysisForManifestation({
      assets:repo.assets, schedule:repo.jobs.schedule.bind(repo.jobs),
      findQueuedOrRunningJobByManifestation:repo.jobs.findQueuedOrRunningJobByManifestation.bind(repo.jobs),
    },book.id,manifestation.id);
    expect(analysis?.status).toBe("queued");

    expect(repo.assets.deleteAsset(asset.id)).toBe(true);

    const refreshed = repo.assets.getManifestation(manifestation.id);
    expect(refreshed).not.toBeNull();
    expect(refreshed?.duration_ms).toBeNull();
    expect(refreshed?.total_size).toBe(0);
    expect(repo.assets.listAssetsByManifestation(manifestation.id)).toEqual([]);
    expect(repo.assets.pruneEmptyManifestationIfUnreferenced(manifestation.id)).toBe(false);
    repo.jobs.cancel(analysis!.id);
    expect(repo.assets.pruneEmptyManifestationIfUnreferenced(manifestation.id)).toBe(true);
    expect(repo.assets.getManifestation(manifestation.id)).toBeNull();
    db.close();
  });

  test("listManifestationsByBook orders by preferred_score then created_at desc", () => {
    const { db, repo } = setupRepo();
    const book = repo.catalog.createBook({ title: "C", author: "A" });
    const low = repo.assets.addManifestation({ bookId: book.id, kind: "audio", preferredScore: 1 });
    const high = repo.assets.addManifestation({ bookId: book.id, kind: "audio", preferredScore: 10 });
    const mid = repo.assets.addManifestation({ bookId: book.id, kind: "audio", preferredScore: 5 });
    const ordered = repo.assets.listManifestationsByBook(book.id).map((m) => m.id);
    expect(ordered).toEqual([high.id, mid.id, low.id]);
    db.close();
  });
});
