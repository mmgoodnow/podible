import {
  forBookAdmission, forBookDownloadClient, forBookMember, forQueueAudioEditionRequest,
  forQueueBookSelection, forReadBookTransfers, forRegisterBookDownload,
} from "../fixtures/inputs";
import { publication } from "../fixtures/book-publication";
import { downloadObservation } from "../../src/media/download-observation";
import { bookMember } from "../../src/media/book-torrents";
import { expect, spyOn, test } from "bun:test";
import bencode from "bencode";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { openDatabase } from "../../src/db";
import { testStores, type TestStores } from "../fixtures/stores";
import * as service from "../../src/library/service";
import { queueAudioEditionRequest } from "../../src/library/audio-editions";
import { queueBookSelection } from "../../src/media/book-selection";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { model } from "../fixtures/model";
import { manualSnatch } from "../fixtures/snatch";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { randomUUID } from "node:crypto";
import { defaultSettings } from "@podible/application/settings";
import { RtorrentClient } from "../../src/rtorrent";
import {
  bookDownloadClient,
} from "../../src/media/book-torrents";
import { registerBookDownload } from "../fixtures/register-book";
import {
  managedBookTransmission,
  managedTransmission,
  prepareTransmission,
} from "../../src/media/managed-transmission";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { testWorker } from "../fixtures/native-worker";
import { processImportJob } from "../fixtures/acquisition-plans";
import { bookContentRoot } from "../../src/library/book-storage";
import { readCanonicalDownload } from "../../src/media/canonical-download";
import {
  enrichDownload,
  enrichLibraryBookProgress,
} from "../../src/application/progress";
import { readBookTransfers } from "../../src/runtime/acquisition-transfer";

const metainfo = (name = "book.mp3") =>
  bencode.encode({
    info: {
      name,
      length: 10,
      "piece length": 16384,
      pieces: Buffer.from("12345678901234567890"),
    },
  });

function registerAudio(
  repo: TestStores,
  settings: ReturnType<typeof defaultSettings>,
  id: number,
  bytes: Uint8Array,
  options: Parameters<typeof registerBookDownload>[4],
) {
  return registerBookDownload(forRegisterBookDownload(repo), settings, id, bytes, options, binding => binding, "audio");
}

async function fixture() {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "book-transport-")),
  );
  const db = openDatabase(":memory:");
  const repo = testStores(db);
  const book = repo.catalog.createBook({ title: "A book", author: "An author" });
  const settings = defaultSettings({ libraryRoot: root });
  const client = new MockBookTorrentClient(
    path.join(root, ".podible", "downloads"),
  );
  const reserve = () =>
    registerAudio(repo, settings, book.id, metainfo(), {
      bookTorrentClient: client,
    });
  return {
    root,
    db,
    repo,
    book,
    settings,
    client,
    reserve,
    async attach() {
      const binding = await reserve();
      const release = repo.bookReleases.create({
        bookId: book.id,
        provider: "fixture",
        title: "A book",
        mediaType: "audio",
        infoHash: binding.info_hash,
        url: "https://fixture.invalid/book",
        status: "downloading",
      });
      repo.bookTorrents.attach(binding.info_hash, release.id);
      return {
        release,
        binding,
        record: client.records.get(binding.info_hash)!,
      };
    },
    async close() {
      db.close();
      await fs.rm(root, { recursive: true, force: true });
    },
  };
}

test("a confirmed book defect blocks advertised and derived aliases, resume and import, not unrelated blank keys", async () => {
  const f = await fixture();
  try {
    const { binding } = await f.attach();
    const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    const torrent = f.repo.reuse.reuseTorrent({ clientId: binding.client_id, nativeId: binding.info_hash })!;
    f.repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Corrupt" }, admin.id);
    expect(f.repo.releaseHealth.isOfferBlocked({ key: "", infoHash: "f".repeat(40) })).toBe(false);
    const request = { bookId: f.book.id, provider: "alias", title: "Other", mediaType: "audio" as const, url: "https://fixture.invalid/alias" };
    f.repo.registrationCache.put({ ...request, key: torrentCacheKeyFor(request), infoHash: binding.info_hash, torrentBytes: metainfo() });
    for (const infoHash of [binding.info_hash.toUpperCase(), null]) {
      await expect(manualSnatch(f.repo, f.settings, { ...request, infoHash }, { bookTorrentClient: f.client }))
        .rejects.toThrow(infoHash ? "no usable release" : "confirmed defective");
      expect(f.client.adds).toEqual([binding.info_hash]);
      expect(f.client.resumes).toEqual([]);
    }
    await expect(f.reserve()).rejects.toThrow("confirmed defective");
    const downloads = bookDownloadClient(forBookDownloadClient(f.repo), f.client);
    const watch = downloadObservation([bookMember(forBookMember(f.repo),binding,()=>{},()=>{},f.client)]);
    watch.record((await watch.read())[0]!,0);
    await expect(watch.resume(0)).rejects.toThrow("confirmed defective");
    await expect(downloads.getImportSource(binding.info_hash)).rejects.toThrow("confirmed defective");
  } finally { await f.close(); }
});

async function acquire(f: Awaited<ReturnType<typeof fixture>>, mode: "manual" | "ordinary" | "explicit" = "manual") {
  const torrentBytes = metainfo();
  const infoHash = infoHashFromTorrentBytes(torrentBytes);
  const part = { provider: "fixture", title: "A book An author English book.mp3", mediaType: "audio" as const,
    url: "https://fixture.invalid/book", infoHash };
  f.repo.registrationCache.put({ ...part, key: torrentCacheKeyFor(part), torrentBytes });
  const search = spyOn(service, "runSearchBatch").mockResolvedValue({ results: [
    { ...part, guid: null, sizeBytes: 10, seeders: 10, leechers: 0, raw: {} }
  ], failures: [] });
  try {
    f.settings.agents.apiKey = "fixture";
    f.repo.settings.updateSettings(f.settings);
    const review = model([{ primaryQuery: "A book An author", alternateQuery: null },
      { selections: [{ parts: [0], audioEdition: "narrated" }], confidence: 1, reason: "Only edition" }]);
    const jobId = mode === "manual"
      ? queueBookSelection(forQueueBookSelection(f.repo), { bookId: f.book.id, mediaType: "audio", parts: [part] }).jobId
      : mode === "explicit" ? queueAudioEditionRequest(forQueueAudioEditionRequest(f.repo), f.book.id, "narrated").jobId!
      : service.admitBookFormats(forBookAdmission(f.repo), f.book.id, ["audio"]).jobId;
    const step = () => operationDispatcher({ db: f.db, getSettings: () => f.settings,
      modelProvider: review.provider, bookTorrentClient: f.client, onLog() {}, downloadNetworkAvailable: async () => true })();
    const id = f.repo.jobs.getJobExecution(jobId)!.run_id;
    expect(await step()).toBe(true);
    expect(f.repo.operations.get(id)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
    const release = f.repo.bookReleases.forBook(f.book.id)[0]!;
    const record = f.client.records.get(infoHash)!;
    const wake = (stalled = false) => {
      if (stalled) {
        const since = Date.now() - 11 * 60_000;
        f.db.run(`UPDATE operations SET state_json=json_set(state_json,
          '$.members[0].saved.progress.startedAt', ?, '$.members[0].saved.progress.progressedAt', ?) WHERE id=?`,
          [since, since, id]);
      }
      expect(f.repo.operations.signalTransfers("torrent:" + infoHash)).toBe(1);
    };
    return { jobId, id, release, record, step, wake };
  } finally { search.mockRestore(); }
}

test.each(["cache", "manifest"])("regular book import after deleting the %s", async missing => {
  const f = await fixture();
  try {
    const { release, record, step, wake } = await acquire(f, "ordinary");
    const hash = release.info_hash;
    const binding = f.repo.bookTorrents.get(hash)!;
    expect(f.repo.bookTorrents.members(binding)).toEqual([{path:"book.mp3", size:10}]);
    await fs.writeFile(record.files[0]!.path, "0123456789");
    Object.assign(record.snapshot, { complete:true, state:"seeding", bytesDone:10 });
    if (missing === "cache") {
      expect(f.db.run("DELETE FROM torrent_cache WHERE info_hash=?", [hash]).changes).toBeGreaterThan(0);
      wake();
      expect(await step()).toBe(true);
      expect(f.repo.bookReleases.get(release.id)?.status).toBe("imported");
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
    } else {
      expect(f.db.query("SELECT 1 FROM torrent_cache WHERE info_hash=? AND torrent_bytes=?").get(hash, metainfo())).not.toBeNull();
      expect(f.db.run("UPDATE lifecycle_transfers SET layout_json=NULL WHERE id=?", [binding.transferId]).changes).toBe(1);
      wake();
      await expect(step()).rejects.toThrow("Missing approved file list");
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(0);
    }
  } finally { await f.close(); }
});

test.each(["ordinary", "explicit", "manual"] as const)("application-owned book transfer survives a stall: %s", async mode => {
  const f = await fixture();
  try {
    const { jobId, id, release, record, step, wake } = await acquire(f, mode);
    wake(true);
    expect(await step()).toBe(true);
    expect(f.repo.operations.get(id)?.status).toBe("waiting");
    expect(f.repo.jobs.listJobsByType("acquire").map(j => j.id)).toEqual([jobId]);
    expect(f.client.controls).toHaveLength(0);
    expect(f.repo.jobs.listJobsByType("import")).toHaveLength(0);
    if (mode === "explicit") return;
    await fs.writeFile(record.files[0]!.path, "0123456789");
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: 10 });
    wake();
    expect(await step()).toBe(true);
    expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(f.repo.jobs.listJobsByType("import")).toHaveLength(0);
    expect(f.repo.bookReleases.get(release.id)?.status).toBe("imported");
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
    expect(f.repo.jobs.listExecutionJobs().every(job => f.repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
  } finally { await f.close(); }
});

test.each(["removed", "client", "root token", "root path", "unchanged"])(
  "book inspection replay checks the original download binding: %s", async change => {
    const f = await fixture();
    const legacy = spyOn(RtorrentClient.prototype, "getImportSource").mockRejectedValue(new Error("Unexpected legacy lookup"));
    try {
      const { jobId, id, record, step, wake } = await acquire(f);
      wake();
      await fs.writeFile(record.files[0]!.path, "0123456789");
      Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: 10 });
      spyOn(f.client, "files").mockRejectedValueOnce(new Error("Interrupted inspection"));
      await expect(step()).rejects.toThrow("Interrupted inspection");
      expect(f.repo.operations.get(id)).toMatchObject({ stage: "inspect", status: "ready" });
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
      if (change === "unchanged") {
        expect(await step()).toBe(true);
        expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
        return;
      }
      if (change === "removed") f.db.exec("DELETE FROM lifecycle_transfer_custody WHERE work_id GLOB 'book:*'");
      if (change === "client") f.db.exec("UPDATE lifecycle_transfers SET client_id='transmission:replacement'");
      if (change === "root token") f.db.run("UPDATE lifecycle_transfers SET root_token=? WHERE registration_id IS NOT NULL", [randomUUID()]);
      if (change === "root path") f.db.exec("UPDATE lifecycle_transfers SET root_path=root_path || '/other' WHERE registration_id IS NOT NULL");
      const inspect = spyOn(f.client, "inspect");
      await expect(step()).rejects.toThrow(/Book transfer changed|binding/i);
      expect(inspect).not.toHaveBeenCalled();
      expect(legacy).not.toHaveBeenCalled();
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
      expect(f.repo.jobs.listJobsByType("acquire").map(j => j.id)).toEqual([jobId]);
      expect(f.repo.operations.get(id)).toMatchObject({ stage: "inspect", status: "ready" });
    } finally { legacy.mockRestore(); await f.close(); }
  });

test("interrupted completion resumes the same verified import without polling the client again", async () => {
  const f = await fixture();
  try {
    const { release, record, step, wake, jobId } = await acquire(f);
    wake();
    await fs.writeFile(record.files[0]!.path, "0123456789");
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: 10 });
    f.db.exec(`CREATE TRIGGER interrupt BEFORE UPDATE ON operations WHEN NEW.kind='acquire' AND NEW.status='done'
      BEGIN SELECT RAISE(ABORT,'interrupted completion'); END`);
    const inspect = spyOn(f.client, "inspect");
    await expect(step()).rejects.toThrow("interrupted completion");
    expect(f.repo.jobs.listJobsByType("import")).toHaveLength(0);
    expect(f.repo.bookReleases.get(release.id)?.status).toBe("imported");
    const asset = f.repo.assets.listAssetsByBook(release.book_id)[0]!;
    inspect.mockClear();
    f.db.exec("DELETE FROM lifecycle_transfer_custody WHERE work_id GLOB 'book:*'");
    f.client.records.clear();
    f.db.exec("DROP TRIGGER interrupt");
    f.db.exec("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
    expect(await step()).toBe(true);
    expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(inspect).not.toHaveBeenCalled();
    expect(f.repo.assets.listAssetsByBook(release.book_id).map(row => row.id)).toEqual([asset.id]);
    expect(f.repo.jobs.listJobsByType("import")).toHaveLength(0);
    expect(f.repo.bookReleases.get(release.id)?.status).toBe("imported");
  } finally { await f.close(); }
});

test("new managed book torrents reserve canonical bytes before add and import without a hardlink copy", async () => {
  const f = await fixture();
  try {
    Object.assign(f.client.capabilities, { canonicalDownloads: true });
    let sealed = 0;
    Object.assign(f.client, { sealDownload: async () => { sealed++; } });
    f.client.beforeAdd = hash => {
      // The asynchronous setup is asserted after add below; the hash itself remains unchanged.
      expect(hash).toHaveLength(40);
    };
    const { release, binding, record } = await f.attach();
    const contentRoot = bookContentRoot(f.root), sourceRoot = path.join(binding.root_path, binding.relative_path);
    const plan = (await readCanonicalDownload(contentRoot, sourceRoot))!;
    const file = record.files[0]!.path;
    expect((await fs.lstat(file)).isSymbolicLink()).toBe(true);
    const canonical = await fs.realpath(file), before = await fs.stat(canonical);
    await fs.writeFile(file, "0123456789");
    record.snapshot.complete = true; record.snapshot.bytesDone = 10; record.snapshot.state = "seeding";
    const downloads = bookDownloadClient(forBookDownloadClient(f.repo), f.client);
    await expect(downloads.getImportSource(binding.info_hash, () => { throw new Error("lost lease"); }))
      .rejects.toThrow("lost lease");
    expect(sealed).toBe(0);
    const source = await downloads.getImportSource(binding.info_hash);
    expect(source.selectedPaths).toEqual([file]); expect(sealed).toBe(1);
    const manifestation = f.repo.assets.addManifestation({ bookId: f.book.id, kind: "audio" });
    const { importReleaseFromPath } = await import("../../src/library/importer");
    const imported = await importReleaseFromPath(publication(f.repo,release,f.root), release, source.basePath!, f.root, { selectedPaths: source.selectedPaths, manifestationId: manifestation.id });
    expect(imported.linkedFiles).toEqual([canonical]);
    expect((await fs.stat(canonical)).ino).toBe(before.ino);
    expect((await fs.stat(canonical)).nlink).toBe(1);
    expect(plan.files[0]!.relativePath).toBe(path.relative(contentRoot, canonical));
    expect((await f.reserve()).info_hash).toBe(binding.info_hash);
    expect(f.client.adds).toHaveLength(1);
  } finally { await f.close(); }
});

test("books share the durable private engine identity without adopting movie ownership", async () => {
  const f = await fixture();
  const originalFetch = globalThis.fetch;
  try {
    const directory = path.join(f.root, "engine");
    const identity = prepareTransmission(directory);
    const movie = managedTransmission(path.join(f.root, "movies"), directory);
    const books = managedBookTransmission(
      path.join(f.root, ".podible", "downloads"),
      directory,
    );
    expect(books.id).toBe(movie.id);
    expect(books.id).toBe("transmission:" + identity.id);
    const ref = { clientId: books.id, nativeId: "a".repeat(40) };
    globalThis.fetch = (async () =>
      Response.json({
        result: "success",
        arguments: {
          torrents: [
            {
              hashString: ref.nativeId,
              labels: ["Podible Movies"],
              downloadDir: path.join(f.root, "movies", "downloads", "existing"),
              status: 6,
              leftUntilDone: 0,
              sizeWhenDone: 10,
              rateDownload: 0,
              error: 0,
              errorString: "",
              files: [],
            },
          ],
        },
      })) as unknown as typeof fetch;
    await expect(books.inspect(ref)).rejects.toThrow("unmanaged torrent");
    expect((await movie.inspect(ref)).state).toBe("seeding");
  } finally {
    globalThis.fetch = originalFetch;
    await f.close();
  }
});

test("resuming a durable intent keeps its original root despite settings changes", async () => {
  const f = await fixture();
  try {
    const first = await f.reserve();
    const second = await registerAudio(
      f.repo,
      { ...f.settings, libraryRoot: path.join(f.root, "changed") },
      f.book.id,
      metainfo(),
      { bookTorrentClient: f.client },
    );
    expect(second).toEqual(first);
    expect(f.client.adds).toHaveLength(1);
    expect(await fs.stat(first.root_path)).toBeTruthy();
    expect(
      await fs.stat(path.join(f.root, "changed")).catch(() => null),
    ).toBeNull();
  } finally {
    await f.close();
  }
});

test("ownership rejects cross-book or changed-client retries before touching the engine", async () => {
  const f = await fixture();
  try {
    await f.reserve();
    const other = f.repo.catalog.createBook({
      title: "Different book",
      author: "Other",
    });
    await expect(
      registerAudio(f.repo, f.settings, other.id, metainfo(), {
        bookTorrentClient: f.client,
      }),
    ).rejects.toThrow("already belongs");
    const replacement = new MockBookTorrentClient(
      f.client.root,
      "transmission:replacement",
    );
    await expect(
      registerAudio(f.repo, f.settings, f.book.id, metainfo(), {
        bookTorrentClient: replacement,
      }),
    ).rejects.toThrow("another client");
    expect(replacement.adds).toHaveLength(0);
    expect(f.client.adds).toHaveLength(1);
    expect(f.client.controls).toHaveLength(0);
  } finally {
    await f.close();
  }
});

test("book deletion retains an ownership tombstone and never removes a seeding torrent", async () => {
  const f = await fixture();
  try {
    const { release, binding, record } = await f.attach();
    record.snapshot.complete = true;
    record.snapshot.state = "seeding";
    expect(f.repo.catalog.deleteBook(f.book.id)).toBe(true);
    expect(f.repo.bookReleases.get(release.id)).toBeNull();
    expect(f.repo.bookTorrents.get(binding.info_hash)).toMatchObject({
      book_id: f.book.id,
      releaseIds: [],
    });
    expect(record.snapshot.state).toBe("seeding");
    expect(f.client.controls).toHaveLength(0);
    await expect(
      bookDownloadClient(forBookDownloadClient(f.repo), f.client).inspect(
        binding.info_hash,
      ),
    ).rejects.toThrow("binding");
  } finally {
    await f.close();
  }
});

test("unsafe metainfo and symlinked roots are rejected before an external add", async () => {
  const f = await fixture();
  try {
    await expect(
      registerAudio(
        f.repo,
        f.settings,
        f.book.id,
        metainfo("../escape.mp3"),
        { bookTorrentClient: f.client },
      ),
    ).rejects.toThrow("Unsafe metainfo");
    const outside = path.join(f.root, "outside");
    await fs.mkdir(outside);
    await fs.symlink(outside, path.join(f.root, ".podible"));
    await expect(f.reserve()).rejects.toThrow("Unsafe managed");
    expect(f.client.adds).toHaveLength(0);
  } finally {
    await f.close();
  }
});

for (const lost of [false,true]) test("reassignment requires proven detachment (lost link: "+lost+")", async () => {
  const f = await fixture();
  try {
    const {binding} = await f.attach();
    if (lost) expect(f.db.run("DELETE FROM lifecycle_acquisition_transfers").changes).toBe(1);
    f.repo.catalog.deleteBook(f.book.id);
    const replacement = f.repo.catalog.createBook({title:"Replacement",author:"Fixture"});
    const reclaim = () => f.repo.bookTorrents.reclaimOrphan(binding,replacement.id);
    if (lost) expect(reclaim).toThrow("ownership changed");
    else expect(reclaim().book_id).toBe(replacement.id);
    expect(f.client.controls).toEqual([]);
  } finally { await f.close(); }
});

test("delete and re-add reclaims only an orphaned owned torrent without another add", async () => {
  const f = await fixture();
  try {
    const { binding, record } = await f.attach();
    Object.assign(record.snapshot, {
      complete: true,
      state: "seeding",
      bytesDone: 10,
    });
    await fs.writeFile(record.files[0]!.path, "ID3fixture");
    f.repo.catalog.deleteBook(f.book.id);
    const book = f.repo.catalog.createBook({
      title: f.book.title,
      author: f.book.author,
    });
    expect(book.id).not.toBe(f.book.id);
    const reclaimed = await registerAudio(
      f.repo,
      f.settings,
      book.id,
      metainfo(),
      { bookTorrentClient: f.client },
    );
    expect(reclaimed).toMatchObject({
      info_hash: binding.info_hash,
      book_id: book.id,
      releaseIds: [],
      client_id: binding.client_id,
      root_path: binding.root_path,
      root_token: binding.root_token,
    });
    expect(f.client.adds).toHaveLength(1);
    expect(f.client.controls).toHaveLength(0);
    expect(await fs.readFile(record.files[0]!.path, "utf8")).toBe("ID3fixture");
    expect(record.snapshot.state).toBe("seeding");
    const release = f.repo.bookReleases.create({
      bookId: book.id,
      provider: "fixture",
      title: "A book",
      mediaType: "audio",
      infoHash: binding.info_hash,
      url: "https://fixture.invalid/readded",
      status: "downloading",
    });
    f.repo.bookTorrents.attach(binding.info_hash, release.id);
    expect(
      (
        await bookDownloadClient(forBookDownloadClient(f.repo), f.client).inspect(
          binding.info_hash,
        )
      ).complete,
    ).toBe(true);
  } finally {
    await f.close();
  }
});

test("orphan reclamation refuses a missing torrent and does not create a replacement", async () => {
  const f = await fixture();
  try {
    const { binding } = await f.attach();
    f.repo.catalog.deleteBook(f.book.id);
    const book = f.repo.catalog.createBook({ title: "Readded", author: "Same" });
    f.client.records.clear();
    await expect(
      registerAudio(f.repo, f.settings, book.id, metainfo(), {
        bookTorrentClient: f.client,
      }),
    ).rejects.toThrow(TorrentNotFoundError);
    expect(f.repo.bookTorrents.get(binding.info_hash)?.book_id).toBe(f.book.id);
    expect(f.client.adds).toHaveLength(1);
  } finally {
    await f.close();
  }
});

test("execution fencing prevents both initial adds and retry-side resume effects", async () => {
  const f = await fixture();
  try {
    await expect(
      registerAudio(f.repo, f.settings, f.book.id, metainfo(), {
        bookTorrentClient: f.client,
        assertActive() {
          throw new Error("Execution revoked");
        },
      }),
    ).rejects.toThrow("Execution revoked");
    expect(f.client.adds).toHaveLength(0);
    const binding = await f.reserve();
    const resumes = f.client.resumes.length;
    await expect(
      registerAudio(f.repo, f.settings, f.book.id, metainfo(), {
        bookTorrentClient: f.client,
        assertActive() {
          throw new Error("Execution revoked");
        },
      }),
    ).rejects.toThrow("Execution revoked");
    expect(f.client.resumes).toHaveLength(resumes);
    expect(f.repo.bookTorrents.get(binding.info_hash)).toEqual(binding);
  } finally {
    await f.close();
  }
});

test("unmarked nonempty download roots are not adopted or changed", async () => {
  const f = await fixture();
  try {
    await fs.mkdir(f.client.root, { recursive: true });
    const foreign = path.join(f.client.root, "foreign.mp3");
    await fs.writeFile(foreign, "must survive");
    await expect(f.reserve()).rejects.toThrow("no ownership marker");
    expect(await fs.readFile(foreign, "utf8")).toBe("must survive");
    expect(await fs.readdir(f.client.root)).toEqual(["foreign.mp3"]);
    expect(f.client.adds).toHaveLength(0);
  } finally {
    await f.close();
  }
});

test("a persisted intent refuses a replacement root or unowned torrent directory", async () => {
  const f = await fixture();
  try {
    const binding = await f.reserve();
    const directory = path.join(binding.root_path, binding.relative_path);
    const marker = path.join(directory, ".podible-book-torrent.json");
    await fs.rm(marker);
    const foreign = path.join(directory, "foreign.mp3");
    await fs.writeFile(foreign, "preserve me");
    await expect(f.reserve()).rejects.toThrow("nonempty and unowned");
    expect(await fs.readFile(foreign, "utf8")).toBe("preserve me");
    await fs.rename(binding.root_path, binding.root_path + "-original");
    await fs.mkdir(binding.root_path);
    await expect(f.reserve()).rejects.toThrow("root identity changed");
    expect(await fs.readdir(binding.root_path)).toHaveLength(0);
    expect(f.client.adds).toHaveLength(1);
  } finally {
    await f.close();
  }
});

test("retries reject symlinks before resuming an owned torrent", async () => {
  const f = await fixture();
  try {
    await f.reserve();
    const record = [...f.client.records.values()][0]!;
    const outside = path.join(f.root, "outside.mp3");
    await fs.writeFile(outside, "do not overwrite");
    await fs.symlink(outside, record.files[0]!.path);
    const resumes = f.client.resumes.length;
    await expect(f.reserve()).rejects.toThrow(
      "Unsafe managed book download file",
    );
    expect(f.client.resumes).toHaveLength(resumes);
    expect(await fs.readFile(outside, "utf8")).toBe("do not overwrite");
  } finally {
    await f.close();
  }
});

test("managed progress remains backend aware and checking is not import-ready", async () => {
  const f = await fixture();
  try {
    const { binding, record } = await f.attach();
    Object.assign(record.snapshot, { bytesDone: 4, downloadBytesPerSecond: 2 });
    const downloads = bookDownloadClient(forBookDownloadClient(f.repo), f.client);
    expect(await downloads.inspect(binding.info_hash)).toMatchObject({
      bytesDone: 4,
      sizeBytes: 10,
      downloadBytesPerSecond: 2,
      complete: false,
    });
    Object.assign(record.snapshot, {
      state: "checking",
      complete: true,
      bytesDone: 10,
    });
    expect((await downloads.inspect(binding.info_hash)).state).toBe("checking");
    await expect(downloads.getImportSource(binding.info_hash)).rejects.toThrow(
      "not complete",
    );
  } finally {
    await f.close();
  }
});

test("import sources are resolved from owned files and reject outside paths and symlinks", async () => {
  const f = await fixture();
  try {
    const { binding, record } = await f.attach();
    Object.assign(record.snapshot, {
      state: "seeding",
      complete: true,
      bytesDone: 10,
    });
    const file = record.files[0]!.path;
    await fs.writeFile(file, "ID3fixture");
    const downloads = bookDownloadClient(forBookDownloadClient(f.repo), f.client);
    expect(await downloads.getImportSource(binding.info_hash)).toEqual({
      basePath: path.dirname(file),
      selectedPaths: [file],
    });
    const outside = path.join(f.root, "outside.mp3");
    await fs.writeFile(outside, "unowned");
    record.files[0]!.path = outside;
    await expect(downloads.getImportSource(binding.info_hash)).rejects.toThrow(
      "escaped",
    );
    record.files[0]!.path = file;
    await fs.rm(file);
    await fs.symlink(outside, file);
    await expect(downloads.getImportSource(binding.info_hash)).rejects.toThrow(
      "escaped",
    );
    expect(f.client.controls).toHaveLength(0);
  } finally {
    await f.close();
  }
});

test("a missing binding never redirects the worker to another torrent client", async () => {
  const f = await fixture();
  const hash = "b".repeat(40);
  const source = {
    basePath: "/legacy/book",
    selectedPaths: ["/legacy/book/chapter.mp3"],
  };
  const legacy = spyOn(
    RtorrentClient.prototype,
    "getImportSource",
  ).mockResolvedValue(source);
  try {
    f.repo.bookReleases.create({
      bookId: f.book.id,
      provider: "old",
      title: "Legacy",
      mediaType: "audio",
      infoHash: hash,
      url: "https://fixture.invalid/legacy",
      status: "downloaded",
    });
    const client=bookDownloadClient(forBookDownloadClient(f.repo),f.client);
    await expect(client.getImportSource(hash)).rejects.toThrow("binding");
    await expect(client.inspect(hash)).rejects.toThrow("binding");
    expect(legacy).not.toHaveBeenCalled();
    expect(f.repo.bookTorrents.get(hash)).toBeNull();
    expect(f.client.adds).toHaveLength(0);
  } finally {
    legacy.mockRestore();
    await f.close();
  }
});

test("managed progress reaches both download and library views", async () => {
  const f = await fixture();
  try {
    const { jobId, record } = await acquire(f);
    Object.assign(record.snapshot, {
      state: "downloading",
      bytesDone: 4,
      downloadBytesPerSecond: 2,
    });
    const client = bookDownloadClient(forBookDownloadClient(f.repo), f.client);
    const download = await enrichDownload(f.repo.downloads.getDownload(jobId)!, hash => client.inspect(hash));
    expect(download.downloadProgress).toMatchObject({
      bytesDone: 4,
      sizeBytes: 10,
      leftBytes: 6,
      fraction: 0.4,
      percent: 40,
    });
    const book = f.repo.catalog.getBook(f.book.id)!;
    const enriched = await enrichLibraryBookProgress(book, id => readBookTransfers(forReadBookTransfers(f.repo), id, () => client));
    expect(enriched.fullPseudoProgress).toBeGreaterThan(
      book.fullPseudoProgress,
    );
  } finally {
    await f.close();
  }
});

test("managed books subscribe before inspecting and confirm completion before one import", async () => {
  const f = await fixture();
  const events = path.join(f.root, "events");
  const { jobId, release, record } = await acquire(f);
  record.snapshot.message = "Tracker temporarily unavailable";
  const runtime = await testWorker({
    db: f.repo.db, getSettings: () => f.settings, bookTorrentClient: f.client, onLog() {},
  }, { torrentCompletionDirectory: events });
  try {
    const inspect = f.client.inspect.bind(f.client);
    let subscribed = false;
    f.client.inspect = async ref => {
      if (!record.snapshot.complete) {
        const current = f.repo.operations.get(f.repo.jobs.getJobExecution(jobId)!.run_id);
        subscribed = current?.stage === "observe-transfer" && !!current.state_json?.includes(ref.nativeId);
      }
      return inspect(ref);
    };
    await runtime.reconcile();
    const runId = f.repo.jobs.getJobExecution(jobId)!.run_id;
    const until = async (ready: () => boolean) => {
      const deadline = Date.now() + 4000;
      while (!ready()) {
        if (Date.now() > deadline) throw new Error("Book completion timed out: " + JSON.stringify(f.repo.operations.get(runId)));
        await Bun.sleep(10);
      }
    };
    const waiting = (slot: number) => {
      const run = f.repo.operations.get(runId);
      return run?.status === "waiting" && run.wake_seq >= slot;
    };
    await until(() => waiting(1));
    expect(subscribed).toBe(true);
    await fs.writeFile(path.join(events, release.info_hash + ".early.done"), "");
    await until(() => waiting(2));
    expect(f.repo.jobs.listJobsByType("acquire").map(j => j.id)).toEqual([jobId]);
    expect(f.repo.jobs.listJobsByType("import")).toHaveLength(0);
    await fs.writeFile(record.files[0]!.path, "0123456789");
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: 10 });
    await fs.writeFile(path.join(events, release.info_hash + ".final.done"), "");
    await until(() => f.repo.jobs.getJobStatus(jobId) === "succeeded");
    expect(f.repo.jobs.listJobsByType("import")).toHaveLength(0);
    expect(f.repo.bookReleases.get(release.id)?.status).toBe("imported");
    expect(waiting(2)).toBe(false);
  } finally { await runtime.stop(); await f.close(); }
}, 15_000);

test("book recovery rechecks client state rather than trusting a saved stall", async () => {
  const f = await fixture();
  try {
    const { jobId, record, step, wake } = await acquire(f);
    wake(true);
    const inspect = spyOn(f.client,"inspect");
    Object.assign(record.snapshot,{bytesDone:5,complete:false,state:"downloading"});
    expect(await step()).toBe(true);
    expect(f.repo.operations.get(f.repo.jobs.getJobExecution(jobId)!.run_id)).toMatchObject({ status: "waiting", failures: 0 });
    expect(inspect).toHaveBeenCalled();
    expect(f.repo.jobs.listJobsByType("acquire").map(j => j.id)).toEqual([jobId]);
    expect(f.client.controls).toHaveLength(0);
  } finally { await f.close(); }
});

for (const demand of ["library", "withdrawn", "shared", "renewed", "tracker warning"] as const)
test(`stalled private downloads without alternatives stay active and never stop or delete the original: ${demand}`, async () => {
  const f = await fixture();
  try {
    const { jobId, record, release, step, wake } = await acquire(f);
    if (demand === "tracker warning") record.snapshot.message = "tracker status: torrent no longer registered";
    else if (demand !== "library") {
      const reader = f.repo.identity.upsertUser({provider:"local",providerUserId:"1",username:"Reader"});
      f.repo.catalog.recordRequest(f.book.id,reader.id);
      if (demand === "shared") {
        const other = f.repo.identity.upsertUser({provider:"local",providerUserId:"2",username:"Other"});
        f.repo.catalog.recordRequest(f.book.id,other.id);
      }
      expect(f.repo.catalog.withdrawRequest(f.book.id,reader.id)).toBe(true);
      if (demand === "renewed") f.repo.catalog.recordRequest(f.book.id,reader.id);
    }
    wake(true);
    expect(await step()).toBe(true);
    expect(f.repo.bookReleases.get(release.id)?.status).toBe("downloading");
    expect(f.repo.operations.get(f.repo.jobs.getJobExecution(jobId)!.run_id)?.status).toBe("waiting");
    expect(f.repo.jobs.listJobsByType("acquire").map(j => j.id)).toEqual([jobId]);
    expect(f.client.controls).toHaveLength(0);
    expect(record.snapshot.state).toBe("downloading");
  } finally {
    await f.close();
  }
});

test("managed reimport ignores stale payload paths and hardlinks only current owned files", async () => {
  const f = await fixture();
  try {
    const { release, record } = await f.attach();
    Object.assign(record.snapshot, {
      complete: true,
      state: "seeding",
      bytesDone: 10,
    });
    const source = record.files[0]!.path;
    await fs.writeFile(source, "ID3fixture");
    const wrong = path.join(f.root, "wrong.mp3");
    await fs.writeFile(wrong, "wrong book");
    const job = f.repo.jobs.createJob({
      type: "import",
      releaseId: release.id,
      bookId: f.book.id,
      payload: { basePath: wrong, selectedPaths: [wrong] },
    });
    await processImportJob(
      {
        db: f.repo.db,
        getSettings: () => f.settings,
        bookTorrentClient: f.client,
        onLog() {},
      },
      job,
    );
    expect(f.repo.bookReleases.get(release.id)?.status).toBe("imported");
    const asset = f.repo.assets.listAssetsByBook(f.book.id)[0]!;
    const file = f.repo.assets.getAssetFiles(asset.id)[0]!;
    expect(file.source_path).toBe(source);
    expect((await fs.stat(file.path)).ino).toBe((await fs.stat(source)).ino);
    expect(record.snapshot.state).toBe("seeding");
    expect(f.client.controls).toHaveLength(0);
  } finally {
    await f.close();
  }
});
