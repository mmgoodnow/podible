import { forBookDownloadClient, forBookMember } from "../fixtures/inputs";
import { publication } from "../fixtures/book-publication";
import { downloadObservation } from "../../src/media/download-observation";
import { bookMember, validateDirectory, validateDownloadTree } from "../../src/media/book-torrents";
import { inspectMetainfo } from "../../src/media/metainfo";
import { transferAction } from "../fixtures/transfer-action";
import { expect, spyOn, test } from "bun:test";
import bencode from "bencode";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { randomUUID } from "node:crypto";
import { defaultSettings } from "@podible/application/settings";
import { RtorrentClient } from "../../src/rtorrent";
import {
  bookDownloadClient,
} from "../../src/media/book-torrents";
import { storedBookTorrent } from "../fixtures/book-transfer";
import {
  managedBookTransmission,
  managedTransmission,
  prepareTransmission,
} from "../../src/media/managed-transmission";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { bookContentRoot } from "../../src/library/book-storage";
import { readCanonicalDownload } from "../../src/media/canonical-download";

const metainfo = (name = "book.mp3") =>
  bencode.encode({
    info: {
      name,
      length: 10,
      "piece length": 16384,
      pieces: Buffer.from("12345678901234567890"),
    },
  });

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
  const reserve = () => storedBookTorrent(repo, root, book.id, metainfo(), client);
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

test("a confirmed book defect blocks hash aliases, resume and import, not unrelated blank keys", async () => {
  const f = await fixture();
  try {
    const { binding } = await f.attach();
    const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    const torrent = f.repo.reuse.reuseTorrent({ clientId: binding.client_id, nativeId: binding.info_hash })!;
    f.repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Corrupt" }, admin.id);
    expect(f.repo.releaseHealth.isOfferBlocked({ key: "", infoHash: "f".repeat(40) })).toBe(false);
    expect(f.repo.releaseHealth.isOfferBlocked({key:"",infoHash:binding.info_hash.toUpperCase()})).toBe(true);
    expect(() => f.repo.releaseHealth.assertEligible("",binding.info_hash)).toThrow("confirmed defective");
    const downloads = bookDownloadClient(forBookDownloadClient(f.repo), f.client);
    const watch = downloadObservation([bookMember(forBookMember(f.repo),binding,()=>{},()=>{},f.client)]);
    watch.record((await watch.read())[0]!,0);
    await expect(watch.resume(0)).rejects.toThrow("confirmed defective");
    await expect(downloads.getImportSource(binding.info_hash)).rejects.toThrow("confirmed defective");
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
    expect(f.repo.bookTorrents.get(binding.info_hash)?.registrationId).toBe(binding.registrationId);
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
    const { binding:first } = await f.attach();
    f.repo.settings.ensureSettings();
    f.repo.settings.updateSettings({ ...f.settings, libraryRoot: path.join(f.root, "changed") });
    const second = f.repo.bookTorrents.get(first.info_hash)!;
    expect(second).toMatchObject({registrationId:first.registrationId,root_path:first.root_path,root_token:first.root_token});
    expect(await validateDirectory(second)).toBe(path.join(first.root_path,first.info_hash));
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
    const first = await f.reserve();
    const retry = (bookId:number, clientId:string) => f.repo.bookTorrents.reserve({
      bookId,clientId,infoHash:first.info_hash,rootPath:first.root_path,rootToken:first.root_token,
      layout:f.repo.bookTorrents.layout(first),
    });
    const other = f.repo.catalog.createBook({ title: "Different book", author: "Other" });
    expect(() => retry(other.id,f.client.id)).toThrow("already belongs");
    const replacement = new MockBookTorrentClient(f.client.root,"transmission:replacement");
    expect(() => retry(f.book.id,replacement.id)).toThrow("another client");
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
    expect(() => inspectMetainfo(metainfo("../escape.mp3"))).toThrow("Unsafe metainfo");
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
    const owned = await f.client.inspect(record.snapshot.ref);
    expect(owned.location).toEqual({rootId:binding.root_id,relativePath:binding.relative_path});
    const reclaimed = f.repo.bookTorrents.reclaimOrphan(binding,book.id);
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

test("a missing orphan is observed as absent without changing ownership or adding a replacement", async () => {
  const f = await fixture();
  try {
    const { binding } = await f.attach();
    f.repo.catalog.deleteBook(f.book.id);
    f.client.records.clear();
    const member = bookMember(forBookMember(f.repo),binding,()=>{},()=>{},f.client);
    expect(await downloadObservation([member]).read()).toEqual([null]);
    expect(f.repo.bookTorrents.get(binding.info_hash)?.book_id).toBe(f.book.id);
    expect(f.client.adds).toHaveLength(1);
  } finally {
    await f.close();
  }
});

test("execution fencing prevents both initial adds and retry-side resume effects", async () => {
  await using f = await transferAction();
  const revoked = () => { throw Error("Execution revoked"); };
  f.host.check = revoked;
  await expect(f.send()).rejects.toThrow("Execution revoked");
  expect(f.client.adds).toEqual([]);
  f.host.check = () => {};
  f.client.failAddReplyOnce = true;
  await expect(f.send()).rejects.toThrow("Lost add acknowledgment");
  f.lost();
  f.host.check = revoked;
  await expect(f.feed.reply()).rejects.toThrow("Execution revoked");
  expect(f.client.adds).toEqual([f.ref.nativeId]);
  expect(f.client.resumes).toEqual([]);
  expect(f.feed.session().state.transfers).toEqual([]);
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
    await expect(validateDirectory(binding,true)).rejects.toThrow("nonempty and unowned");
    expect(await fs.readFile(foreign, "utf8")).toBe("preserve me");
    await fs.rename(binding.root_path, binding.root_path + "-original");
    await fs.mkdir(binding.root_path);
    await expect(validateDirectory(binding)).rejects.toThrow("root identity changed");
    expect(await fs.readdir(binding.root_path)).toHaveLength(0);
    expect(f.client.adds).toHaveLength(1);
  } finally {
    await f.close();
  }
});

test("retries reject symlinks before resuming an owned torrent", async () => {
  const f = await fixture();
  try {
    const binding = await f.reserve();
    const record = [...f.client.records.values()][0]!;
    const outside = path.join(f.root, "outside.mp3");
    await fs.writeFile(outside, "do not overwrite");
    await fs.symlink(outside, record.files[0]!.path);
    const resumes = f.client.resumes.length;
    await expect(validateDownloadTree(await validateDirectory(binding),inspectMetainfo(metainfo()),bookContentRoot(f.root))).rejects.toThrow(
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
