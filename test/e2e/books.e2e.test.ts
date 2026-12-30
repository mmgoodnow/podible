import { mkdtemp, mkdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

import { describe, expect, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import JSZip from "jszip";

import { initializeApplication } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores, type TestStores } from "../fixtures/stores";
import { hashSessionToken } from "../../src/auth";
import { defaultSettings } from "@podible/application/settings";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { runWorker } from "../../src/worker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { transferPorts } from "../fixtures/transfer-ports";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { startMockTorznab } from "../mocks/torznab";
import { bookTorrentMetainfo, silentMp3 } from "../mocks/book-torrent";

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

async function eventually<T>(fn: () => T | Promise<T>, predicate: (value: T) => boolean, label: string): Promise<T> {
  const started = Date.now();
  for (;;) {
    const value = await fn();
    if (predicate(value)) return value;
    if (Date.now() - started > 15_000) {
      throw new Error(`Timed out waiting for ${label}`);
    }
    await sleep(100);
  }
}

function createBrowserSessionCookie(repo: TestStores, username = "admin", isAdmin = true): string {
  const user = repo.identity.upsertUser({
    provider: "plex",
    providerUserId: `plex-${username}`,
    username,
    displayName: username,
    isAdmin
  });
  const token = `${username}-session-token`;
  repo.identity.createSession(user.id, hashSessionToken(token), new Date(Date.now() + 60_000).toISOString());
  return `podible_session=${token}`;
}

async function rpc(
  fetchHandler: (request: Request) => Promise<Response>,
  method: string,
  params: unknown,
  id = 1,
  headers: Record<string, string> = {}
) {
  const response = await fetchHandler(
    new Request("http://localhost/rpc", {
      method: "POST",
      headers: { "Content-Type": "application/json", ...headers },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id,
        method,
        params
      })
    })
  );
  expect(response.status).toBe(200);
  return (await response.json()) as any;
}

describe("books e2e", () => {
  test("audio and ebook flows including completion signals and reconcile", async () => {
    const tempRoot = await realpath(await mkdtemp(path.join(os.tmpdir(), "books-e2e-")));
    const downloadAudio = path.join(tempRoot, "downloads-audio");
    const downloadEbook = path.join(tempRoot, "downloads-ebook");
    const downloadRecon = path.join(tempRoot, "downloads-reconcile");
    const libraryRoot = path.join(tempRoot, "library");

    await mkdir(downloadAudio, { recursive: true });
    await mkdir(downloadEbook, { recursive: true });
    await mkdir(downloadRecon, { recursive: true });
    await mkdir(libraryRoot, { recursive: true });

    const audioFile = path.join(downloadAudio, "Dune.mp3");
    const ebookFile = path.join(downloadEbook, "Dune.epub");
    const reconcileFile = path.join(downloadRecon, "Dune 2.epub");
    await writeFile(audioFile, silentMp3());
    await createMinimalEpub(ebookFile);
    await createMinimalEpub(reconcileFile);

    const audioBytes = await readFile(audioFile);
    const ebookBytes = await readFile(ebookFile);
    const audioTorrent = bookTorrentMetainfo("Dune.mp3", audioBytes);
    const ebookTorrent = bookTorrentMetainfo("Dune.epub", ebookBytes);
    const reconcileTorrent = bookTorrentMetainfo("Dune 2.epub", await readFile(reconcileFile));

    const audioHash = infoHashFromTorrentBytes(audioTorrent);
    const ebookHash = infoHashFromTorrentBytes(ebookTorrent);
    const reconcileHash = infoHashFromTorrentBytes(reconcileTorrent);

    const torznab = startMockTorznab({
      results: [
        { title: "Dune MP3", torrentId: "audio", size: audioBytes.length, infoHash: audioHash },
        { title: "Dune EPUB", torrentId: "ebook", size: ebookBytes.length, infoHash: ebookHash }
      ],
      torrents: {
        audio: audioTorrent,
        ebook: ebookTorrent,
        reconcile: reconcileTorrent
      }
    });

    const bookTorrentClient = new MockBookTorrentClient(path.join(libraryRoot,".podible","downloads"));
    using ports = transferPorts(bookTorrentClient);
    using adds = spyOn(bookTorrentClient,"ensureAdded");
    async function finish(hash:string, bytes:Buffer) {
      const {files,snapshot,location}=bookTorrentClient.records.get(hash)!;
      expect(location.rootId).toBe("books");
      expect(files).toHaveLength(1);
      expect(files[0]!.path).toStartWith(path.join(bookTorrentClient.root,location.relativePath)+path.sep);
      expect(snapshot.sizeBytes).toBe(bytes.length);
      await writeFile(files[0]!.path,bytes);
      Object.assign(snapshot,{state:"seeding",complete:true,bytesDone:bytes.length});
    }

    const db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const settings = defaultSettings({
      auth: { mode: "plex" },
      torznab: [
        {
          name: "mock",
          baseUrl: torznab.baseUrl,
          categories: { audio: "audio", ebook: "book" }
        }
      ],
      libraryRoot,
      polling: { rtorrentMs: 50 }
    });
    settings.retention.minimumFreeBytes = 1024 ** 2;
    repo.settings.updateSettings(settings);

    const fetchHandler = createPodibleFetchHandler(repo.db, Date.now(), null, { bookTorrentClient });
    const adminCookie = createBrowserSessionCookie(repo);

    let stopWorker = false;
    const context = {
      db: repo.db,
      getSettings: () => repo.settings.ensureSettings(),
      downloadNetworkAvailable: async () => true,
      shouldStop: () => stopWorker,
    };
    let worker: ReturnType<typeof runWorker> | undefined;

    try {
      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });

      const audioSearch = await rpc(fetchHandler, "search.run", { query: "Dune Frank Herbert", media: "audio" }, 1, {
        cookie: adminCookie
      });
      const ebookSearch = await rpc(fetchHandler, "search.run", { query: "Dune Frank Herbert", media: "ebook" }, 11, {
        cookie: adminCookie
      });
      const audioResult = audioSearch.result.results.find((row: any) => row.title === "Dune MP3");
      const ebookResult = ebookSearch.result.results.find((row: any) => row.title === "Dune EPUB");
      expect(audioResult).toBeTruthy();
      expect(ebookResult).toBeTruthy();

      const audioParams = {
        bookId: book.id,
        provider: audioResult.provider,
        title: audioResult.title,
        mediaType: "audio",
        url: audioResult.url,
        infoHash: audioResult.infoHash,
        sizeBytes: audioResult.sizeBytes,
      };
      const snatchAudio = await rpc(fetchHandler, "snatch.create", audioParams, 2, { cookie: adminCookie });
      expect(snatchAudio.result).toEqual({ acquisitionId: expect.any(String), idempotent: false, parts: 1 });
      const snatchAgainJson = await rpc(fetchHandler, "snatch.create", audioParams, 3, { cookie: adminCookie });
      expect(snatchAgainJson.result).toEqual({ ...snatchAudio.result, idempotent: true });

      const snatchEbook = await rpc(
        fetchHandler,
        "snatch.create",
        {
          bookId: book.id,
          provider: ebookResult.provider,
          title: ebookResult.title,
          mediaType: "ebook",
          url: ebookResult.url,
          infoHash: ebookResult.infoHash,
          sizeBytes: ebookResult.sizeBytes
        },
        4,
        {
          cookie: adminCookie
        }
      );
      expect(snatchEbook.result).toEqual({ acquisitionId: expect.any(String), idempotent: false, parts: 1 });
      expect(snatchEbook.result.acquisitionId).not.toBe(snatchAudio.result.acquisitionId);
      for (const { result } of [snatchAudio, snatchEbook]) {
        expect(repo.operations.get("acquisition:"+result.acquisitionId)).toMatchObject({ kind: "acquisition", status: "ready" });
      }
      expect(bookTorrentClient.adds).toEqual([]);
      expect(bookTorrentClient.resumes).toEqual([]);
      expect(await operationDispatcher(context)()).toBe(true);
      worker = runWorker(context, {});

      // Materialize client bytes only after add and resume. A completion
      // hint wakes the actual subscriber for each registration.
      await eventually(() => bookTorrentClient.resumes, hashes => hashes.length >= 2, "both transfer starts");
      expect([...bookTorrentClient.resumes].sort()).toEqual([audioHash, ebookHash].sort());
      await finish(audioHash,audioBytes);
      await finish(ebookHash,ebookBytes);
      for (const hash of [audioHash, ebookHash])
        expect(repo.operations.signalTransfers("torrent:" + hash)).toBe(1);

      const isEbookMime = (mime: string) => mime === "application/epub+zip" || mime === "application/pdf";
      // Asset rows are committed before the edition is available to readers.
      const published = await eventually(
        () => repo.assets.editions(book.id),
        ({ audio, ebookAsset }) => !!audio && !!ebookAsset,
        "published audio and ebook"
      );

      const replay = await rpc(fetchHandler, "snatch.create", audioParams, 12, { cookie: adminCookie });
      expect(replay.result).toEqual(snatchAgainJson.result);
      expect(adds).toHaveBeenCalledTimes(2);
      expect([...bookTorrentClient.adds].sort()).toEqual([audioHash, ebookHash].sort());
      expect(published.audio!.containers[0]!.source_release_id).toBe(repo.bookReleases.forBook(book.id).find(row => row.info_hash === audioHash)!.id);
      expect([...bookTorrentClient.resumes].sort()).toEqual([audioHash, ebookHash].sort());
      expect(repo.assets.listManifestationsByBook(book.id).filter(row => row.kind === "audio")).toHaveLength(1);
      expect(published.ebookAsset!.source_release_id).toBe(repo.bookReleases.forBook(book.id).find(row => row.info_hash === ebookHash)!.id);

      const assetsRes = await fetchHandler(
        new Request(`http://localhost/assets?bookId=${book.id}`, {
          headers: { cookie: adminCookie }
        })
      );
      expect(assetsRes.status).toBe(200);
      const assetsJson = (await assetsRes.json()) as any;
      const audioAsset = assetsJson.assets.find((asset: any) => !isEbookMime(asset.mime));
      const ebookAsset = assetsJson.assets.find((asset: any) => isEbookMime(asset.mime));
      expect(audioAsset).toBeTruthy();
      expect(ebookAsset).toBeTruthy();
      expect(audioAsset.manifestation_id).toBe(published.audio!.manifestation.id);
      expect(ebookAsset.id).toBe(published.ebookAsset!.id);

      const streamRes = await fetchHandler(
        new Request(`http://localhost/stream/m/${audioAsset.manifestation_id}.mp3`, {
          headers: { cookie: adminCookie }
        })
      );
      expect(streamRes.status).toBe(200);
      const streamBytes = new Uint8Array(await streamRes.arrayBuffer());
      expect(streamBytes.length).toBeGreaterThan(0);

      const ebookRes = await fetchHandler(
        new Request(`http://localhost/ebook/${ebookAsset.id}`, {
          headers: { cookie: adminCookie }
        })
      );
      expect(ebookRes.status).toBe(200);
      const downloadedEbookBytes = new Uint8Array(await ebookRes.arrayBuffer());
      expect(downloadedEbookBytes.length).toBeGreaterThan(0);

      const feedRes = await fetchHandler(
        new Request("http://localhost/feed.xml", {
          headers: { cookie: adminCookie }
        })
      );
      expect(feedRes.status).toBe(200);
      const feedXml = await feedRes.text();
      const manifestation = repo.assets.listManifestationsByBook(book.id).find((row) => row.kind === "audio");
      expect(manifestation).toBeTruthy();
      expect(feedXml.includes(`/stream/m/${manifestation!.id}.`)).toBe(true);

      const book2 = repo.catalog.createBook({ title: "Dune 2", author: "Frank Herbert" });
      // A completed, unpublished transfer must still have its original
      // owner. Reconciliation wakes that acquisition after a missed event.
      const pending=await rpc(fetchHandler,"snatch.create",{
        bookId:book2.id,provider:"mock",title:"Dune 2 EPUB",mediaType:"ebook",infoHash:reconcileHash,
        url:torznab.baseUrl+"/torrent/reconcile.torrent",sizeBytes:(await readFile(reconcileFile)).length,
      },13,{cookie:adminCookie});
      const owner="acquisition:"+pending.result.acquisitionId;
      await eventually(()=>repo.operations.get(owner),row=>row?.status==="waiting","waiting reconciliation owner");
      await finish(reconcileHash,await readFile(reconcileFile));
      const completed=repo.bookReleases.forBook(book2.id).find(row => row.info_hash === reconcileHash)!;
      repo.bookReleases.setStatus(completed.id,"downloaded");
      expect(repo.assets.editions(book2.id).ebookAsset).toBeFalsy();
      const priorAdds=[...bookTorrentClient.adds];
      const reconcileRes = await rpc(fetchHandler, "import.reconcile", {}, 5, { cookie: adminCookie });
      expect(reconcileRes.result.jobId).toBeGreaterThan(0);
      await eventually(
        () => repo.assets.editions(book2.id).ebookAsset,
        (asset) => !!asset && isEbookMime(asset.mime),
        "reconcile import"
      );
      expect(bookTorrentClient.adds).toEqual(priorAdds);
      expect(adds).toHaveBeenCalledTimes(3);
      expect(repo.operations.get(owner)?.status).toBe("done");
      expect(repo.bookReleases.get(completed.id)?.status).toBe("imported");
      for (const [hash,id] of [[audioHash,snatchAudio.result.acquisitionId],[ebookHash,snatchEbook.result.acquisitionId],
        [reconcileHash,pending.result.acquisitionId]] as const) {
        const {location}=bookTorrentClient.records.get(hash)!;
        expect(db.query(`SELECT t.client_id,t.native_id,t.location_json FROM lifecycle_transfers t
          JOIN lifecycle_source_pairs p ON p.transfer_id=t.id WHERE p.acquisition_id=? AND t.registration_id IS NOT NULL`)
          .values(id)).toEqual([[bookTorrentClient.id,hash,JSON.stringify(location)]]);
      }
    } finally {
      stopWorker = true;
      await sleep(400);
      await Promise.race([worker, sleep(1500)]);
      torznab.stop();
      db.close();
      await rm(tempRoot, { recursive: true, force: true });
    }
  },45_000);
});
