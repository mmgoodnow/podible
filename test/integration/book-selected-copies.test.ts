import { operationDispatcher as runWorker } from "../../src/worker/operation-dispatcher";
import { forQueueBookSelection, forSelectedCopies } from "../fixtures/inputs";
import { publication } from "../fixtures/book-publication";
import { queueBookSelection, readBookSelection } from "../../src/media/book-selection";
import { expect, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import { model } from "../fixtures/model";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { initializeApplication } from "../../src/db";
import { AcquisitionParts } from "../../src/db/lifecycle/parts";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { selectionPin } from "../../src/runtime/persistence/engine-request";
import { BookAssets } from "../../src/library/book-assets";
import { processAcquireJob } from "../fixtures/acquisition-plans";
import { importReleaseFromPath } from "../../src/library/importer";
import type { TorznabResult } from "../../src/media/indexer-gateway";
import { selectedCopies } from "../../src/media/selected-copies";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { MockBookTorrentClient } from "../mocks/book-torrents";

async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "book-copies-")));
  const db = new Database(":memory:"); initializeApplication(db);
  const repo = testStores(db), book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
  const settings = defaultSettings({ libraryRoot: path.join(root, "library"),
    torznab: [{ name: "fixture", baseUrl: "https://fixture.invalid/api" }], agents: { apiKey: "test-key" } });
  repo.settings.ensureSettings(); repo.settings.updateSettings(settings);
  const client = new MockBookTorrentClient(path.join(settings.libraryRoot, ".podible", "downloads"));
  const result = (suffix: string, seeders = 10): TorznabResult => ({ title: `Dune Frank Herbert ${suffix} [PDF]`,
    mediaType: "ebook", provider: "fixture", guid: suffix, url: `https://fixture.invalid/${suffix}`,
    sizeBytes: 10, infoHash: null, seeders, leechers: 0, raw: {} });
  const primary = result("primary"), copy = result("copy", 9);
  const originalFetch = globalThis.fetch;
  globalThis.fetch = (async input => {
    const url = new URL(String(input));
    if (url.hostname !== "fixture.invalid") throw new Error("Unexpected network request");
    if (url.pathname === "/api") return new Response(`<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>${[primary, copy].map(row =>
      `<item><title>${row.title}</title><guid>${row.guid}</guid><enclosure url="${row.url}" length="10"/><torznab:attr name="seeders" value="${row.seeders}"/></item>`).join("")}</channel></rss>`);
    return new Response(bencode.encode({ announce: "http://tracker.invalid/", info: {
      name: `${url.pathname.slice(1)}.pdf`, length: 10, "piece length": 16384, pieces: Buffer.alloc(20, 1),
    } }));
  }) as typeof fetch;
  const context = {db: repo.db,getSettings:()=>settings,bookTorrentClient:client};
  function automatic(mode:"search"|"rss", selected=[primary], alternatives=[copy]) {
    const now = new Date().toISOString();
    if (mode === "rss") repo.releaseInbox.ensureFeed("copy-feed","fixture","ebook",now);
    const feedCandidateIds = mode === "rss" ? repo.releaseInbox.ingest("copy-feed",[...selected,...alternatives],now) : undefined;
    const job = repo.jobs.createJob({type:"acquire",bookId:book.id,payload:{
      bookId:book.id,media:["ebook"],forceAgent:true,feedCandidateIds,
    }});
    const reviewer = model([...(mode==="search" ? [{primaryQuery:"Dune Frank Herbert",alternateQuery:null}] : []),
      {selections:[{parts:selected.map((_,i)=>i),
      matchingIndexes:alternatives.map((_,i)=>[selected.length+i])}],confidence:0.95,reason:"Equivalent copies of each PDF"}]);
    return {job,run:()=>processAcquireJob({...context,modelProvider:reviewer.provider},job)};
  }
  return { db, repo, book, root, settings, client, primary, copy, result, context, automatic,
    async close() { globalThis.fetch = originalFetch; db.close(); await fs.rm(root, { recursive: true, force: true }); },
  };
}

test("book snatch publishes retained copies atomically before writer assignment; rollback/retry is safe", async () => {
  const f = await fixture();
  try {
    const checkIntent = (hash:string) => {
      const key = `book-selected-intent:${f.book.id}:ebook:${hash}:${releaseOfferFromResult(f.primary).key}`;
      expect(f.repo.settings.getJsonState(key)).toMatchObject({ selected: f.primary, alternatives: [f.copy] });
    };
    f.client.beforeAdd = checkIntent;
    const resume = f.client.resume.bind(f.client);
    using resumeCheck = spyOn(f.client, "resume").mockImplementation(async ref => {
      checkIntent(ref.nativeId);
      return resume(ref);
    });
    const {job,run} = f.automatic("rss");
    const original = AcquisitionParts.prototype.assignSource;
    using inspected = spyOn(AcquisitionParts.prototype,"assignSource").mockImplementation(function(this:AcquisitionParts,binding,destination) {
      expect(binding.writer).toBe(job.id);
      const copies = selectedCopies(forSelectedCopies(f.repo), { media: "ebook", targetId: f.book.id }, binding.releaseId, releaseOfferFromResult(f.primary).key);
      expect(copies.map(copy => copy.offer.url)).toEqual([f.copy.url]);
      return original.call(this,binding,destination);
    });
    f.db.exec("CREATE TRIGGER fail_copy_download BEFORE INSERT ON lifecycle_contributions BEGIN SELECT RAISE(ABORT,'publication failed'); END");
    await expect(run()).rejects.toThrow("publication failed");
    expect(inspected).toHaveBeenCalled();
    expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
    expect(f.db.query("SELECT id FROM lifecycle_contributions").all()).toEqual([]);
    expect(f.db.query("SELECT selected_key FROM lifecycle_selections").all()).toHaveLength(0);
    f.db.exec("DROP TRIGGER fail_copy_download");
    // Reclaim with no in-memory selection or reviewer response.
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[f.repo.jobs.getJobExecution(job.id)!.run_id]);
    const repo = testStores(f.db);
    await processAcquireJob({...f.context,db: repo.db,modelProvider:model([]).provider},repo.jobs.getJob(job.id)!);
    expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(1);
    expect(f.client.adds).toHaveLength(1);
    expect(f.repo.jobs.listJobsByType("download")).toHaveLength(0);
    const [release] = repo.bookReleases.forBook(f.book.id);
    expect(repo.jobs.acquisitionParts.source(job,release!.id)).toMatchObject({part:0});
    expect(selectedCopies(forSelectedCopies(repo),{media:"ebook",targetId:f.book.id},release!.id,releaseOfferFromResult(f.primary).key)
      .map(copy=>copy.offer.url)).toEqual([f.copy.url]);
    expect(resumeCheck).toHaveBeenCalled();
  } finally { await f.close(); }
});

test("a failed reuse enqueue cannot invalidate a canonical book import or its replay", async () => {
  const f = await fixture();
  try {
    await f.automatic("rss").run();
    const release = f.repo.bookReleases.forBook(f.book.id)[0]!;
    const source = path.join(f.root, "source.pdf"); await fs.writeFile(source, "%PDF-test!");
    f.db.exec("CREATE TRIGGER fail_reuse BEFORE INSERT ON jobs WHEN NEW.type='torrent_reuse' BEGIN SELECT RAISE(ABORT,'reuse queue failed'); END");
    const publish = async () => {
      const result = await importReleaseFromPath(publication(f.repo,release,f.settings.libraryRoot), release, source, f.settings.libraryRoot, { importKey: "book-copy-import" });
      await runWorker({db:f.repo.db,getSettings:()=>f.settings})();
      return result;
    };
    const first = await publish();
    expect(await publish()).toEqual(first);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(0);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
    expect(f.db.query("SELECT status, failures, failure FROM operations WHERE id LIKE 'dispatch-selected-copies:%'").get())
      .toEqual({ status: "ready", failures: 1, failure: "reuse-enqueue-failed" });
    expect(await runWorker({db:f.repo.db,getSettings:()=>f.settings})()).toBe(false);
    f.db.exec("DROP TRIGGER fail_reuse; UPDATE operations SET due_ms = 0");
    expect(await runWorker({db:f.db,getSettings:()=>f.settings})()).toBe(true);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1);
    const imported = await publish();
    await publish();
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
    expect(f.repo.crossSeed.receipts()).toHaveLength(1);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1);
    expect(f.repo.crossSeed.receipts()[0]!.command.scope).toEqual({ media: "ebook", targetId: f.book.id });
    expect(await fs.readFile(imported.linkedFiles[0]!, "utf8")).toBe("%PDF-test!");
    expect(await fs.readFile(source, "utf8")).toBe("%PDF-test!");
  } finally { await f.close(); }
});

test.each(["part","media","primary media","URL","hash","size","inbox","alternative","second part","order"])(
  "mismatched %s evidence is rejected before torrent addition", async mismatch => {
  const f = await fixture();
  try {
    const bookId = f.book.id, item = "ebook:" + bookId;
    const current = f.repo.assets.addManifestation({bookId, kind:"ebook"});
    f.repo.assets.addAsset({bookId, manifestationId:current.id, kind:"single", mime:"application/pdf",
      totalSize:10, files:[{path:"current.pdf",start:0,end:9,size:10,durationMs:0}]});
    using allocate = spyOn(BookAssets.prototype,"ensureManifestation");
    const { acquisitionId } = queueBookSelection(forQueueBookSelection(f.repo), {
      bookId: f.book.id, mediaType: "ebook", parts: [f.primary, f.result("second")],
    });
    const { id } = f.db.query<{id:string}, [string]>(
      "SELECT decision_json->>'$.fixedSelection' AS id FROM lifecycle_acquisitions WHERE id=?").get(acquisitionId)!;
    const plan = readBookSelection(f.repo, id, bookId, "ebook");
    expect(plan.selection.parts.map(p => p.guid)).toEqual(["primary","second"]);
    expect(selectionPin(f.db, item)).toEqual({pin:{kind:"edition", id:"book:" + current.id}});
    // A saved choice authorizes exactly those parts, in that order. It
    // cannot acquire extra copy or inbox associations after admission.
    const parts = plan.selection.parts, first = parts[0]!;
    switch (mismatch) {
      case "part": first.guid = "wrong-part"; break;
      case "media": Object.assign(plan.selection, {matchingCopies:[[{...f.copy,mediaType:"audio"}],[]]}); break;
      case "primary media": first.mediaType = "audio"; break;
      case "URL": first.url = f.copy.url; break;
      case "hash": first.infoHash = "a".repeat(40); break;
      case "size": first.sizeBytes = 11; break;
      case "inbox": Object.assign(first, {inboxId: 7}); break;
      case "alternative": Object.assign(plan.selection, {matchingCopies:[[f.result("unreviewed")],[]]}); break;
      case "second part": parts[1]!.title = "Another book"; break;
      case "order": parts.reverse(); break;
    }
    f.db.run("UPDATE lifecycle_rankings SET plan_json=? WHERE ranking_id=?", [JSON.stringify(plan), id]);
    expect(() => selectionPin(f.db, item)).toThrow("Book selection changed");
    expect(allocate).not.toHaveBeenCalled();
    expect(f.repo.assets.listManifestationsByBook(bookId).map(m => m.id)).toEqual([current.id]);
    expect(f.client.adds).toHaveLength(0);
    expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
    expect(f.repo.jobs.listJobsByType("download")).toHaveLength(0);
  } finally { await f.close(); }
});

test("a failed prefix read releases the empty edition before dispatch", async () => {
  const f = await fixture();
  try {
    const get = AcquisitionParts.prototype.get;
    let reserved:number | undefined;
    using interrupted = spyOn(AcquisitionParts.prototype,"get").mockImplementation(function(this:AcquisitionParts,id) {
      const choice = get.call(this,id);
      if (choice && id.startsWith("book:") && !f.db.inTransaction && reserved === undefined) {
        reserved = Number(id.slice(5));
        expect(f.repo.assets.getManifestation(reserved)?.book_id).toBe(f.book.id);
        throw Error("Interrupted prefix read");
      }
      return choice;
    });
    const group = f.automatic("rss",[f.result("part1"),f.result("part2")],[f.result("copy1"),f.result("copy2")]);
    await expect(group.run()).rejects.toThrow("Interrupted prefix read");
    expect(reserved).toBeDefined();
    expect(f.repo.assets.getManifestation(reserved!)).toBeNull();
    expect(f.client.adds).toEqual([]);
    expect(f.repo.bookReleases.forBook(f.book.id)).toEqual([]);
  } finally { await f.close(); }
});

test("ordered book parts retain only their own equivalent candidates; manual snatches invent none", async () => {
  const f = await fixture();
  try {
    const selected = [f.result("part1"), f.result("part2")], copies = [f.result("copy1"), f.result("copy2")];
    const group = f.automatic("rss",selected,copies);
    await group.run();
    expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(2);
    for (const [index, row] of selected.entries()) {
      const release = f.repo.bookReleases.byProviderGuid(row.provider,row.guid!)!;
      expect(f.repo.jobs.acquisitionParts.source(group.job,release.id)).toMatchObject({part:index,sequenceInManifestation:index});
      expect(selectedCopies(forSelectedCopies(f.repo), { media: "ebook", targetId: f.book.id }, release.id, releaseOfferFromResult(row).key)
        .map(copy => copy.offer.url)).toEqual([copies[index]!.url]);
    }
    const manual = f.result("manual");
    const {acquisitionId} = queueBookSelection(forQueueBookSelection(f.repo),{bookId:f.book.id,mediaType:"ebook",parts:[manual]});
    expect(acquisitionId).toBeTruthy();
    expect(await operationDispatcher(f.context)()).toBe(true);
    const release = f.repo.bookReleases.byProviderGuid(manual.provider,manual.guid!)!;
    expect(f.repo.selections.keys(release.media_type,release.id)).toEqual([]);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(0);
  } finally { await f.close(); }
});

for (const mode of ["search", "rss"] as const) test(`automatic ${mode} selection carries server-owned copy evidence into book snatch`, async () => {
  const f = await fixture();
  try {
    const {job,run} = f.automatic(mode);
    await run();
    const [release] = f.repo.bookReleases.forBook(f.book.id);
    expect(release).toBeDefined();
    expect(f.repo.jobs.acquisitionParts.source(job,release!.id)).toMatchObject({part:0});
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    // Search normalizes GUIDs; the persisted association is deliberately the authoritative key.
    const keys = f.repo.selections.keys(release!.media_type,release!.id);
    expect(keys).toHaveLength(1);
    expect(selectedCopies(forSelectedCopies(f.repo), { media: "ebook", targetId: f.book.id }, release!.id, keys[0]!).map(copy => copy.offer.url)).toEqual([f.copy.url]);
  } finally { await f.close(); }
});
