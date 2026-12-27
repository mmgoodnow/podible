import {
  forBookAdmission,
  forQueueAudioEditionRequest, forQueueBookSelection, forReadAudioEditionStatus,
} from "../fixtures/inputs";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, spyOn, test } from "bun:test";
import { model } from "../fixtures/model";
import { promises as fs } from "node:fs";
import { randomUUID } from "node:crypto";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { openDatabase } from "../../src/db";
import { AttemptStore } from "@podible/lifecycle/store";
import { reservation } from "../../src/db/lifecycle/discovery";
import { assignDestination } from "../../src/db/lifecycle/writer-destinations";
import { application, bridge } from "../fixtures/application";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { adoptBookContent } from "../../src/library/book-storage";
import { bookManualSelectionKey } from "../../src/library/quality-intent";
import { bookPartWriters } from "../../src/library/book-parts";
import { physicalFileProof } from "../../src/media/file-inventory";
import { selectionPin } from "../../src/runtime/persistence/engine-request";
import { credit, exercise, interrupted, offer, replacement } from "../architecture/lifecycle-book-upgrade";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { queueAudioEditionRequest, readAudioEditionStatus } from "../../src/library/audio-editions";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { inspectMetainfo } from "../../src/media/metainfo";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { feedIdentity } from "../../src/media/release-inbox";
import { processAcquireJob, processImportJob } from "../fixtures/acquisition-plans";
import { queueBookSelection } from "../../src/media/book-selection";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { tickJob } from "../fixtures/native-worker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { MediaType } from "../../src/app-types";
import { libraryRouter } from "../../src/rpc/library-router";
import * as service from "../../src/library/service";
import { LostLease } from "../../src/runtime/lease";

// A migrated report is evidence, never new import work. Reuse the stored
// release's acquisition and the same contribution grant its writer left.
function archivedReport(db: ReturnType<typeof openDatabase>, book: number, release: number) {
  return db.transaction(() => {
    const now = Date.now();
    const report = db.query<{id:number}, [string,string,number,number,number,number,number]>(`
      INSERT INTO operations(id,kind,stage,status,input_json,created_at,book_id,release_id,acquisition_id,due_ms,updated_ms)
      SELECT ?,'import','archived','done','{"userReportedIssue":true}',?,?,?,acquisition_id,?,?
      FROM lifecycle_release_sources WHERE release_id='book:'||? RETURNING receipt AS id`)
      .get("historical:"+randomUUID(),new Date(now).toISOString(),book,release,now,now,release);
    if (!report || !assignDestination(db,report.id,{userReportedIssue:true}))
      throw Error("Missing archived report contribution");
    return report;
  })();
}

function archivedAcquisition(db: ReturnType<typeof openDatabase>, book: number, media: MediaType) {
  const now = Date.now(), createdAt = new Date(now).toISOString();
  const payload = JSON.stringify({bookId:book,media:[media],oneShot:true});
  const {id} = db.query<{id:number}, [string,string,string,number,number,number]>(`
    INSERT INTO operations(id,kind,stage,status,input_json,created_at,book_id,due_ms,updated_ms)
    VALUES(?,'acquire','archived','done',?,?,?,?,?) RETURNING receipt AS id`)
    .get("historical:"+randomUUID(),payload,createdAt,book,now,now)!;
  const attempt = reservation({id,book_id:book,payload_json:payload});
  new AttemptStore(db).start({...attempt,reason:"initial",createdAt});
  db.query("UPDATE operations SET acquisition_id=? WHERE receipt=?").run(attempt.id,id);
  return id;
}

const good = {
  requirements: { work: "compatible", language: "compatible", translation: "compatible", narration: "compatible", abridgement: "compatible", edition: "compatible" },
  improvement: "better", reason: "Same complete English edition and performance, better useful presentation.",
};
async function fixture(media: MediaType = "audio", fileBacked: boolean | "converted" = false) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "book-quality-")));
  const file = path.join(root, "app.sqlite");
  let db = fileBacked === "converted" ? application(file, "converted") : openDatabase(fileBacked ? file : ":memory:");
  let repo = testStores(db);
  const settings = defaultSettings({ libraryRoot: root });
  function reopen(convert = false) {
    if (!fileBacked) throw new Error("Cannot reopen an in-memory fixture");
    db.close();
    if (convert) bridge(file);
    db = openDatabase(file);
    repo = testStores(db);
  }
  settings.agents.apiKey = "fake";
  repo.settings.ensureSettings(); repo.settings.updateSettings(settings);
  const book = repo.catalog.createBook({ title: "A complete book", author: "Author" });
  let n = 0;
  const manifestation = () => repo.assets.addManifestation({ bookId: book.id, kind: media, label: "English original edition", language: "en" });
  async function add(id: number, mime: string, sequence = 0,
    planned?: "reported" | { multipart?: boolean; repairReviewJobId?: number; audioEditionRequestId?: number }, infoHash?: string) {
    const ext = mime === "audio/mp4" ? ".m4b" : mime === "audio/mpeg" ? ".mp3" : mime === "application/pdf" ? ".pdf" : ".epub";
    const source = path.join(root, `source-${++n}${ext}`);
    await fs.writeFile(source, "%PDF-1.4\nVerified fixture bytes.");
    const file = await adoptBookContent(root, source);
    const size = (await fs.stat(file)).size;
    const release = repo.bookReleases.create({ bookId: book.id, mediaType: media, title: `A complete book English original narrator Unabridged ${ext}`,
      provider: "fixture", url: `https://fixture.invalid/${n}`, infoHash: infoHash ?? n.toString(16).padStart(40, "0"), status: "imported" });
    const choices = repo.jobs.acquisitionParts;
    const producerJobId = planned ? repo.jobs.transaction(() => {
      if (planned === "reported") return repo.jobs.schedule({ type: "import", bookId: book.id, releaseId: release.id,
        payload: { userReportedIssue: true, rejectedSourcePaths: [] } }).id;
      const { multipart, ...destination } = planned;
      const version = "book:" + id, offers = ["part-1","part-2"];
      const writer = destination.audioEditionRequestId ?? (multipart && sequence ? choices.get(version)!.owner! :
        archivedAcquisition(db,book.id,media));
      const offer = offers[sequence]!;
      if (multipart && !sequence) choices.start({id:version,version,owner:writer,offers});
      repo.bookTorrents.reserve({infoHash:release.info_hash,bookId:book.id,clientId:"fixture",rootPath:root,rootToken:randomUUID(),
        offerKey:offer,layout:[{path:path.basename(source),size}]});
      repo.bookTorrents.attach(release.info_hash,release.id);
      const {transfer} = choices.transferReceipt("book:"+release.id,release.info_hash);
      choices.assignSource({id:version,position:sequence,writer,offer,transfer,releaseId:release.id},
        {infoHash:release.info_hash,manifestationId:id,sequenceInManifestation:sequence,...destination});
      if (!destination.audioEditionRequestId && (!multipart || sequence===offers.length-1))
        new AttemptStore(db).finish("discovery:"+writer,new Date().toISOString());
      return writer;
    }) : undefined;
    return repo.assets.addAsset({ bookId: book.id, manifestationId: id, sequenceInManifestation: sequence, kind: "single", mime, producerJobId, producerPart:producerJobId ? sequence : undefined,
      totalSize: size, durationMs: media === "audio" ? 120000 : null, sourceReleaseId: release.id,
      files: [{ path: file, sourcePath: source, size, start: 0, end: size - 1, durationMs: media === "audio" ? 120000 : 0 }] });
  }
  // Prepare historical rows only. These records predate the reducer and must
  // survive reopening without gaining authority over the current edition.
  function pending(parts = 1, reportId?: number) {
    const candidate = repo.assets.addManifestation({ bookId: book.id, kind: media, preferredScore: PENDING_EDITION_SCORE });
    const old = { bookId: book.id, media, candidateId: candidate.id, parts, status: "staged" as const, reason: null };
    const historical = reportId
      ? { ...old, reviewJobId: reportId, incumbent: chosen() ?? null, manualStamp: "null" }
      : { ...old, version: 1, manual: true, baseline: null, preflight: null, assessment: null };
    repo.jobs.transaction(() => repo.assets.reviews.stage("book:" + candidate.id, media + ":" + book.id,
      reportId ? "repair" : "upgrade", historical));
    return candidate;
  }
  async function review(id: number) {
    await processImportJob({ db, getSettings: () => settings, onLog() {} }, repo.jobs.getJob(id)!);
  }
  function chosen() { return repo.assets.editions(book.id)[media]?.manifestation.id; }
  function block(releaseId: number) {
    const nativeId = repo.bookReleases.get(releaseId)!.info_hash;
    // No book binding: legacy imports can have just the hash for this contribution.
    const torrent = new TorrentRecordsRepo(db).reserve({ clientId: "fixture", nativeId },
      { rootId: "books", relativePath: nativeId }, "");
    const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Bad part" }, admin.id);
  }
  return { root, get db() { return db; }, get repo() { return repo; }, reopen, settings, book, manifestation, add, pending, review, chosen, block,
    async close() { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test("restart preserves both manual import and repair evidence", async () => {
  const f = await fixture("audio", true);
  try {
    const { db, repo, book } = f;
    const original = await f.add(f.manifestation().id, "audio/mp4");
    const manual = f.pending();
    const report = archivedReport(f.db,book.id,original.source_release_id!);
    const repair = f.pending(1, report.id);
    const evidence = "SELECT version_id,item_id,purpose,value_json,updated_at FROM lifecycle_publication_reviews ORDER BY version_id";
    const expected = db.query(evidence).values();
    expect(expected).toHaveLength(2);
    f.reopen();
    expect(f.db.query(evidence).values()).toEqual(expected);
    for (const edition of [manual, repair]) {
      expect(f.repo.assets.getManifestationWithContainers(edition.id)).toBeNull();
      expect(f.repo.assets.getManifestation(edition.id)?.preferred_score).toBe(PENDING_EDITION_SCORE);
    }
    expect(f.chosen()).toBe(original.manifestation_id!);
  } finally { await f.close(); }
});

test("a retired upgrade grant cannot authorize a manual or initial book publication", async () => {
  const f = await fixture("audio", true);
  try {
    const original = f.manifestation();
    await f.add(original.id, "audio/mpeg");
    const candidate = f.pending();
    // Older versions shared one ledger key for first imports and replacements.
    const version = "book:" + candidate.id;
    expect(f.db.run(`UPDATE lifecycle_publication_reviews
      SET value_json=json_set(value_json,'$.baseline',json_object('id',?),'$.preflight',json_object())
      WHERE version_id=? AND status='staged'`, [original.id,version]).changes).toBe(1);
    f.reopen();
    const item = "audio:" + f.book.id;
    // Neither an ad-hoc review nor the historical record can grant a pin.
    expect(selectionPin(f.db, item)).toEqual({});
    const historical = f.repo.assets.reviews.get(version, "upgrade");
    expect(historical).toMatchObject({baseline: {id:original.id}, preflight:{}});
    for (const manual of [false, true]) {
      const attempt = { candidateId: candidate.id, manual, status: "staged" as const };
      expect(() => f.repo.jobs.transaction(() => f.repo.assets.reviews.stage(version, item, "upgrade", attempt)))
        .toThrow("UNIQUE");
      expect(f.repo.assets.reviews.get(version, "upgrade")).toEqual(historical);
    }
    // The actual local publisher must prove that its writer supplied this candidate.
    expect(() => f.repo.jobs.transaction(() => f.repo.assets.promoteLocal(candidate, [item], 99999)))
      .toThrow(/writer|authority|publisher|publication/i);
    expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE version_id=?").values(version)).toEqual([]);
    expect(f.repo.assets.editions(f.book.id).audio?.manifestation.id).toBe(original.id);
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
  } finally { await f.close(); }
});

test("a manual part cannot promote an earlier defective contribution", async () => {
  const f = await fixture();
  try {
    const { repo, book } = f;
    const old = f.manifestation();
    await f.add(old.id, "audio/mp4");
    const alternate = f.manifestation();
    const first = await f.add(alternate.id, "audio/mpeg");
    f.block(first.source_release_id!);
    expect(() => repo.assets.addAsset({ bookId: book.id, manifestationId: alternate.id, sequenceInManifestation: 1,
      kind: "single", mime: "audio/mpeg", totalSize: 10, durationMs: 1000,
      files: [{ path: "manual.mp3", size: 10, start: 0, end: 9, durationMs: 1000 }] })).toThrow("confirmed defective");
    expect(repo.assets.listAssetsByManifestation(alternate.id)).toHaveLength(1);
    expect(repo.assets.editions(book.id).audio?.manifestation.id).toBe(old.id);
  } finally { await f.close(); }
});

test("defective stored contributions cannot return through retry or fallback", async () => {
  const f = await fixture();
  try {
    const { repo, book } = f;
    const old = f.manifestation();
    await f.add(old.id, "audio/mp4");
    const alternate = f.manifestation();
    const first = await f.add(alternate.id, "audio/mpeg");
    f.block(first.source_release_id!);
    const current = () => repo.assets.editions(book.id).audio?.manifestation.id;
    expect(() => repo.assets.setManifestationPreference(alternate.id, 2)).toThrow("confirmed defective");
    expect(current()).toBe(old.id);
    // Withdrawing the active version no longer attempts to promote the alternate.
    repo.assets.setManifestationPreference(old.id, -1);
    expect(current()).toBeUndefined();
    repo.bookReleases.setStatus(first.source_release_id!, "failed");
    expect(() => repo.bookReleases.setStatus(first.source_release_id!, "imported")).toThrow("confirmed defective");
    expect(repo.bookReleases.get(first.source_release_id!)?.status).toBe("failed");
    expect(current()).toBeUndefined();
  } finally { await f.close(); }
});

test("defective legacy path import cannot publish or replace the selected ebook", async () => {
  const f = await fixture("ebook");
  try {
    const { repo, book, settings } = f;
    const old = f.manifestation();
    await f.add(old.id, "application/pdf");
    const source = path.join(f.root, "bad.pdf");
    await fs.writeFile(source, "%PDF-1.4\nBad replacement");
    const release = repo.bookReleases.create({ bookId: book.id, mediaType: "ebook", title: "Bad replacement",
      provider: "fixture", url: "fixture", infoHash: "b".repeat(40), status: "downloaded" });
    const job = repo.jobs.schedule({ type: "import", bookId: book.id, releaseId: release.id,
      payload: { basePath: source, selectedPaths: [source] } });
    f.block(release.id);
    await expect(processImportJob({ db: repo.db, getSettings: () => settings, onLog() {} }, job)).rejects.toThrow("confirmed defective");
    expect(repo.assets.findAssetByImportKey(`import:${job.id}`)).toBeNull();
    expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
    expect(repo.assets.editions(book.id).ebook?.manifestation.id).toBe(old.id);
  } finally { await f.close(); }
});

test("defective multipart repair leaves the explicit selection intact", async () => {
  const f = await fixture();
  try {
    const { repo, book } = f;
    const old = f.manifestation(), original = await f.add(old.id, "audio/mpeg");
    await f.add(f.manifestation().id, "audio/mp4");
    f.db.run("UPDATE lifecycle_publications SET version_id=? WHERE item_id=?", ["book:" + old.id, "audio:" + book.id]);
    const key = bookManualSelectionKey(book.id, "audio"), choice = { selectedAt: "manual" };
    repo.settings.setJsonState(key, choice);
    const report = repo.jobs.schedule({ type: "import", bookId: book.id, releaseId: original.source_release_id,
      payload: { userReportedIssue: true } });
    const candidate = f.pending(2, report.id);
    const first = await f.add(candidate.id, "audio/mp4", 0, { multipart: true, repairReviewJobId: report.id });
    f.block(first.source_release_id!);
    await f.add(candidate.id, "audio/mp4", 1, { multipart: true, repairReviewJobId: report.id });
    await f.review(report.id);
    expect(repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    expect(repo.assets.editions(book.id).audio?.manifestation.id).toBe(old.id);
    expect(repo.assets.reviews.get("book:" + candidate.id, "repair")).toMatchObject({
      reason: "Book contains a confirmed defective release",
    });
    expect(repo.settings.getJsonState<typeof choice>(key)).toEqual(choice);
  } finally { await f.close(); }
});

test("defective requested audio stays pending instead of becoming a ready alternate", async () => {
  const f = await fixture();
  try {
    const { repo, book } = f;
    const old = f.manifestation();
    await f.add(old.id, "audio/mpeg");
    const reader = repo.identity.upsertUser({provider:"local",providerUserId:"listener",username:"listener"});
    queueAudioEditionRequest(forQueueAudioEditionRequest(repo), book.id, "dramatized", reader.id);
    const candidate = repo.assets.addManifestation({ bookId: book.id, kind: "audio", preferredScore: PENDING_EDITION_SCORE });
    for (const index of [0, 1]) {
      const asset = await f.add(candidate.id, "audio/mp4", index);
      if (!index) f.block(asset.source_release_id!);
    }
    expect(() => repo.jobs.transaction(() => repo.assets.promoteLocal(candidate, ["audio:" + book.id])))
      .toThrow("confirmed defective");
    expect(readAudioEditionStatus(forReadAudioEditionStatus(repo), book.id, "dramatized").status).not.toBe("ready");
    expect(repo.assets.getManifestation(candidate.id)?.preferred_score).toBe(PENDING_EDITION_SCORE);
    expect(repo.assets.editions(book.id).audio?.manifestation.id).toBe(old.id);
  } finally { await f.close(); }
});

test.each(["restart","failed","manual"])("an earlier first download waits for review after %s", async mode => {
  const f = await fixture("ebook",true);
  try {
    const {book,settings} = f;
    const reader = f.repo.identity.upsertUser({provider:"local",providerUserId:"one",username:"one"});
    f.repo.catalog.recordRequest(book.id,reader.id);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const review = model([{primaryQuery:"A complete book Author",alternateQuery:null},
      {selections:[{parts:[0]}],confidence:1,reason:"Complete edition"},
      {selectedIndices:[0],confidence:1,reason:"Verified PDF"}]);
    const context = () => ({db: f.repo.db,getSettings:()=>settings,bookTorrentClient:client,modelProvider:review.provider,onLog(){}});
    const register = async (title:string,automatic:boolean) => {
      const torrentBytes = bencode.encode({info:{name:title+".pdf",length:10,"piece length":16384,pieces:Buffer.alloc(20)}});
      const source = {provider:"fixture",providerGuid:title,url:"https://fixture.invalid/"+title,
        infoHash:inspectMetainfo(torrentBytes).infoHash};
      f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
      const part = {...source,guid:title,mediaType:"ebook" as const,title:"A complete book Author English PDF "+title,
        sizeBytes:10,seeders:5,leechers:0,raw:{}};
      using search = spyOn(service,"runSearchBatch").mockResolvedValue({results:[part],failures:[]});
      const {jobId} = automatic ? service.admitBookFormats(forBookAdmission(f.repo),book.id,["ebook"]) :
        queueBookSelection(forQueueBookSelection(f.repo),{bookId:book.id,mediaType:"ebook",parts:[part]});
      await processAcquireJob(context(),f.repo.jobs.getJob(jobId)!);
      sourceFor(f,jobId,source.infoHash);
      await finishTransfer(client,source.infoHash,Buffer.from("%PDF-1.4\n%"));
      expect(f.repo.operations.signalTransfers("torrent:"+source.infoHash)).toBe(1);
      return jobId;
    };
    const writer = await register("first",mode !== "manual");
    if (mode === "failed") {
      const claim = f.repo.operations.claim("acquire",{id:f.repo.jobs.getJobExecution(writer)!.run_id,
        concurrency:1,leaseMs:30_000})!;
      f.repo.operations.advance(claim,()=>({to:"retry",reason:"Interrupted",at:0,limit:1}));
      expect(f.repo.jobs.getJobStatus(writer)).toBe("failed");
    }
    const id = f.repo.assets.listManifestationsByBook(book.id)[0]!.id;
    f.reopen();
    expect(f.repo.assets.reviews.get("book:" + id, "upgrade")).toMatchObject({status:"staged",parts:1});
    expect(f.repo.assets.getManifestation(id)?.preferred_score).toBe(PENDING_EDITION_SCORE);
    if (mode === "failed") f.repo.jobs.retry(writer);
    // Keep the earlier completion pending until the manual choice has registered.
    const run = f.repo.jobs.getJobExecution(writer)!.run_id;
    if (mode !== "manual") f.db.run("UPDATE operations SET due_ms=? WHERE id=?",[Date.now()+60_000,run]);
    const chosen = mode === "manual" ? writer : await register("preferred",false);
    if (mode !== "manual") f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
    await processAcquireJob(context(),f.repo.jobs.getJob(writer)!);
    if (writer !== chosen) await processAcquireJob(context(),f.repo.jobs.getJob(chosen)!);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
    expect(f.repo.assets.reviews.get("book:" + id, "upgrade")).toMatchObject({status:mode === "manual" ? "active" : "retained"});
    const selected = f.repo.assets.findAssetByProducer(chosen)!;
    expect(f.repo.assets.editions(book.id).ebook?.manifestation.id).toBe(selected.manifestation_id!);
    expect(client.adds).toHaveLength(mode === "manual" ? 1 : 2);
  } finally {await f.close();}
});

test.each([1, 2])("unfinished alternate stays hidden across restart with %i parts but complete alternates remain playable",async mode => {
  const f = await fixture("audio",true);
  try {
    const current = f.manifestation();
    await f.add(current.id,"audio/mpeg");
    const alternate = f.manifestation();
    f.repo.assets.setManifestationPreference(alternate.id,-1);
    await f.add(alternate.id,"audio/mpeg");
    const candidate = f.pending(mode);
    await f.add(candidate.id,"audio/mp4");
    f.reopen();
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    expect(f.repo.assets.listAssetsByManifestation(candidate.id)).toHaveLength(1);
    expect(f.repo.assets.getManifestationWithContainers(alternate.id)).not.toBeNull();
    expect(f.repo.assets.editions(f.book.id).audio?.manifestation.id).toBe(current.id);
  } finally { await f.close(); }
});

// A publication's choice, origin and file rows are now written in one
// transaction. A persistent trigger lets the restarted worker encounter a
// broken binding between those writes, before it makes the edition visible.
const brokenPublication = /Missing active files or origins|Missing ordered recording origins|Missing registered transfer/;
const whole = [offer(credit, "m4b", "part1.m4b")];

test.each(["choice","producer","origin","crossed files","changed during review"])(
  "a complete-looking book cannot publish with missing or changed ownership: %s", async fault => {
    await interrupted("broken-" + fault.replaceAll(" ", "-"), async (f, _id, _files, writer) => {
      if (fault === "choice") f.db.exec(`CREATE TRIGGER lose_choice AFTER INSERT ON lifecycle_choice_parts
        WHEN NEW.position=1 BEGIN DELETE FROM lifecycle_choice_parts WHERE choice_id=NEW.choice_id AND position=0; END`);
      if (fault === "producer") expect(f.db.run(
        "DELETE FROM lifecycle_source_pairs WHERE acquisition_id=?", [writer]).changes).toBe(2);
      if (fault === "origin") f.db.exec(`CREATE TRIGGER lose_origin AFTER INSERT ON lifecycle_version_origins
        WHEN NEW.part=1 BEGIN DELETE FROM lifecycle_version_origins WHERE version_id=NEW.version_id AND part=1; END`);
      if (fault === "crossed files") f.db.exec(`CREATE TRIGGER swap_sources AFTER INSERT ON lifecycle_file_sources
        WHEN NEW.part=1 BEGIN UPDATE lifecycle_file_sources SET part=1-part WHERE version_id=NEW.version_id; END`);
      if (fault === "changed during review") f.db.exec(`CREATE TRIGGER lose_choice AFTER INSERT ON lifecycle_file_sources
        WHEN NEW.part=1 BEGIN DELETE FROM lifecycle_choices WHERE version_id=NEW.version_id; END`);
    }, brokenPublication);
  }, 45_000);

test.each(["valid","producer","destination","origin","file","hold","during review","empty client","different client"])(
  "one-part publication checks the actual output again after restart: %s", async fault => {
    if (fault === "valid") {
      await exercise("rss-book-whole", async ({ app, poll, active, original, sources, old }) => {
        await poll(whole, "crash-before-extension");
        expect(active()).toEqual([original]);
        await app.run();
        expect(active()).toHaveLength(1);
        expect(active()[0]!.version).not.toBe(original.version);
        expect(sources()).toHaveLength(1);
        expect(sources()[0]!.path).not.toBe(old[0]!.path);
      });
      return;
    }
    await interrupted("whole-" + fault.replaceAll(" ", "-"), async (f, _id, _files, writer) => {
      if (fault === "producer") expect(f.db.run(
        "DELETE FROM lifecycle_source_pairs WHERE acquisition_id=?", [writer]).changes).toBe(1);
      if (fault === "destination") f.db.exec(`CREATE TRIGGER lose_destination AFTER INSERT ON lifecycle_version_files
        BEGIN DELETE FROM lifecycle_version_files WHERE version_id=NEW.version_id; END`);
      if (fault === "origin") f.db.exec(`CREATE TRIGGER lose_origin AFTER INSERT ON lifecycle_version_origins
        BEGIN DELETE FROM lifecycle_version_origins WHERE version_id=NEW.version_id; END`);
      if (fault === "file") f.db.exec(`CREATE TRIGGER lose_file AFTER INSERT ON lifecycle_file_sources
        BEGIN DELETE FROM lifecycle_file_sources WHERE version_id=NEW.version_id; END`);
      if (fault === "hold") f.db.exec(`CREATE TRIGGER hold_version AFTER INSERT ON lifecycle_file_sources
        BEGIN INSERT INTO lifecycle_origin_holds(version_id) VALUES(NEW.version_id); END`);
      if (fault === "during review") f.db.exec(`CREATE TRIGGER lose_writer AFTER UPDATE OF version_id ON lifecycle_publications
        WHEN NEW.status='active' AND OLD.version_id<>NEW.version_id
        BEGIN UPDATE lifecycle_file_sources SET acquisition_id=OLD.publisher_id WHERE version_id=NEW.version_id; END`);
      if (fault.endsWith("client")) expect(f.db.run(`UPDATE lifecycle_transfers SET client_id=?
        WHERE id IN (SELECT transfer_id FROM lifecycle_source_pairs WHERE acquisition_id=?)`,
        [fault === "empty client" ? "" : "another client", writer]).changes).toBe(1);
    }, fault === "destination" ? /FOREIGN KEY constraint failed/ :
      fault === "hold" ? /Unresolved version source/ : brokenPublication, whole);
  }, 45_000);

test.each(["selection","writer","order","destination"])("multipart audio reuse needs the published %s after restart", async fault => {
  await exercise("rss-book-reuse-" + fault, async ({ poll, active, item, original, id }, f) => {
    await poll(replacement);
    const version = active()[0]!.version;
    expect(version).not.toBe(original.version);
    const files = () => f.repo.itemJobs.store.reuseFiles([item]).get(item);
    expect(files()).toHaveLength(2);
    const scope = { media:"audio", targetId:id } as const;
    const sizes = files()!.map(file => file.sizeBytes);
    const inventory = () => f.repo.crossSeed.files(scope,sizes);
    const before = inventory();
    expect(before).toHaveLength(2);
    expect(f.repo.crossSeed.sourceDownloads(scope)).toHaveLength(3);
    if (fault === "selection") expect(f.db.run("DELETE FROM lifecycle_choices WHERE version_id=?", [version]).changes).toBe(1);
    if (fault === "writer") expect(f.db.run(
      "UPDATE lifecycle_choice_parts SET writer_acquisition_id=? WHERE choice_id=? AND position=1",
      [original.owner, version]).changes).toBe(1);
    if (fault === "order") {
      expect(f.db.run("UPDATE lifecycle_choice_parts SET position=position+2 WHERE choice_id=?",[version]).changes).toBe(2);
      expect(f.db.run("UPDATE lifecycle_choice_parts SET position=3-position WHERE choice_id=?",[version]).changes).toBe(2);
    }
    if (fault === "destination") expect(f.db.run(
      "DELETE FROM lifecycle_file_sources WHERE version_id=? AND part=1",[version]).changes).toBe(1);
    await f.reopen();
    expect(() => files()).toThrow("Missing active files or origins");
    expect(inventory()).toEqual([]);
    expect(f.repo.crossSeed.sourceDownloads(scope)).toHaveLength(1); // The original download remains available.
    expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE item_id=? AND status='active'")
      .values(item)).toEqual([[version]]);
    const selected = f.repo.assets.editions(id).audio;
    // A missing file binding hides the broken edition, without silently
    // replacing it with the old recording.
    if (fault === "destination") expect(selected).toBeFalsy();
    else expect("book:" + selected?.manifestation.id).toBe(version);
  }, { pending: true });
}, 45_000);

test("relocation during the first physical proof cannot activate an unverified book file", async () => {
  await interrupted("relocation", async f => {
    // Leave the verified bytes intact. Only the database binding changes.
    f.db.exec(`CREATE TRIGGER relocate AFTER INSERT ON lifecycle_file_sources
      BEGIN UPDATE lifecycle_files SET path=path||'.missing' WHERE id=NEW.file_id; END`);
  }, brokenPublication, whole);
}, 45_000);

test.each(["managed","historical","lost registration","moved client","revoked",
  "missing pin"])(
  "a wrong-file report can publish another file from the same release after restart: %s", async mode => {
  const f = await fixture("ebook", true);
  try {
    const historical = mode === "historical";
    const {repo,book} = f;
    const old = f.manifestation();
    const original = await f.add(old.id,"application/pdf",0,historical ? undefined : {});
    const job = archivedReport(f.db,book.id,original.source_release_id!);
    const candidate = repo.assets.ensureManifestation("book-repair:"+job.id, {
      bookId:book.id,kind:"ebook",preferredScore:PENDING_EDITION_SCORE,
    });
    const key = "book:" + candidate.id;
    const releaseId = original.source_release_id!;
    const intent = { bookId:book.id, media:"ebook", candidateId:candidate.id, reviewJobId:job.id,
      parts:1, status:"staged" as const, reported: { releaseId, nativeId:repo.bookReleases.get(releaseId)!.info_hash,
        clientId:historical ? null : "fixture" } };
    repo.jobs.transaction(() => repo.assets.reviews.stage(key, "ebook:" + book.id, "repair", intent));
    expect(repo.assets.reviews.get(key, "repair")).toMatchObject({reported:{
      releaseId:original.source_release_id,clientId:historical ? null : "fixture",
    }});
    const source = path.join(f.root,"correct.pdf");
    await fs.writeFile(source,"%PDF-1.4 Correct edition");
    const file = await adoptBookContent(f.root,source);
    const size = (await fs.stat(file)).size;
    repo.assets.addAsset({bookId:book.id,manifestationId:candidate.id,sequenceInManifestation:0,
      producerJobId:job.id,sourceReleaseId:original.source_release_id,kind:"single",mime:"application/pdf",totalSize:size,
      files:[{path:file,sourcePath:source,size,start:0,end:size-1,durationMs:0}]});
    if (mode === "missing pin") {
      expect(f.db.run("UPDATE lifecycle_publication_reviews SET value_json=json_remove(value_json,'$.reported') WHERE version_id=?",[key]).changes).toBe(1);
    }
    if (mode === "moved client" || mode === "missing pin")
      expect(f.db.run("UPDATE lifecycle_transfers SET client_id='different'").changes).toBe(1);
    f.reopen();
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    if (mode === "lost registration")
      expect(f.db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?",["book:"+candidate.id]).changes).toBe(1);
    if (mode === "revoked")
      expect(f.db.run("UPDATE operations SET input_json='{}' WHERE receipt=?",[job.id]).changes).toBe(1);
    // Exercise the stored publisher's authority directly. Automatic issue
    // handling is covered separately by the worker tests below.
    const {assets, jobs, bookReleases} = f.repo;
    const evidence = assets.reviews.get(key, "repair") as typeof intent;
    const outputs = assets.listAssetsByManifestation(candidate.id);
    const claim = bookPartWriters({ assets, bookReleases, acquisitionParts: jobs.acquisitionParts,
      getJob: id => jobs.getJob(id) }, evidence, outputs);
    const valid = historical || mode === "managed";
    expect(claim.kind).toBe(valid ? "mapped" : "mismatch");
    if (valid) {
      if (claim.kind !== "mapped" || !claim.choice.publisher) throw Error("Missing report publisher");
      const publisher = claim.choice.publisher;
      expect(await physicalFileProof(outputs.flatMap(asset => assets.getAssetFiles(asset.id)))).not.toBeNull();
      jobs.transaction(() => {
        assets.stageSelection(candidate, publisher, [publisher.item]);
        expect(assets.settleSelection(candidate, [publisher.item], old.id, "replacement")).toBe(true);
      });
    }
    expect(f.chosen()).toBe(valid ? candidate.id : old.id);
    if (valid) expect(f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE version_id=? AND status='active'")
      .values("book:"+candidate.id)).toEqual([["book:"+original.source_release_id]]);
    if (mode === "managed") {
      await f.add(candidate.id,"application/pdf",1);
      expect(f.db.query("SELECT publisher_id IS NULL FROM lifecycle_publications WHERE version_id=? AND status='active'")
        .values("book:"+candidate.id)).toEqual([[1]]);
    }
    expect(f.repo.assets.listAssetsByManifestation(old.id)).toHaveLength(1);
    if (historical) expect(f.db.query("SELECT 1 FROM lifecycle_transfers").get()).toBeNull();
  } finally { await f.close(); }
});

test("a local report cannot switch to a newly attached client during file selection", async () => {
  const f = await fixture("ebook", true);
  try {
    const old = f.manifestation(), asset = await f.add(old.id,"application/pdf");
    const repo = f.repo, bookId = f.book.id;
    const release = repo.bookReleases.get(asset.source_release_id!)!;
    const dir = path.join(f.root,"report");
    await fs.mkdir(dir);
    for (const name of ["first","second"]) await fs.writeFile(path.join(dir,name+".pdf"),"PDF "+name);
    const job = repo.jobs.schedule({type:"import",bookId,releaseId:release.id,payload:{userReportedIssue:true,basePath:dir}});
    const review = model(() => {
      repo.bookTorrents.reserve({infoHash:release.info_hash,bookId,clientId:"fixture",rootPath:f.root,rootToken:randomUUID(),
        layout:["first","second"].map(name=>({path:name+".pdf",size:Buffer.byteLength("PDF "+name)}))});
      repo.bookTorrents.attach(release.info_hash,release.id);
      return {selectedIndices:[0],confidence:1,reason:"Alternate file"};
    });
    await expect(processImportJob({db: repo.db,getSettings:()=>f.settings,modelProvider:review.provider,onLog(){}},job))
      .rejects.toThrow("Repair source changed during inspection");
    f.reopen();
    expect(f.chosen()).toBe(old.id);
    expect(f.repo.assets.findAssetByProducer(job.id)).toBeNull();
    expect(f.repo.assets.listManifestationsByBook(bookId)).toHaveLength(1);
  } finally { await f.close(); }
});

test("a restarted repair cannot replace the edition selected after approval", async () => {
  const f = await fixture("audio",true);
  try {
    const {repo,book} = f;
    const old = await f.add(f.manifestation().id,"audio/mpeg");
    const report = repo.jobs.schedule({type:"import",bookId:book.id,releaseId:old.source_release_id,
      payload:{userReportedIssue:true}});
    const candidate = f.pending(1, report.id);
    await f.add(candidate.id,"audio/mp4",0,{repairReviewJobId:report.id});
    const newer = f.manifestation();
    await f.add(newer.id,"audio/mp4");
    repo.assets.setManifestationPreference(newer.id,5);
    f.reopen();
    await f.review(report.id);
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    expect(f.chosen()).toBe(newer.id);
  } finally { await f.close(); }
});

test("overlapping book repairs commit the verified preference only once", async () => {
  const f = await fixture("audio", true);
  try {
    const { repo, book } = f;
    const original = await f.add(f.manifestation().id, "audio/mpeg");
    const report = repo.jobs.schedule({ type: "import", bookId: book.id, releaseId: original.source_release_id,
      payload: { userReportedIssue: true } });
    const candidate = f.pending(1, report.id);
    await f.add(candidate.id, "audio/mp4", 0, { repairReviewJobId: report.id });
    await Promise.all([f.review(report.id), f.review(report.id)]);
    expect(f.chosen()).toBe(candidate.id);
    f.reopen();
    expect(f.repo.assets.getManifestation(candidate.id)?.preferred_score).toBe(1);
    await f.review(report.id);
    expect(f.chosen()).toBe(candidate.id);
    expect(f.repo.assets.getManifestation(candidate.id)?.preferred_score).toBe(1);
  } finally { await f.close(); }
});

test("missing imported files retain the staged candidate rather than promoting or failing the primary import", async () => {
  const f = await fixture("ebook");
  try {
    const old = f.manifestation(); await f.add(old.id, "application/pdf");
    const candidate = f.pending();
    const asset = await f.add(candidate.id, "application/epub+zip");
    const files = f.repo.assets.getAssetFiles(asset.id);
    await fs.unlink(files[0]!.path);
    expect(await physicalFileProof(files)).toBeNull();
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    expect(f.repo.assets.listAssetsByManifestation(candidate.id)).toHaveLength(1);
    expect(f.chosen()).toBe(old.id);
  } finally { await f.close(); }
});

test("failure of an alternate recording does not rerank a saved publication", async () => {
  const f = await fixture();
  try {
    const choice = f.manifestation();
    await f.add(choice.id, "audio/mpeg");
    await f.add(f.manifestation().id, "audio/mp4");
    const alternate = await f.add(f.manifestation().id, "audio/mpeg");
    f.repo.bookReleases.setStatus(alternate.source_release_id!, "failed");
    expect(f.repo.assets.editions(f.book.id).audio?.manifestation.id).toBe(choice.id);
  } finally { await f.close(); }
});

test("a failed published ebook is withdrawn without selecting a fallback or restoring on recovery", async () => {
  const f = await fixture("ebook");
  try {
    const primary = f.manifestation(), asset = await f.add(primary.id, "application/pdf");
    const alternate = f.manifestation();
    await f.add(alternate.id, "application/epub+zip");
    f.repo.assets.setManifestationPreference(alternate.id, 10);
    expect(f.chosen()).toBe(primary.id);
    f.db.exec(`CREATE TEMP TRIGGER prevent_withdrawal BEFORE DELETE ON lifecycle_publications
      BEGIN SELECT RAISE(ABORT,'blocked withdrawal'); END;`);
    expect(() => f.repo.bookReleases.setStatus(asset.source_release_id!, "failed")).toThrow("blocked withdrawal");
    expect(f.repo.bookReleases.get(asset.source_release_id!)?.status).toBe("imported");
    expect(f.chosen()).toBe(primary.id);
    f.db.exec("DROP TRIGGER prevent_withdrawal");
    f.repo.bookReleases.setStatus(asset.source_release_id!, "failed", "Wrong imported ebook");
    expect(f.chosen()).toBeUndefined();
    expect(f.repo.assets.getManifestationWithContainers(alternate.id)).not.toBeNull();
    f.repo.bookReleases.setStatus(asset.source_release_id!, "imported");
    expect(f.chosen()).toBeUndefined();
  } finally { await f.close(); }
});

type QualityFixture = Awaited<ReturnType<typeof fixture>>;

function sourceFor(f:QualityFixture, writer:number, hash:string) {
  const release = f.repo.bookReleases.byInfoHash(hash)!;
  const source = f.repo.jobs.acquisitionParts.source(f.repo.jobs.getJob(writer)!,release.id);
  expect(source).toMatchObject({infoHash:hash,releaseId:release.id});
  return source!;
}

async function finishTransfer(client:MockBookTorrentClient, hash:string, bytes:Uint8Array) {
  const record = client.records.get(hash)!;
  await fs.writeFile(record.files[0]!.path,bytes);
  Object.assign(record.snapshot,{state:"seeding",complete:true,bytesDone:bytes.length});
}

test("RSS acquisition stages an ebook upgrade, download/import verifies and promotes it without changing audio or deleting old files", async () => {
  const f = await fixture("ebook");
  try {
    const old = f.manifestation(); await f.add(old.id, "application/epub+zip");
    const audio = f.repo.assets.addManifestation({ bookId: f.book.id, kind: "audio" });
    const bytes = Buffer.from("%PDF-1.4\nSame visual edition, intact pages.");
    const torrent = bencode.encode({ info: { name: "illustrated.pdf", length: bytes.length, "piece length": 16384, pieces: Buffer.alloc(20) } });
    const metadata = inspectMetainfo(torrent);
    const offer = { title: "A complete book Author English Original PDF", provider: "Fixture", guid: "quality-offer", url: "https://fixture.invalid/torrent",
      mediaType: "ebook" as const, sizeBytes: bytes.length, infoHash: metadata.infoHash, seeders: 5, leechers: 0, raw: {} };
    f.repo.registrationCache.put({ key: torrentCacheKeyFor({ provider: offer.provider, providerGuid: offer.guid, url: offer.url, infoHash: offer.infoHash }),
      provider: offer.provider, providerGuid: offer.guid, url: offer.url, infoHash: offer.infoHash, torrentBytes: torrent });
    const feed = feedIdentity({ name: "Fixture", baseUrl: "https://fixture.invalid/api" }, "ebook");
    f.repo.releaseInbox.ensureFeed(feed, "Fixture", "ebook", new Date().toISOString());
    const ids = f.repo.releaseInbox.ingest(feed, [offer], new Date().toISOString());
    const job = f.repo.jobs.schedule({ type: "acquire", bookId: f.book.id, payload: { bookId: f.book.id, media: ["ebook"], feedCandidateIds: ids, considerUpgrade: true } });
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"));
    const review = model([{ selections: [{ parts: [0], manifestation: { label: "Same illustrated edition", editionNote: null, language: "en" } }], confidence: 1, reason: "Same complete edition" }, good,
      { selectedIndices: [0], confidence: 1, reason: "Complete PDF" }, good]);
    const ctx = { db: f.repo.db, getSettings: () => f.settings, modelProvider: review.provider, bookTorrentClient: client, onLog() {} };
    await processAcquireJob(ctx, job);
    expect(client.adds).toHaveLength(1); expect(f.chosen()).toBe(old.id);
    const source = sourceFor(f,job.id,metadata.infoHash);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    await finishTransfer(client,metadata.infoHash,bytes);
    expect(f.repo.operations.signalTransfers("torrent:"+metadata.infoHash)).toBe(1);
    await processAcquireJob(ctx,job);
    expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
    expect(f.repo.jobs.listJobsByType("import")).toHaveLength(0);
    expect(f.chosen()).not.toBe(old.id);
    expect(f.repo.assets.listAssetsByManifestation(old.id)).toHaveLength(1);
    expect(f.repo.assets.getManifestation(audio.id)?.preferred_score).toBe(0);
    expect(f.db.query(`SELECT a.reason,a.status,s.reason,s.phase,m.item_id FROM lifecycle_acquisitions a
      JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
      JOIN lifecycle_release_sources s ON s.acquisition_id=a.id
      WHERE a.id=? AND s.release_id=?`).values("discovery:"+job.id,"book:"+source.releaseId))
      .toEqual([["upgrade","finished","upgrade","imported","ebook:" + f.book.id]]);
    expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(review.calls).toHaveLength(4);
  } finally { await f.close(); }
});

for (const at of ["queued", "search", "add", "lost-reply", "manual-after-lost", "pin", "renew", "second-reader", "one-shot",
  "handoff", "resume-read", "running", "late-reader"] as const) {
  test(`automatic book acquisition rechecks demand around external work: ${at}`, async () => {
    const f = await fixture("ebook");
    const search = spyOn(service, "runSearchBatch");
    try {
      const {repo,book} = f;
      const reader = repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader"});
      repo.catalog.recordRequest(book.id,reader.id);
      if (at === "second-reader") {
        const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
        repo.catalog.recordRequest(book.id,other.id);
      }
      const withdraw = () => expect(repo.catalog.withdrawRequest(book.id,reader.id)).toBe(true);
      const torrentBytes = bencode.encode({info:{name:"book.pdf",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const source = {provider:"Fixture",providerGuid:"edition",url:"https://fixture.invalid/edition",infoHash};
      repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
      search.mockImplementation(async () => {
        if (at === "search") withdraw();
        return {results:[{...source,title:"A complete book Author English PDF",mediaType:"ebook" as const,
          guid:"edition",sizeBytes:100,seeders:5,leechers:0,raw:{}}],failures:[]};
      });
      const review = model([{primaryQuery:"A complete book Author",alternateQuery:null},
        {selections:[{parts:[0]}],confidence:1,reason:"Complete edition"}]);
      const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"), "transmission:" + randomUUID());
      const ctx = {db: repo.db,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
      const add = client.ensureAdded.bind(client);
      client.ensureAdded = async input => {
        const ref = await add(input);
        if (at === "add" || at === "second-reader") withdraw();
        if (at === "lost-reply" || at === "manual-after-lost") throw new Error("Lost acknowledgement");
        return ref;
      };
      if (at === "one-shot") withdraw();
      let jobId = at === "one-shot" ? (await rpcContext(repo, rpcToken(repo, "admin"))
        .execute(libraryRouter.routes.acquire, { bookId:book.id,media:["ebook"] })).jobId
        : service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]).jobId;
      if (at === "queued" || at === "renew") withdraw();
      if (at === "pin") {
        f.db.exec(`CREATE TRIGGER reject_pin BEFORE UPDATE OF state_json ON operations
          WHEN NEW.kind='acquire' AND json_type(NEW.state_json,'$.selection.adding')='object'
          BEGIN SELECT raise(ABORT,'pin interrupted'); END`);
        await expect(operationDispatcher(ctx)()).rejects.toThrow("pin interrupted");
        expect(f.db.query("SELECT 1 FROM lifecycle_admissions").get()).toBeNull();
        withdraw();
        f.db.exec("DROP TRIGGER reject_pin; UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      }
      if (at === "renew") {
        expect(repo.jobs.getJobStatus(jobId)).toBe("cancelled");
        repo.catalog.recordRequest(book.id,reader.id);
        const renewed = service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]).jobId;
        expect(renewed).not.toBe(jobId);
        expect(service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]).jobId).toBe(renewed);
        jobId = renewed;
      }
      if (at === "lost-reply" || at === "manual-after-lost") {
        await expect(operationDispatcher(ctx)()).rejects.toThrow("Lost acknowledgement");
        if (at === "manual-after-lost") repo.settings.setJsonState(bookManualSelectionKey(book.id,"ebook"),
          {releaseId:999,releaseTitle:"A different edition",selectedAt:new Date().toISOString()});
        else withdraw();
        f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      }
      if (at === "resume-read" || at === "handoff") {
        const inspect = client.inspect.bind(client);
        let reads = 0;
        client.inspect = async ref => {
          const snapshot = await inspect(ref);
          if (++reads === (at === "handoff" ? 1 : 2)) withdraw();
          return snapshot;
        };
      }
      const run = () => operationDispatcher({...ctx,db: f.db})();
      if (at === "add" || at === "handoff" || at === "search") {
        await expect(run()).rejects.toBeInstanceOf(LostLease);
        if (at !== "search") {
          expect(repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id!)?.stage).toBe("settle-add");
          expect(await run()).toBe(true);
        }
      } else expect(await run()).toBe(at !== "queued" && at !== "pin");
      const observe = at === "running" || at === "late-reader";
      const wanted = observe || at === "second-reader" || at === "one-shot" || at === "renew";
      expect(repo.jobs.getJobStatus(jobId)).toBe(wanted ? "queued" : "cancelled");
      expect(search).toHaveBeenCalledTimes(at === "queued" ? 0 : 1);
      expect(client.adds).toHaveLength(at === "queued" || at === "search" || at === "pin" ? 0 : 1);
      expect(client.resumes).toHaveLength(wanted ? 1 : 0);
      expect(repo.jobs.listJobsByType("download")).toHaveLength(0);
      if (wanted) sourceFor(f,jobId,infoHash);
      if (observe) {
        const release = repo.bookReleases.byInfoHash(infoHash)!;
        withdraw();
        if (at === "late-reader") repo.catalog.recordRequest(book.id,reader.id);
        const tick = () => operationDispatcher({...ctx,db: f.db})();
        expect(await tick()).toBe(true);
        if (at === "late-reader") {
          expect(repo.jobs.getJobStatus(jobId)).toBe("queued");
          expect(client.controls).toEqual([]);
          expect(service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]).jobId).toBe(jobId);
          expect(await tick()).toBe(true);
          expect(client.resumes).toEqual([infoHash]);
          expect(repo.operations.signalTransfers("torrent:" + infoHash)).toBe(1);
          return;
        }
        expect(repo.jobs.getJobStatus(jobId)).toBe("cancelled");
        expect(client.controls).toEqual([]);
        expect(client.resumes).toEqual([infoHash]);
        expect(repo.catalog.getBook(book.id)?.ebookStatus).toBe("wanted");
        expect(repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([release.id]);
        expect(repo.assets.listAssetsByBook(book.id)).toEqual([]);
        if (at === "running") {
          repo.catalog.recordRequest(book.id,reader.id);
          const upstream = spyOn(globalThis,"fetch").mockResolvedValue(new Response(torrentBytes));
          try {
            const next = service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]).jobId;
            const again = model([{primaryQuery:"A complete book Author",alternateQuery:null},
              {selections:[{parts:[0]}],confidence:1,reason:"Complete edition"}]);
            await operationDispatcher({...ctx,modelProvider:again.provider})();
            expect(repo.jobs.getJobStatus(next)).toBe("queued");
            sourceFor(f,next,infoHash);
            expect(repo.jobs.listReleaseDownloadJobs(release.id)).toHaveLength(2);

            expect(client.resumes).toEqual([infoHash]);
            expect(client.adds).toEqual([infoHash]);
          } finally { upstream.mockRestore(); }
        }
        return;
      }

      if (at === "add" || at === "lost-reply" || at === "manual-after-lost") {
        const release = repo.bookReleases.byInfoHash(infoHash)!;
        expect(release.status).toBe("cancelled");
        expect(repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([release.id]);
        expect(f.db.query("SELECT json_array_length(value_json,'$.users') FROM lifecycle_admissions").values()).toEqual([[0]]);
      }
      expect(repo.catalog.claims(repo.catalog.getBook(book.id)!)).toHaveLength(at === "second-reader" || at === "renew" || at === "manual-after-lost" ? 1 : 0);
    } finally { search.mockRestore(); await f.close(); }
  });
}

test.each(["audio", "ebook", "mismatched audio", "lost both"] as const)("mixed book registration recovery: %s", async scenario => {
  const media = scenario === "ebook" ? "ebook" : "audio";
  const f = await fixture("ebook", true);
  const search = spyOn(service, "runSearchBatch");
  const offline = spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected fetch"));
  try {
    const bookId = f.book.id;
    const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
    f.repo.catalog.recordRequest(bookId, reader.id);
    const offer = (name: string) => {
      const torrentBytes = bencode.encode({ info: { name, length: 100, "piece length": 16384, pieces: Buffer.alloc(20) } });
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const source = { provider: "Fixture", providerGuid: name, url: "https://fixture.invalid/" + name, infoHash };
      f.repo.registrationCache.put({ ...source, key: torrentCacheKeyFor(source), torrentBytes });
      return { ...source, title: "A complete book Author English " + name, guid: name, sizeBytes: 100 };
    };
    const ebook = offer("original.pdf");
    const audio = scenario === "lost both" ? offer("original.mp3") : null;
    search.mockImplementation(async (_, request) => ({
      results: request.media === "audio"
        ? audio ? [{ ...audio, mediaType:"audio" as const, seeders:5, leechers:0, raw:{} }] : []
        : [{ ...ebook, mediaType: "ebook" as const, seeders: 5, leechers: 0, raw: {} }],
      failures: [],
    }));
    const query = { primaryQuery: "A complete book Author", alternateQuery: null };
    const picked = { selections: [{ parts: [0] }], confidence: 1, reason: "Complete edition" };
    const review = model([query, ...(audio ? [picked] : []), query, picked]);
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"),audio ? "transmission:"+randomUUID() : undefined);
    if (audio) client.beforeAdd = () => { client.failAddReplyOnce = true; };
    const context = () => ({ db: f.repo.db, getSettings: () => f.settings, modelProvider: review.provider,
      bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
    const audioJob = service.admitBookFormats(forBookAdmission(f.repo), bookId, ["audio", "ebook"]).jobId;
    const parent = service.admitBookFormats(forBookAdmission(f.repo),bookId,["ebook"]).jobId;
    expect(parent).not.toBe(audioJob);
    f.db.run("UPDATE jobs SET max_attempts=1 WHERE id IN (?,?)", [parent,audioJob]);
    if (audio) await expect(operationDispatcher(context())()).rejects.toThrow("Lost add acknowledgment");
    else expect(await operationDispatcher(context())()).toBe(true);
    client.failAddReplyOnce = true;
    await expect(operationDispatcher(context())()).rejects.toThrow("Lost add acknowledgment");
    const run = f.repo.jobs.getJobExecution(parent)!.run_id;
    const failed = f.repo.operations.get(run)!;
    expect(failed.status).toBe("failed");
    if (audio) {
      const audioRun = f.repo.jobs.getJobExecution(audioJob)!.run_id;
      expect(JSON.parse(f.repo.operations.get(audioRun)!.state_json!).selection.adding.cache.infoHash).toBe(audio.infoHash);
      expect(JSON.parse(failed.state_json!).selection.adding.cache.infoHash).toBe(ebook.infoHash);
      const users = (infoHash:string) => f.repo.registrations.state({clientId:client.id,infoHash}).users;
      expect(users(audio.infoHash)).toHaveLength(1);
      expect(users(ebook.infoHash)).toHaveLength(1);
      expect(f.repo.catalog.withdrawRequest(bookId,reader.id)).toBe(true);
      const settle = async (id=run) => {
        f.reopen();
        expect(f.repo.operations.get(id)?.stage).toBe("settle-add");
        await tickJob(context(),id===audioRun ? audioJob : parent);
      };
      await settle(audioRun);
      expect(f.repo.jobs.getJobStatus(audioJob)).toBe('cancelled');
      const pending = f.repo.operations.get(run)!;
      expect(JSON.parse(pending.state_json!).selection.adding.cache.infoHash).toBe(ebook.infoHash);
      expect(users(audio.infoHash)).toEqual([]);
      expect(users(ebook.infoHash)).toHaveLength(1);
      const inspect = spyOn(client,"inspect").mockRejectedValueOnce(new Error("client disconnected"));
      await expect(settle()).rejects.toThrow("client disconnected");
      expect(f.repo.operations.get(run)).toMatchObject({status:"failed",state_json:pending.state_json});
      expect(users(ebook.infoHash)).toHaveLength(1);
      f.repo.jobs.retry(parent);
      expect(f.repo.jobs.bookReservations(bookId,["audio","ebook"])).toEqual([]);
      await settle();
      expect(inspect.mock.calls.map(([ref]) => ref.nativeId)).toEqual([ebook.infoHash,ebook.infoHash]);
      expect(users(ebook.infoHash)).toEqual([]);
      expect(f.repo.jobs.getJobStatus(parent)).toBe("cancelled");
      expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
      expect(client.adds.sort()).toEqual([audio.infoHash,ebook.infoHash].sort());
      expect(search).toHaveBeenCalledTimes(2);
      return;
    }
    expect(JSON.parse(failed.state_json!).audio).toBeUndefined();
    expect(JSON.parse(failed.state_json!).selection.adding.cache.infoHash).toBe(ebook.infoHash);
    const other = offer(media === "audio" ? "separate.mp3" : "separate.pdf");
    // A normal ebook request rejoins the unresolved add. Select a distinct copy to create a competing writer.
    const owner = media === "ebook"
      ? queueBookSelection(forQueueBookSelection(f.repo),{bookId,mediaType:media,parts:[{...other,mediaType:media}]}).jobId
      : service.admitBookFormats(forBookAdmission(f.repo),bookId,[media]).jobId;
    expect(owner).not.toBe(parent);
    search.mockResolvedValue({results:[{...other,mediaType:media,seeders:5,leechers:0,raw:{}}],failures:[]});
    await processAcquireJob({...context(),modelProvider:model([query,picked]).provider},f.repo.jobs.getJob(owner)!);
    sourceFor(f,owner,other.infoHash);
    const searches = search.mock.calls.length;
    f.reopen();
    if (scenario === "mismatched audio")
      expect(f.db.run("UPDATE operations SET state_json=json_set(state_json,'$.attachment.attached.parts[0].hash',?) WHERE id=?",
        [ebook.infoHash,f.repo.jobs.getJobExecution(owner)!.run_id]).changes).toBe(1);
    if (scenario === "ebook") {
      expect(() => f.repo.jobs.retry(parent)).toThrow("Another job already owns this item");
      expect(f.repo.operations.get(run)).toMatchObject({ status: "failed", state_json: failed.state_json });
      expect(f.repo.jobs.getJobStatus(owner)).toBe("queued");
      return;
    }
    expect(service.admitBookFormats(forBookAdmission(f.repo), bookId, ["ebook"]).jobId).toBe(parent);
    expect(f.repo.jobs.bookReservations(bookId, ["audio"])!.map(row => row.job)).toEqual([owner]);
    expect(f.repo.jobs.reservationWanted(parent, "audio:" + bookId)).toBe(false);
    expect(f.repo.jobs.reservationWanted(parent, "ebook:" + bookId)).toBe(true);
    await tickJob(context(),parent);
    expect(f.repo.jobs.getJobStatus(parent)).toBe("queued");
    expect(f.repo.jobs.getJobStatus(owner)).toBe("queued");
    sourceFor(f,parent,ebook.infoHash);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(3);
    expect(search).toHaveBeenCalledTimes(searches);
    expect(client.adds).toEqual([ebook.infoHash, other.infoHash]);
  } finally { offline.mockRestore(); search.mockRestore(); await f.close(); }
});

for (const outcome of ["blocked", "changed-location", "manual-hold", "listing-replaced"] as const) {
  test(`book registration reconciles a lost acknowledgement before changing course: ${outcome}`, async () => {
    const f = await fixture("ebook");
    try {
      const old = f.manifestation();
      await f.add(old.id, "application/epub+zip");
      const feed = feedIdentity({name:"Fixture",baseUrl:"https://fixture.invalid/api"},"ebook");
      f.repo.releaseInbox.ensureFeed(feed,"Fixture","ebook",new Date().toISOString());
      const torrentBytes = bencode.encode({info:{name:"book.pdf",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const source = {provider:"Fixture",providerGuid:"edition",url:"https://fixture.invalid/edition",infoHash};
      f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
      const ids = f.repo.releaseInbox.ingest(feed,[{...source,title:"A complete book Author English PDF",
        infoHash: outcome === "listing-replaced" ? null : infoHash,
        guid:"edition",mediaType:"ebook", sizeBytes:100,seeders:5,leechers:0,raw:{guid:"edition"}}],new Date().toISOString());
      const job = f.repo.jobs.schedule({type:"acquire",bookId:f.book.id,payload:{
        bookId:f.book.id,media:["ebook"],feedCandidateIds:ids,considerUpgrade:true,
      }});
      const review = model([{selections:[{parts:[0]}],confidence:1,reason:"Complete edition"},good]);
      const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"), "transmission:" + randomUUID());
      const ctx = {db: f.repo.db,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
      const add = client.ensureAdded.bind(client);
      client.ensureAdded = async input => { await add(input); throw new Error("Lost acknowledgement"); };
      await expect(operationDispatcher(ctx)()).rejects.toThrow("Lost acknowledgement");
      const protections = () => f.db.query(`SELECT json_array_length(value_json, '$.users')
        FROM lifecycle_admissions`).values();
      expect(protections()).toEqual([[1]]);
      expect(f.repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([]);
      if (outcome === "listing-replaced") {
        const changed = bencode.encode({info:{name:"different.pdf",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
        f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes:changed,infoHash:inspectMetainfo(changed).infoHash});
      } else if (outcome === "manual-hold") {
        f.repo.settings.setJsonState(bookManualSelectionKey(f.book.id,"ebook"), {selectedAt:new Date().toISOString()});
      } else {
        const admin = f.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
        const torrent = new TorrentRecordsRepo(f.db).get(client.id,infoHash)!;
        f.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:torrent.id,reason:"Defective"},admin.id);
      }
      if (outcome === "changed-location") client.records.get(infoHash)!.snapshot.location.relativePath = "foreign";
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      const tick = operationDispatcher({...ctx,db: f.db});
      if (outcome === "listing-replaced") {
        expect(await tick()).toBe(true);
        expect(client.adds).toEqual([infoHash]);
        sourceFor(f,job.id,infoHash);
        expect(client.resumes).toEqual([infoHash]);
        expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
        expect(protections()).toEqual([[0]]);
        return;
      }
      if (outcome === "changed-location") {
        await expect(tick()).rejects.toThrow("identity or layout");
        expect(protections()).toEqual([[1]]);
        expect(f.repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([]);
      } else {
        expect(await tick()).toBe(true);
        const record = f.repo.bookReleases.byInfoHash(infoHash);
        expect(record).toMatchObject({status:"cancelled",book_id:f.book.id});
        expect(f.repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([record!.id]);
        expect(protections()).toEqual([[0]]);
        expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
      }
      expect(client.adds).toEqual([infoHash]);
      expect(client.resumes).toEqual([]);
      expect(f.repo.jobs.listJobsByType("download")).toHaveLength(0);
      expect(f.chosen()).toBe(old.id);
      if (outcome === "manual-hold") {
        const upstream = spyOn(globalThis, "fetch").mockResolvedValue(new Response(torrentBytes));
        try {
          const manual = queueBookSelection(forQueueBookSelection(f.repo),{bookId:f.book.id,mediaType:"ebook",parts:[
            {...source,guid:source.providerGuid,sizeBytes:100,mediaType:"ebook",title:"A complete book Author English PDF"}]});
          await processAcquireJob({...ctx,db: f.repo.db},f.repo.jobs.getJob(manual.jobId)!);
          sourceFor(f,manual.jobId,infoHash);
          expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
          expect(client.adds).toEqual([infoHash]);
        } finally { upstream.mockRestore(); }
      }
    } finally { await f.close(); }
  });
}

for (const stage of ["observe-transfer", "inspect"]) {
  test.each(["automatic", "fixed", "manual hold before replacement"])("a book blocked during " + stage + " recovers once: %s", async mode => {
    const f = await fixture("audio", true);
    const search = spyOn(service, "runSearchBatch");
    try {
      const admin = f.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
      f.repo.catalog.recordRequest(f.book.id, admin.id);
      const offers = ["original", "backup"].map(guid => {
        const torrentBytes = bencode.encode({info:{name:guid+".m4b",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
        const infoHash = inspectMetainfo(torrentBytes).infoHash;
        const source = {provider:"Fixture",providerGuid:guid,url:"https://fixture.invalid/"+guid,infoHash};
        f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
        return {...source,title:"A complete book Author English Unabridged "+guid+" M4B",
          guid,mediaType:"audio" as const,sizeBytes:100,seeders:5,leechers:0,raw:{}};
      });
      search.mockResolvedValue({results:offers,failures:[]});
      const fixed = mode === "fixed";
      const selections = fixed ? [{parts:[0],audioEdition:"narrated"}] : [{parts:[0]},{parts:[1]}];
      const review = model([{primaryQuery:"A complete book Author",alternateQuery:null},
        {selections,confidence:1,reason:"Complete readings"}]);
      const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"), "transmission:"+randomUUID());
      const step = () => operationDispatcher({db: f.repo.db,getSettings:()=>f.settings,modelProvider:review.provider,
        bookTorrentClient:client,downloadNetworkAvailable:async () => true,onLog() {}})();
      const parent = fixed ? queueAudioEditionRequest(forQueueAudioEditionRequest(f.repo),f.book.id,"narrated").jobId!
        : service.admitBookFormats(forBookAdmission(f.repo),f.book.id,["audio"]).jobId;
      expect(await step()).toBe(true);
      expect(f.repo.jobs.getJobStatus(parent)).toBe("queued");
      const id = f.repo.jobs.getJobExecution(parent)!.run_id;
      const hash = client.adds[0]!;
      const snapshot = client.records.get(hash)!.snapshot;
      const source = sourceFor(f,parent,hash);
      if (stage === "inspect") {
        Object.assign(snapshot, {complete:true,state:"seeding",bytesDone:100});
        expect(f.repo.operations.signalTransfers("torrent:" + hash)).toBe(1);
        spyOn(client, "files").mockRejectedValueOnce(new Error("Interrupted inspection"));
        await expect(step()).rejects.toThrow("Interrupted inspection");
        f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
      }
      expect(f.repo.operations.get(id)?.stage).toBe(stage);
      const torrent = new TorrentRecordsRepo(f.db).get(client.id,hash)!;
      f.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:torrent.id,reason:"Defective"},admin.id);
      f.reopen();
      const key = bookManualSelectionKey(f.book.id,"audio");
      const hold = {releaseTitle:"Manual selection",selectedAt:new Date().toISOString()};
      if (mode === "manual hold before replacement") f.repo.settings.setJsonState(key,hold);
      if (stage === "observe-transfer") expect(f.repo.operations.signalTransfers("torrent:" + hash)).toBe(1);
      expect(await step()).toBe(true);
      expect(f.repo.jobs.listJobsByType("acquire").map(job=>job.id)).toEqual([parent]);
      expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
      if (mode === "manual hold before replacement") expect(f.repo.settings.getJsonState<typeof hold>(key)).toEqual(hold);
      else {
        expect(f.repo.bookReleases.get(source.releaseId)?.status).toBe("failed");
        expect(f.repo.activityReads.decisions([parent]).get(parent)?.filter(d=>d.reason==="blocked").map(d=>d.outcome))
          .toEqual([fixed ? "stop" : "next"]);
      }
      expect(client.adds).toEqual(mode === "automatic" ? [hash, offers.find(offer => offer.infoHash !== hash)!.infoHash] : [hash]);
      expect(client.resumes).toEqual(client.adds);
      expect(search).toHaveBeenCalledTimes(1);
      expect(review.calls).toHaveLength(2);
    } finally { search.mockRestore(); await f.close(); }
  });
}

test.each(["complete", "manual", "truncated", "explicit parent retry", "return after parent failure", "lost first add"])(
  "initial multipart waits for every import across a lost add acknowledgement: %s", async scenario => {
  const f = await fixture("ebook", true);
  const search = spyOn(service, "runSearchBatch");
  const offline = spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected fetch outside the registration cache"));
  try {
    const firstLost = scenario === "lost first add";
    if (firstLost) f.reopen();
    const bytes = Buffer.from("%PDF-1.4\nA complete book.");
    const offers = ["first", "second"].map(guid => {
      const torrentBytes = bencode.encode({ info: { name: guid + ".pdf", length: bytes.length,
        "piece length": 16384, pieces: Buffer.alloc(20) } });
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const source = { provider: "Fixture", providerGuid: guid, url: "https://fixture.invalid/" + guid, infoHash };
      f.repo.registrationCache.put({ ...source, key: torrentCacheKeyFor(source), torrentBytes });
      return { ...source, guid, title: "A complete book Author English " + guid + " PDF", mediaType: "ebook" as const,
        sizeBytes: bytes.length, seeders: 10, leechers: 0, raw: {} };
    });
    search.mockResolvedValue({ results: offers, failures: [] });
    const review = model([{ primaryQuery: "A complete book Author", alternateQuery: null },
      { selections: [{ parts: [0, 1] }], confidence: 1, reason: "Both volumes" },
      ...offers.map(offer => ({ selectedIndices: [0], confidence: 1, reason: offer.guid }))]);
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"));
    const context = () => ({ db: f.repo.db, getSettings: () => f.settings, modelProvider: review.provider,
      bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
    const tick = () => operationDispatcher(context())();
    const [first, second] = offers.map(offer => offer.infoHash);
    const submissions: string[] = [];
    client.beforeAdd = hash => {
      submissions.push(hash);
      if (hash === (firstLost ? first : second)) client.failAddReplyOnce = true;
    };
    const parent = service.admitBookFormats(forBookAdmission(f.repo), f.book.id, ["ebook"]).jobId;
    const run = f.repo.jobs.getJobExecution(parent)!.run_id;
    const exhausted = scenario === "explicit parent retry" || scenario === "return after parent failure";
    if (exhausted) f.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [parent]);
    await expect(tick()).rejects.toThrow("Lost add acknowledgment");
    expect(client.adds).toEqual(firstLost ? [first] : [first,second]);
    expect(client.resumes).toEqual([]);
    f.reopen();
    expect(JSON.parse(f.repo.operations.get(run)!.state_json!).selection.adding)
      .toMatchObject({part:firstLost ? 0 : 1,cache:{infoHash:firstLost ? first : second}});
    if (!firstLost) expect(sourceFor(f,parent,first!).sequenceInManifestation).toBe(0);
    if (exhausted) {
      expect(f.repo.jobs.getJobStatus(parent)).toBe("failed");
      if (scenario === "explicit parent retry") expect(f.repo.jobs.retry(parent).status).toBe("queued");
      const reader = f.repo.identity.upsertUser({provider:"local",providerUserId:"next",username:"next"});
      f.repo.catalog.recordRequest(f.book.id,reader.id);
      expect(service.admitBookFormats(forBookAdmission(f.repo),f.book.id,["ebook"]).jobId).toBe(parent);
    }
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
    expect(await tick()).toBe(true);
    expect(f.repo.jobs.getJobExecution(parent)!.run_id).toBe(run);
    const [a,b] = offers.map(o=>sourceFor(f,parent,o.infoHash));
    expect(b).toMatchObject({manifestationId:a!.manifestationId,sequenceInManifestation:1});
    const key = "book:"+a!.manifestationId;
    expect(f.repo.jobs.acquisitionParts.get(key)?.slots.map(s=>[s.writer,s.transfer]))
      .toEqual([[parent,a!.transfer!],[parent,b!.transfer!]]);
    await finishTransfer(client,first!,bytes);
    expect(f.repo.operations.signalTransfers("torrent:"+first)).toBe(1);
    expect(await tick()).toBe(true);
    f.reopen();
    expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
    expect(f.repo.assets.reviews.get(key,"upgrade")).toMatchObject({status:"staged",parts:2,baseline:null,preflight:null});
    const incumbent = scenario === "manual" ? f.manifestation() : null;
    if (incumbent) await f.add(incumbent.id,"application/pdf");
    await finishTransfer(client,second!,bytes);
    expect(f.repo.operations.signalTransfers("torrent:"+second)).toBe(1);
    if (scenario === "truncated") {
      const files = client.files.bind(client);
      client.files = async ref => {
        if (ref.nativeId === second) {
          const asset = f.repo.assets.listAssetsByManifestation(a!.manifestationId!)[0]!;
          await fs.truncate(f.repo.assets.getAssetFiles(asset.id)[0]!.path,10);
        }
        return files(ref);
      };
    }
    expect(await tick()).toBe(true);
    expect(f.repo.jobs.getJobStatus(parent)).toBe("succeeded");
    const edition = f.repo.assets.getManifestation(a!.manifestationId!)!;
    expect(f.repo.assets.listAssetsByManifestation(edition.id).map(asset => asset.sequence_in_manifestation)).toEqual([0, 1]);
    expect(Boolean(f.repo.assets.getManifestationWithContainers(edition.id))).toBe(scenario !== "truncated");
    const promoted = scenario === "complete" || exhausted || firstLost;
    expect(f.repo.assets.reviews.get(key, "upgrade")).toMatchObject({ status: promoted ? "active" : "retained", assessment: null });
    expect(edition.preferred_score).toBe(scenario === "truncated" ? PENDING_EDITION_SCORE : incumbent ? -1 : 0);
    expect(f.repo.assets.editions(f.book.id).ebook?.manifestation.id).toBe(promoted ? edition.id : incumbent?.id);
    expect(review.calls).toHaveLength(4);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.jobs.listJobsByType("acquire").map(job=>job.id)).toEqual([parent]);
    expect(submissions).toEqual([first, second]);
    expect(client.adds).toEqual([first, second]);
    expect(search).toHaveBeenCalledTimes(1);
  } finally { offline.mockRestore(); search.mockRestore(); await f.close(); }
});

test.each(["same","changed","changed-later","lost-add","absent-add","old partial selection",
  "live request","repeated withdrawal","interrupted import","missing producer","failed observer",
  "wrong writer","missing release","reordered hold",
  "manual join","single part","changed manual","reversed manual","different offer"])("multipart ownership survives restart: %s", async scenario => {
  const f = await fixture("ebook", scenario === "old partial selection" ? "converted" : true);
  const search = spyOn(service, "runSearchBatch");
  const upstream = spyOn(globalThis, "fetch");
  try {
    const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
    const bytes = Buffer.from("%PDF-1.4\nA complete book.");
    const descriptors = new Map<string, Uint8Array>();
    const offer = (guid: string) => {
      const torrentBytes = bencode.encode({ info: { name: guid + ".pdf", length: bytes.length,
        "piece length": 16384, pieces: Buffer.alloc(20) } });
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const url = "https://fixture.invalid/" + guid;
      descriptors.set(url, torrentBytes);
      return { provider: "Fixture", url, guid, infoHash, title: "A complete book Author English " + guid + " PDF",
        mediaType: "ebook" as const, sizeBytes: bytes.length, seeders: 10, leechers: 0, raw: {} };
    };
    const offers = ["first", "second"].map(offer);
    upstream.mockImplementation((async input => {
      const descriptor = descriptors.get(String(input));
      if (!descriptor) throw new Error("Unexpected fetch");
      return new Response(descriptor);
    }) as typeof fetch);
    search.mockResolvedValue({results:offers,failures:[]});
    const reviewer = () => model([{primaryQuery:"A complete book Author",alternateQuery:null},
      {selections:[{parts:[0,1]}],confidence:1,reason:"Both volumes"},
      ...offers.map(({guid})=>({selectedIndices:[0],confidence:1,reason:guid}))]);
    let review = reviewer();
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"),"transmission:"+randomUUID());
    const tick = () => operationDispatcher({db: f.repo.db,getSettings:()=>f.settings,modelProvider:review.provider,
      bookTorrentClient:client,downloadNetworkAvailable:async()=>true,onLog(){}})();
    const request = () => {
      f.repo.catalog.recordRequest(f.book.id,reader.id);
      return service.admitBookFormats(forBookAdmission(f.repo),f.book.id,["ebook"]).jobId;
    };
    const hashes = offers.map(o=>o.infoHash);
    const [first,second] = hashes;
    const interrupted = scenario === "absent-add" || scenario === "lost-add";
    const original = request();
    const run = f.repo.jobs.getJobExecution(original)!.run_id;
    const due = () => f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
    if (interrupted) {
      client.beforeAdd = hash => {
        if (hash !== second) return;
        if (scenario === "absent-add") throw Error("Stopped before send");
        client.failAddReplyOnce = true;
      };
      await expect(tick()).rejects.toThrow(scenario === "absent-add" ? "Stopped before send" : "Lost add acknowledgment");
      client.beforeAdd = () => {};
      expect(client.resumes).toEqual([]);
      expect(f.repo.bookReleases.byInfoHash(second!)).toBeNull();
    } else expect(await tick()).toBe(true);
    const initial = sourceFor(f,original,first!);
    const version = "book:"+initial.manifestationId;
    f.reopen();
    expect(f.repo.jobs.acquisitionParts.get(version)?.slots.map(s=>s.writer)).toEqual([original,interrupted ? null : original]);
    let writer = original;
    const signal = () => expect(f.repo.operations.signalTransfers("torrent:"+first)).toBe(1);
    const withdraw = async () => {
      expect(f.repo.catalog.withdrawRequest(f.book.id,reader.id)).toBe(true);
      if (interrupted) due();
      expect(await tick()).toBe(true);
      expect(f.repo.jobs.getJobStatus(writer)).toBe("cancelled");
      expect(client.controls).toEqual([]);
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      expect(f.repo.bookReleases.byInfoHash(first!)?.status).toBe("cancelled");
      if (scenario === "absent-add") expect(f.repo.bookReleases.byInfoHash(second!)).toBeNull();
      else expect(f.repo.bookReleases.byInfoHash(second!)?.status).toBe("cancelled");
      f.reopen();
      expect(f.repo.jobs.bookReservations(f.book.id,["ebook"])).toEqual([]);
    };
    if (scenario === "failed observer") {
      f.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?",[writer]);
      const location = client.records.get(first!)!.snapshot.location;
      const originalPath = location.relativePath;
      location.relativePath = "foreign";
      signal();
      await expect(tick()).rejects.toThrow("Torrent observation changed identity or layout");
      expect(f.repo.jobs.getJobStatus(writer)).toBe("failed");
      f.reopen();
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
      expect(client.adds).toEqual(hashes);
      location.relativePath = originalPath;
      expect(request()).toBe(writer);
      expect(await tick()).toBe(true);
      expect(f.repo.jobs.getJobExecution(writer)!.run_id).toBe(run);
    }
    const changedHold = scenario === "wrong writer" || scenario === "missing release" || scenario === "reordered hold";
    const fullJoin = scenario === "manual join" || changedHold;
    if (fullJoin || scenario === "reversed manual" || scenario === "different offer" ||
        scenario === "single part" || scenario === "changed manual") {
      const selected = scenario === "reversed manual" ? [...offers].reverse() :
        scenario === "single part" ? offers.slice(0,1) :
        scenario === "different offer" ? [offers[0]!,offer("other")] : offers;
      if (scenario === "changed manual") descriptors.set(offers[1]!.url,descriptors.get(offer("changed").url)!);
      const manual = queueBookSelection(forQueueBookSelection(f.repo),{bookId:f.book.id,mediaType:"ebook",parts:selected});
      const join = () => processAcquireJob({db: f.repo.db,getSettings:()=>f.settings,bookTorrentClient:client,onLog(){}},
        f.repo.jobs.getJob(manual.jobId)!);
      if (scenario === "single part") {
        await join();
        expect(f.repo.jobs.manuallyJoined(original,f.book.id,"ebook")).toBe(false);
        expect(f.repo.settings.getJsonState(bookManualSelectionKey(f.book.id,"ebook"))).toMatchObject({releaseId:initial.releaseId});
        await withdraw();
        expect(client.adds).toEqual(hashes);
        return;
      }
      if (!fullJoin) {
        await expect(join()).rejects.toThrow(scenario === "changed manual" ? "changed identity" : "different edition");
        expect(f.db.query("SELECT 1 FROM lifecycle_events WHERE event='manual-join'").all()).toEqual([]);
        expect(f.repo.jobs.manuallyJoined(original,f.book.id,"ebook")).toBe(false);
        expect(f.repo.settings.getJsonState(bookManualSelectionKey(f.book.id,"ebook"))).toBeNull();
        expect(client.adds).toEqual(hashes);
        return;
      }
      await join();
      expect(f.repo.jobs.getJobStatus(manual.jobId)).toBe("succeeded");
      f.reopen();
      expect(f.repo.jobs.manuallyJoined(original,f.book.id,"ebook")).toBe(true);
      expect(f.repo.jobs.manuallyJoined(manual.jobId,f.book.id,"ebook")).toBe(false);
      const last = sourceFor(f,original,second!).releaseId;
      const key = bookManualSelectionKey(f.book.id,"ebook");
      const hold = {releaseId:last,writerJobId:original,releaseIds:[initial.releaseId,last]};
      expect(f.repo.settings.getJsonState(key)).toMatchObject(hold);
      expect(f.repo.catalog.withdrawRequest(f.book.id,reader.id)).toBe(true);
      expect(await tick()).toBe(true);
      expect(f.repo.jobs.getJobStatus(original)).toBe("queued");
      if (scenario === "wrong writer") f.repo.settings.setJsonState(key,{...hold,writerJobId:manual.jobId});
      if (scenario === "missing release") f.repo.settings.setJsonState(key,{...hold,releaseIds:[last]});
      if (scenario === "reordered hold")
        f.repo.settings.setJsonState(key,{...hold,releaseIds:[last,initial.releaseId],releaseId:initial.releaseId});
    }
    const restart = scenario === "interrupted import" || scenario === "missing producer";
    if (scenario === "live request" || restart) {
      expect(request()).toBe(writer);
      expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(1);
    } else if (!fullJoin && scenario !== "failed observer") {
      for (let cycle=0; cycle<(scenario === "repeated withdrawal" ? 2 : 1); cycle++) {
        await withdraw();
        if (scenario === "old partial selection") {
          f.db.exec(`INSERT INTO app_state(key,value_json,updated_at)
            SELECT 'book-quality-' || purpose || ':' || (value_json ->> '$.candidateId'),value_json,updated_at
            FROM lifecycle_publication_reviews;
            DROP TABLE lifecycle_publication_reviews;
            UPDATE lifecycle_installation SET revision=48`);
          f.reopen(true);
        }
        if (interrupted) expect(f.db.run("DELETE FROM lifecycle_rankings").changes).toBeGreaterThan(0);
        review = reviewer();
        const next = request();
        expect(next).not.toBe(writer);
        writer = next;
        if (scenario.startsWith("changed")) {
          descriptors.set(offers[scenario==="changed" ? 0 : 1]!.url,descriptors.get(offer("different").url)!);
          await expect(tick()).rejects.toThrow("Returning book part changed identity");
          for (const hash of hashes) expect(f.repo.bookReleases.byInfoHash(hash)?.status).toBe("cancelled");
          expect(client.adds).toEqual(hashes);
          return;
        }
        expect(await tick()).toBe(true);
      }
    }
    const sources = hashes.map(hash=>sourceFor(f,writer,hash));
    expect(sources.map(s=>s.sequenceInManifestation)).toEqual([0,1]);
    expect(sources[1]!.manifestationId).toBe(sources[0]!.manifestationId);
    for (const hash of hashes) await finishTransfer(client,hash,bytes);
    signal();
    if (restart) {
      const files = client.files.bind(client);
      client.files = async ref => {
        if (ref.nativeId === second) throw Error("Interrupted second import");
        return files(ref);
      };
      await expect(tick()).rejects.toThrow("Interrupted second import");
      client.files = files;
      f.reopen();
      const staged = f.repo.assets.listAssetsByBook(f.book.id);
      expect(staged).toHaveLength(1);
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      due();
      if (scenario === "missing producer") {
        expect(f.db.run("UPDATE assets SET contribution_id=NULL WHERE id=? AND contribution_id IS NOT NULL",[staged[0]!.id]).changes).toBe(1);
        await expect(tick()).rejects.toThrow("Import identity reused for another container");
        expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
        return;
      }
    }
    expect(await tick()).toBe(true);
    f.reopen();
    expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
    const published = f.repo.assets.editions(f.book.id).ebook;
    if (changedHold) {
      expect(published).toBeNull();
      expect(f.repo.assets.reviews.get(version,"upgrade")).toMatchObject({status:"retained"});
      expect(f.repo.assets.listAssetsByManifestation(initial.manifestationId!).map(a=>a.source_release_id))
        .toEqual(sources.map(s=>s.releaseId));
      expect(client.adds).toEqual(hashes);
      return;
    }
    expect(published?.containers.map(a=>a.source_release_id)).toEqual(sources.map(s=>s.releaseId));
    expect(published?.containers.map(a=>f.repo.assets.producerForAsset(a.id))).toEqual([writer,writer]);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(2);
    expect(f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE status='active'").values())
      .toEqual([["discovery:"+writer]]);
    expect(client.adds).toEqual(hashes);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(search).toHaveBeenCalledTimes(scenario === "repeated withdrawal" ? 3 : writer === original ? 1 : 2);
  } finally { upstream.mockRestore(); search.mockRestore(); await f.close(); }
});

test("a finishing multipart sibling cannot publish the incomplete upgrade or displace its recovery on restart", async () => {
  const f = await fixture("ebook", true);
  const search = spyOn(service, "runSearchBatch");
  try {
    const old = f.manifestation();
    await f.add(old.id, "application/epub+zip");
    const bytes = Buffer.from("%PDF-1.4\nIllustrated edition, second volume.");
    const offers = ["first", "second", "backup"].map((guid, index) => {
      const torrentBytes = bencode.encode({ info: { name: guid + ".pdf", length: bytes.length,
        "piece length": 16384, pieces: Buffer.alloc(20) } });
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const source = { provider: "Fixture", providerGuid: guid, url: "https://fixture.invalid/" + guid, infoHash };
      f.repo.registrationCache.put({ ...source, key: torrentCacheKeyFor(source), torrentBytes });
      return { ...source, guid, title: "A complete book Author English " + guid + " PDF", mediaType: "ebook" as const,
        sizeBytes: bytes.length, seeders: 10 - index, leechers: 0, raw: {} };
    });
    search.mockResolvedValue({ results: offers, failures: [] });
    const review = model([{ primaryQuery: "A complete book Author", alternateQuery: null },
      { selections: [{ parts: [0, 1] }, { parts: [2] }], confidence: 1, reason: "Complete editions" }, good,
      good]);
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"));
    const context = () => ({ db: f.repo.db, getSettings: () => f.settings, modelProvider: review.provider,
      bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
    const job = f.repo.jobs.schedule({ type: "acquire", bookId: f.book.id, payload: { bookId: f.book.id, media: ["ebook"], considerUpgrade: true } });
    expect(await operationDispatcher(context())()).toBe(true);
    const [first, second] = offers.map(offer => offer.infoHash);
    expect(client.adds).toEqual([first, second]);
    const stalled = client.records.get(first!)!.snapshot;
    stalled.observedAt = new Date(Date.parse(stalled.observedAt)+11*60_000).toISOString();
    await finishTransfer(client,second!,bytes);
    expect(f.repo.operations.signalTransfers("torrent:"+first)).toBe(1);
    f.reopen();
    expect(await operationDispatcher(context())()).toBe(true);
    expect(f.repo.bookReleases.byInfoHash(first!)?.status).toBe("failed");
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
    expect(f.repo.operations.signalTransfers("torrent:"+second)).toBe(0);
    expect(f.repo.jobs.listJobsByType("acquire").map(j=>j.id)).toEqual([job.id]);
    expect(f.repo.activityReads.decisions([job.id]).get(job.id)?.map(d=>[d.outcome,d.reason]))
      .toEqual([["selected",null],["next","stalled"],["selected",null]]);
    sourceFor(f,job.id,offers[2]!.infoHash);
    expect(client.adds).toEqual(offers.map(offer => offer.infoHash));
    expect(f.chosen()).toBe(old.id);
    expect(search).toHaveBeenCalledTimes(1);
  } finally { search.mockRestore(); await f.close(); }
});

for (const outcome of ["failed listing","stalled","both stalled","interrupted-handoff","withdrawn","withdrawn-during-inspection","renewed","explicit"] as const) {
  test(`multipart book recovery has one owner after a lost add reply: ${outcome}`, async () => {
    const explicit = outcome === "explicit";
    const renewed = outcome === "renewed";
    const withdrawDuringInspection = renewed || outcome === "withdrawn-during-inspection";
    const media: MediaType = explicit ? "audio" : "ebook";
    const f = await fixture(media, true);
    const search = spyOn(service, "runSearchBatch");
    const offline = spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected external fetch"));
    try {
      const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
      f.repo.catalog.recordRequest(f.book.id, reader.id);
      const offers = ["first", "second", "third", "backup"].map((guid, index) => {
        const name = guid + (explicit ? ".m4b" : ".pdf");
        const file = (withdrawDuringInspection || explicit) && index === 0 ? "readme.txt" : name;
        const torrentBytes = bencode.encode({info:{name:file,length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
        const infoHash = inspectMetainfo(torrentBytes).infoHash;
        const source = { provider: "Fixture", providerGuid: guid, url: "https://fixture.invalid/" + guid, infoHash };
        f.repo.registrationCache.put({ ...source, key: torrentCacheKeyFor(source), torrentBytes });
        return { ...source, guid, title: "A complete book Author English " + name, mediaType: media,
          sizeBytes: 100, seeders: 10 - index, leechers: 0, raw: {} };
      });
      const [first, second, , backup] = offers;
      const parentFirst = outcome === "failed listing";
      if (parentFirst) {
        // Only the fetched metadata reveals that this listing is a failed transfer.
        f.repo.bookReleases.create({ bookId: f.book.id, mediaType: media, title: "Old listing", provider: "Other",
          url: "https://fixture.invalid/old", infoHash: second!.infoHash, status: "failed" });
      }
      search.mockResolvedValue({ results: offers.map(offer =>
        parentFirst && offer === second ? { ...offer, infoHash: null } : offer), failures: [] });
      const selections = explicit ? [{ parts: [0, 1, 2], audioEdition: "narrated" }] : [{ parts: [0, 1, 2] }, { parts: [3] }];
      const review = model([{ primaryQuery: "A complete book Author", alternateQuery: null },
        { selections, confidence: 1, reason: "Complete editions" }]);
      const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"),"transmission:"+randomUUID());
      const tick = () => operationDispatcher({ db: f.repo.db, getSettings: () => f.settings, modelProvider: review.provider,
        bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} })();
      const parent = explicit ? queueAudioEditionRequest(forQueueAudioEditionRequest(f.repo), f.book.id, "narrated").jobId! :
        service.admitBookFormats(forBookAdmission(f.repo), f.book.id, [media]).jobId;
      const lost = parentFirst ? backup! : second!;
      client.beforeAdd = hash => { if (hash === lost.infoHash) client.failAddReplyOnce = true; };
      await expect(tick()).rejects.toThrow("Lost add acknowledgment");
      expect(client.adds).toEqual([first!.infoHash, lost.infoHash]);
      expect(f.repo.bookTorrents.get(lost.infoHash)?.releaseIds).toEqual([]);
      f.reopen();
      if (outcome === "withdrawn") expect(f.repo.catalog.withdrawRequest(f.book.id,reader.id)).toBe(true);
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      expect(await tick()).toBe(true);
      const hashes = offers.slice(0,3).map(o=>o.infoHash);
      if (outcome === "withdrawn") {
        expect(f.repo.jobs.getJobStatus(parent)).toBe("cancelled");
        expect(client.resumes).toEqual([]);
        expect(client.adds).toEqual(hashes.slice(0,2));
      } else if (!parentFirst) {
        expect(client.adds).toEqual(hashes);
        if (withdrawDuringInspection || explicit) {
          for (const hash of hashes) await finishTransfer(client,hash,Buffer.alloc(100));
          if (withdrawDuringInspection) {
            const list = client.files.bind(client);
            client.files = async ref => {
              expect(f.repo.catalog.withdrawRequest(f.book.id,reader.id)).toBe(true);
              if (renewed) f.repo.catalog.recordRequest(f.book.id,reader.id);
              client.files = list;
              return list(ref);
            };
          }
        } else {
          for (const hash of hashes.slice(0,outcome==="both stalled" ? 2 : 1)) {
            const snapshot = client.records.get(hash)!.snapshot;
            snapshot.observedAt = new Date(Date.parse(snapshot.observedAt)+11*60_000).toISOString();
          }
        }
        expect(f.repo.operations.signalTransfers("torrent:"+first!.infoHash)).toBe(1);
        f.reopen();
        if (outcome === "interrupted-handoff") {
          // Interrupt the handoff to the next choice inside its rejection transaction.
          f.db.exec(`CREATE TEMP TRIGGER interrupt_rejection BEFORE INSERT ON lifecycle_events
            WHEN NEW.event='candidate-rejected' BEGIN SELECT raise(ABORT,'Interrupted recovery'); END`);
          await expect(tick()).rejects.toThrow("Interrupted recovery");
          f.reopen();
          expect(client.adds).toEqual(hashes);
          expect(f.repo.bookReleases.byInfoHash(first!.infoHash)?.status).toBe("downloading");
          expect(f.repo.activityReads.decisions([parent]).get(parent)?.map(d=>d.outcome)).toEqual(["selected"]);
          const run = f.repo.jobs.getJobExecution(parent)!.run_id;
          const saved = JSON.parse(f.repo.operations.get(run)!.state_json!);
          expect((saved.attachment ?? saved).attached.parts.map((p:{hash:string})=>p.hash)).toEqual(hashes);
          f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
        }
        expect(await tick()).toBe(true);
        if (explicit || outcome === "withdrawn-during-inspection") expect(client.adds).toEqual(hashes);
        else expect(client.adds).toEqual([...hashes,backup!.infoHash]);
      }
      expect(f.repo.jobs.listJobsByType("acquire").map(j=>j.id)).toEqual([parent]);
      expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
      expect(f.repo.registrations.state({clientId:client.id,infoHash:lost.infoHash}).users).toEqual([]);
      if (client.adds.includes(backup!.infoHash)) {
        expect(sourceFor(f,parent,backup!.infoHash).sequenceInManifestation).toBe(0);
        expect(f.repo.activityReads.decisions([parent]).get(parent)?.map(d=>d.outcome))
          .toEqual(["selected","next","selected"]);
        expect(client.resumes.filter(hash=>hash===backup!.infoHash)).toHaveLength(1);
      }
      if (explicit) expect(readAudioEditionStatus(forReadAudioEditionStatus(f.repo), f.book.id, "narrated").status).toBe("failed");
      expect(search).toHaveBeenCalledTimes(1);
      expect(review.calls).toHaveLength(2);
      expect(offline).not.toHaveBeenCalled();
    } finally { offline.mockRestore(); search.mockRestore(); await f.close(); }
  });
}

test("a stale explicit performance cannot start another search after an interrupted add", async () => {
  const f = await fixture("audio", true);
  const search = spyOn(service, "runSearchBatch");
  try {
    const torrentBytes = bencode.encode({info:{name:"reading.m4b",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
    const infoHash = inspectMetainfo(torrentBytes).infoHash;
    const source = {provider:"Fixture",providerGuid:"reading",url:"https://fixture.invalid/reading",infoHash};
    f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
    search.mockResolvedValue({results:[{...source,title:"A complete book Author English Unabridged M4B",
      guid:"reading",mediaType:"audio",sizeBytes:100,seeders:5,leechers:0,raw:{}}],failures:[]});
    const review = model([{primaryQuery:"A complete book Author",alternateQuery:null},
      {selections:[{parts:[0],audioEdition:"narrated"}],confidence:1,reason:"Unabridged reading"}]);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const resume = () => operationDispatcher({db: f.db,getSettings:()=>f.settings,
      modelProvider:review.provider,bookTorrentClient:client,onLog() {}})();
    queueAudioEditionRequest(forQueueAudioEditionRequest(f.repo),f.book.id,"narrated");
    client.beforeAdd = () => { throw new Error("Interrupted reading"); };
    await expect(resume()).rejects.toThrow("Interrupted reading");
    f.reopen();
    f.db.run("UPDATE books SET author='Corrected author' WHERE id=?", [f.book.id]);
    f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
    client.beforeAdd = undefined;
    expect(await resume()).toBe(true);
    expect(search).toHaveBeenCalledTimes(1);
    expect(review.calls).toHaveLength(2);
    expect(client.adds).toEqual([]);
    expect(readAudioEditionStatus(forReadAudioEditionStatus(f.repo),f.book.id,"narrated").status).toBe("no_match");
  } finally { search.mockRestore(); await f.close(); }
});

for (const scenario of [null, 0, 1, "multipart","multipart-only","imported-part","changed-preference","stalled","tampered","legacy-ranking","conflicting-ranking","failed","exhausted","changed","blocked-backup"] as const) test(`book discovery queues one complete edition at a time (interrupt: ${scenario})`, async () => {
  const multipart = scenario === "multipart" || scenario === "multipart-only" || scenario === "changed-preference" || scenario === "imported-part";
  const interrupt = multipart && scenario !== "imported-part" ? 1 : scenario === "tampered" || scenario === "legacy-ranking" || scenario === "conflicting-ranking" ? 0 : typeof scenario === "number" ? scenario : null;
  const firstRejected = scenario === 1 || scenario === "failed";
  const f = await fixture("ebook", scenario === "exhausted" || scenario === "blocked-backup");
  try {
    const old = f.manifestation();
    await f.add(old.id,"application/epub+zip");
    const feed = feedIdentity({name:"Fixture",baseUrl:"https://fixture.invalid/api"},"ebook");
    f.repo.releaseInbox.ensureFeed(feed,"Fixture","ebook",new Date().toISOString());
    const offers = ["illustrated","standard","later"].map(guid => {
      const torrentBytes = bencode.encode({info:{name:guid+".pdf",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const source = {provider:"Fixture",providerGuid:guid,url:"https://fixture.invalid/"+guid,infoHash};
      f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
      return {...source,title:"A complete book Author English "+guid+" PDF",guid,mediaType:"ebook" as const,
        sizeBytes:100,seeders:5,leechers:0,raw:{}};
    });
    if (scenario === "failed") {
      // A different listing without an advertised hash resolves to an old failed transfer.
      f.repo.bookReleases.create({ bookId:f.book.id, mediaType:"ebook", title:"Old copy", provider:"Other",
        url:"https://fixture.invalid/old", infoHash:offers[0]!.infoHash, status:"failed" });
    }
    if (scenario === "imported-part") {
      // The hash belongs to another edition, with no download writer for this choice.
      const other = f.repo.assets.addManifestation({bookId:f.book.id,kind:"ebook",preferredScore:-1});
      await f.add(other.id,"application/pdf",0,undefined,offers[0]!.infoHash);
    }
    const ids = f.repo.releaseInbox.ingest(feed,offers.slice(0,multipart ? 3 : 2).map((offer,i) =>
      (scenario === "failed" || scenario === "imported-part") && i === 0 ? {...offer, infoHash:null} : offer),new Date().toISOString());
    const job = f.repo.jobs.schedule({type:"acquire",bookId:f.book.id,payload:{
      bookId:f.book.id,media:["ebook"],feedCandidateIds:ids,considerUpgrade:true,
    }});
    const selections = scenario === "multipart-only" ? [{parts:[0,1]}] :
      multipart ? [{parts:[0,1]},{parts:[2]}] : [{parts:[0]},{parts:[1]}];
    const review = model([{selections,confidence:1,reason:"Complete editions"},
      scenario === 1 ? {...good,improvement:"equal"} : good,scenario === "exhausted" ? {...good,improvement:"equal"} : good,
      {primaryQuery:"A complete book Author",alternateQuery:null},
      {selections:[{parts:[0]}],confidence:1,reason:"New edition"},good]);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const ctx = {db: f.repo.db,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
    if (interrupt !== null) {
      client.beforeAdd = hash => {
        if (hash === offers[interrupt]!.infoHash) throw new Error("Interrupted after approval");
      };
      await expect(operationDispatcher(ctx)()).rejects.toThrow("Interrupted after approval");
      expect(review.calls).toHaveLength(multipart ? 2 : 2 + interrupt);
      client.beforeAdd = hash => { expect(hash).toBe(offers[interrupt]!.infoHash); };
      ctx.db = f.db;
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      if (multipart) f.db.run("UPDATE books SET author='Corrected author' WHERE id=?", [f.book.id]);
      if (scenario === "changed-preference") {
        f.settings.agents.editionPreference = "New preference";
      }
      const run = f.repo.jobs.getJobExecution(job.id)!.run_id;
      const checkpoint = f.repo.operations.get(run)!;
      expect(checkpoint.stage).toBe("register");
      const saved = JSON.parse(checkpoint.state_json!).selection;
      expect(saved.approved.remainingChoices).toBeUndefined();
      if (scenario === "legacy-ranking" || scenario === "conflicting-ranking") {
        const legacy = scenario === "legacy-ranking" ? saved.rankingId : "a".repeat(64);
        expect(f.db.run(`UPDATE operations SET state_json=json_set(state_json,
          '$.selection.approved.remainingChoices',?) WHERE id=?`,[legacy,run]).changes).toBe(1);
        await expect(operationDispatcher(ctx)()).rejects.toThrow("remainingChoices");
        expect(client.adds).toHaveLength(0);
        return;
      }
      if (scenario === "tampered") {
        expect(f.db.run(`UPDATE lifecycle_rankings SET plan_json=json_set(plan_json,
          '$.attempts[1].selection.parts[0].url','https://fixture.invalid/changed')
          WHERE ranking_id=(SELECT state_json ->> '$.selection.rankingId' FROM operations WHERE kind='acquire')`).changes).toBe(1);
        await expect(operationDispatcher(ctx)()).rejects.toThrow("Mismatched selection checkpoint");
        expect(client.adds).toHaveLength(0);
        return;
      }
    }
    const tick = operationDispatcher(ctx);
    const offline = multipart ? spyOn(globalThis, "fetch").mockRejectedValue(new Error("Indexer offline")) : undefined;
    try {
      expect(await tick()).toBe(true);
      if (offline) expect(offline).not.toHaveBeenCalled();
    } finally { offline?.mockRestore(); }
    expect(f.repo.jobs.getJobStatus(job.id)).toBe("queued");
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    if (scenario === "imported-part") {
      const fallback = offers[2]!.infoHash;
      expect(client.adds).toEqual([fallback]);
      sourceFor(f,job.id,fallback);
      expect(f.repo.bookReleases.byInfoHash(offers[1]!.infoHash)).toBeNull();
      expect(review.calls).toHaveLength(3);
      expect(f.repo.activityReads.decisions([job.id]).get(job.id)?.map(d => d.outcome))
        .toEqual(["selected","next","selected"]);
      expect(f.chosen()).toBe(old.id);
      return;
    }
    const selected = multipart ? offers.slice(0,2) : [offers[firstRejected ? 1 : 0]!];
    expect(client.adds).toEqual(selected.map(offer => offer.infoHash));
    expect(review.calls).toHaveLength(firstRejected ? 3 : 2);
    const grants = selected.map(o=>sourceFor(f,job.id,o.infoHash));
    if (multipart) {
      expect(grants.map(g=>g.sequenceInManifestation)).toEqual([0,1]);
      expect(grants[0]!.manifestationId).toBe(grants[1]!.manifestationId);
      const ranking = JSON.parse(f.repo.operations.get(f.repo.jobs.getJobExecution(job.id)!.run_id)!.state_json!).attachment.selection.rankingId;
      expect(ranking).toMatch(/^[a-f0-9]{64}$/);
      expect(f.db.query(`SELECT reference ->> '$.rankingId' FROM lifecycle_events WHERE
        event='candidate-selected' AND reference ->> '$.acquisitionId'=?`).values("discovery:"+job.id)).toEqual([[ranking]]);
      expect(f.db.query(`SELECT json_array_length(plan_json,'$.attempts[0].selection.parts'),
        json_array_length(plan_json,'$.attempts') FROM lifecycle_rankings WHERE ranking_id=?`)
        .values(ranking)).toEqual([[2,scenario === "multipart-only" ? 1 : 2]]);
      expect(f.repo.jobs.listJobsByType("acquire").map(j=>j.id)).toEqual([job.id]);
    }
    expect(f.db.query(`SELECT item_id,reference ->> '$.position' FROM lifecycle_events
      WHERE event='candidate-selected' AND reference ->> '$.acquisitionId'=? ORDER BY sequence`).values("discovery:"+job.id))
      .toEqual((scenario === "failed" ? [0,1] : [firstRejected ? 1 : 0]).map(position => ["ebook:"+f.book.id,position]));
    expect(JSON.stringify(f.db.query("SELECT reference FROM lifecycle_events").values())).not.toContain("fixture.invalid");
    expect(f.db.query(`SELECT item_id,reference ->> '$.reason' FROM lifecycle_events
      WHERE event='candidate-rejected' AND reference ->> '$.acquisitionId'=?`).values("discovery:"+job.id))
      .toEqual(firstRejected ? [["ebook:"+f.book.id,scenario === "failed" ? "blocked" : "not-improved"]] : []);
    if (scenario === "stalled" || scenario === "exhausted" || scenario === "changed" || scenario === "blocked-backup") {
      const resume = () => operationDispatcher({...ctx,db: f.db,downloadNetworkAvailable:async () => true})();
      const hash = offers[0]!.infoHash;
      const record = client.records.get(hash)!;
      record.snapshot.observedAt = new Date(Date.parse(record.snapshot.observedAt)+11*60_000).toISOString();
      expect(f.repo.operations.signalTransfers("torrent:"+hash)).toBe(1);
      const search = spyOn(service,"runSearchBatch").mockResolvedValue({results:offers,failures:[]});
      try {
        if (scenario === "blocked-backup") {
          const backup = offers[1]!.infoHash;
          client.failAddReplyOnce = true;
          await expect(resume()).rejects.toThrow("Lost add acknowledgment");
          expect(search).not.toHaveBeenCalled();
          f.reopen();
          const admin = f.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
          const torrent = new TorrentRecordsRepo(f.db).get(client.id,backup)!;
          f.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:torrent.id,reason:"Defective"},admin.id);
          f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
          search.mockResolvedValue({results:[offers[2]!],failures:[]});
        } else if (scenario === "changed") {
          client.beforeAdd = () => { throw new Error("Interrupted backup"); };
          await expect(resume()).rejects.toThrow("Interrupted backup");
          client.beforeAdd = () => {};
          f.settings.agents.editionPreference = "Prefer the new edition";
          f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
          search.mockResolvedValue({results:[offers[2]!],failures:[]});
        } else if (scenario === "exhausted") {
          client.beforeAdd = () => { throw new Error("Interrupted last slot"); };
          await expect(resume()).rejects.toThrow("Interrupted last slot");
          expect(search).toHaveBeenCalledTimes(1);
          f.reopen();
          client.beforeAdd = () => {};
          f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
        }
        expect(await resume()).toBe(true);
        expect(search).toHaveBeenCalledTimes(scenario === "stalled" ? 0 : 1);
      } finally { search.mockRestore(); }
      expect(f.repo.jobs.getJobStatus(job.id)).toBe("queued");
      expect(review.calls).toHaveLength(scenario === "stalled" ? 3 : 6);
      if (scenario === "blocked-backup") {
        // Both rankings start at local index zero, but only slot one was blocked.
        expect(client.adds).toEqual(offers.map(offer => offer.infoHash));
        expect(client.resumes).not.toContain(offers[1]!.infoHash);
        expect(f.repo.bookReleases.byInfoHash(offers[1]!.infoHash)?.status).toBe("cancelled");
        expect(f.db.query(`SELECT reference ->> '$.position' FROM lifecycle_events
          WHERE event='candidate-selected' ORDER BY sequence`).values()).toEqual([[0],[1],[2]]);
        expect(f.chosen()).toBe(old.id);
        return;
      }
      expect(client.adds).toEqual([offers[0]!.infoHash,offers[scenario === "stalled" ? 1 : 2]!.infoHash]);
      if (scenario === "exhausted") {
        // First transfer stalled, second edition failed comparison and the
        // single fresh result took the last slot, even across a restart.
        expect(f.db.query(`SELECT reference ->> '$.position' FROM lifecycle_events
          WHERE event='candidate-selected' ORDER BY sequence`).values()).toEqual([[0],[2]]);
        const finalHash = offers[2]!.infoHash;
        const last = client.records.get(finalHash)!;
        for (let i=0; i<4 && f.repo.bookReleases.byInfoHash(finalHash)?.status === "snatched"; i++)
          expect(await resume()).toBe(true);
        expect(f.repo.bookReleases.byInfoHash(finalHash)?.status).toBe("downloading");
        last.snapshot.observedAt = new Date(Date.parse(last.snapshot.observedAt)+11*60_000).toISOString();
        expect(f.repo.operations.signalTransfers("torrent:"+finalHash)).toBe(1);
        expect(await resume()).toBe(true);
        expect(f.repo.bookReleases.byInfoHash(finalHash)?.status).toBe("downloading");
        expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(1);
        const tail = job.id;
        expect(f.repo.activityReads.decisions([tail]).get(tail)?.map(d => [d.outcome,d.reason]))
          .toEqual([["selected",null],["next","not-improved"],["next","stalled"],["selected",null]]);
      }
    }
    expect(f.chosen()).toBe(old.id);
  } finally { await f.close(); }
});

test("a rejected ebook upgrade survives replay without disqualifying a new search or exposing the provider URL", async () => {
  const f = await fixture("ebook");
  try {
    const old = f.manifestation();
    await f.add(old.id, "application/epub+zip");
    const feed = feedIdentity({ name:"Fixture",baseUrl:"https://fixture.invalid/api" },"ebook");
    f.repo.releaseInbox.ensureFeed(feed,"Fixture","ebook",new Date().toISOString());
    const offer = { title:"A complete book Author English Original PDF",provider:"Fixture",guid:"equal",
      url:"https://fixture.invalid/private",mediaType:"ebook" as const,sizeBytes:2048,
      infoHash:"a".repeat(40),seeders:5,leechers:0,raw:{} };
    const ids = f.repo.releaseInbox.ingest(feed,[offer],new Date().toISOString());
    const job = f.repo.jobs.schedule({ type:"acquire",bookId:f.book.id,payload:{
      bookId:f.book.id,media:["ebook"],feedCandidateIds:ids,considerUpgrade:true,
    } });
    const choice = { selections:[{parts:[0],manifestation:{label:"Current edition",editionNote:null,language:"en"}}],
      confidence:1,reason:"Complete book" };
    const review = model([choice,{...good,improvement:"equal"},choice,{...good,improvement:"equal"}]);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const ctx = {db: f.repo.db,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
    await processAcquireJob(ctx,job,"before-completion");
    await processAcquireJob({...ctx,db: f.db},job);
    const rows = f.db.query(`SELECT item_id,reference FROM lifecycle_events WHERE event='candidate-rejected'`).values();
    expect(rows).toHaveLength(1);
    expect(rows[0]![0]).toBe("ebook:"+f.book.id);
    expect(String(rows[0]![1])).not.toContain("fixture.invalid");
    expect(JSON.parse(String(rows[0]![1]))).toMatchObject({
      reason:"not-improved",acquisitionId:"discovery:"+job.id,hash:offer.infoHash,action:"next",
    });
    expect(review.calls.length).toBeLessThan(4);
    expect(client.adds).toHaveLength(0);
    expect(f.chosen()).toBe(old.id);
    const next = f.repo.jobs.schedule({type:"acquire",bookId:f.book.id,payload:{bookId:f.book.id,media:["ebook"]}});
    expect(f.repo.jobs.candidateHistory(next.id,"discovery:"+next.id,"ebook:"+f.book.id).entries).toEqual([]);
  } finally { await f.close(); }
});

test("user-reported wrong-file repair can replace a held manual edition without equating it to the invalid original", async () => {
  const f = await fixture("ebook");
  let search: ReturnType<typeof spyOn> | undefined;
  try {
    const old = f.manifestation(), oldAsset = await f.add(old.id, "application/pdf");
    f.db.query("UPDATE manifestation_keys SET edition_note='Wrong translator and wrong language' WHERE id=?").run(old.id);
    const hold = { selectedAt: "original-manual-choice" };
    f.repo.settings.setJsonState(bookManualSelectionKey(f.book.id, "ebook"), hold);
    const report = await rpcContext(f.repo, rpcToken(f.repo, "admin")).execute(libraryRouter.routes.reportImportIssue, {
      bookId: f.book.id, mediaType: "ebook", releaseId: oldAsset.source_release_id!, manifestationId: old.id,
    });
    const bytes = Buffer.from("%PDF-1.4\nCorrect English edition.");
    const torrent = bencode.encode({ info: { name: "correct.pdf", length: bytes.length, "piece length": 16384, pieces: Buffer.alloc(20) } });
    const metadata = inspectMetainfo(torrent);
    const offer = { title: "A complete book Author English Correct PDF", provider: "Repair", guid: "repair", url: "https://fixture.invalid/repair",
      mediaType: "ebook" as const, sizeBytes: bytes.length, infoHash: metadata.infoHash, seeders: 5, leechers: 0, raw: {} };
    f.repo.registrationCache.put({ key: torrentCacheKeyFor({ provider: offer.provider, providerGuid: offer.guid, url: offer.url, infoHash: offer.infoHash }),
      provider: offer.provider, providerGuid: offer.guid, url: offer.url, infoHash: offer.infoHash, torrentBytes: torrent });
    search = spyOn(service, "runSearchBatch").mockResolvedValue({ results: [offer], failures: [] });
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"));
    const review = model([{ primaryQuery: "A complete book Author", alternateQuery: null },
      { selections: [{ parts: [0], manifestation: { label: "Correct edition", editionNote: null, language: "en" } }], confidence: 1, reason: "Actual requested book" },
      { selectedIndices: [0], confidence: 1, reason: "Complete correct PDF" }]);
    const ctx = { db: f.repo.db, getSettings: () => f.settings, modelProvider: review.provider, bookTorrentClient: client, onLog() {} };
    await tickJob(ctx, report.jobId);
    expect(f.repo.jobs.getJobStatus(report.jobId)).toBe("cancelled");
    const acquire = f.repo.jobs.listJobsByType("acquire")[0]!;
    expect(JSON.parse(acquire.payload_json!).repairReviewJobId).toBe(report.jobId);
    await processAcquireJob(ctx, acquire);
    expect(client.adds).toHaveLength(1);
    sourceFor(f,acquire.id,metadata.infoHash);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    await finishTransfer(client,metadata.infoHash,bytes);
    expect(f.repo.operations.signalTransfers("torrent:"+metadata.infoHash)).toBe(1);
    await processAcquireJob(ctx,acquire);
    expect(f.repo.jobs.getJobStatus(acquire.id)).toBe("succeeded");
    expect(f.repo.jobs.listJobsByType("import").map(job => job.id)).toEqual([report.jobId]);
    expect(f.chosen()).not.toBe(old.id);
    expect(f.repo.assets.listAssetsByManifestation(old.id)).toHaveLength(1);
    expect(await fs.readFile(f.repo.assets.getAssetFiles(oldAsset.id)[0]!.path, "utf8")).toContain("Verified fixture bytes");
    expect(f.repo.settings.getJsonState<unknown>(bookManualSelectionKey(f.book.id, "ebook"))).toEqual(hold);
    expect(review.calls).toHaveLength(3); // Query plan, selection and import, never invalid-incumbent equivalence.
    const ordinaryRetry = f.repo.jobs.schedule({ type: "acquire", bookId: f.book.id, payload: { bookId: f.book.id, media: ["ebook"], priorFailure: true } });
    await processAcquireJob(ctx, ordinaryRetry);
    expect(client.adds).toHaveLength(1); expect(review.calls).toHaveLength(3);
    const fakeRepair = f.repo.jobs.schedule({ type: "acquire", bookId: f.book.id,
      payload: { bookId: f.book.id, media: ["ebook"], repairReviewJobId: acquire.id } });
    await expect(processAcquireJob(ctx, fakeRepair)).rejects.toThrow("repair provenance");
  } finally { search?.mockRestore(); await f.close(); }
});

test("replaying a committed wrong-file publication reuses its asset without creating or rewiring a manifestation", async () => {
  const f = await fixture("ebook", true);
  try {
    const old = f.manifestation(), asset = await f.add(old.id, "application/pdf", 0, "reported");
    const job = f.repo.jobs.getJob(f.repo.assets.producerForAsset(asset.id)!)!;
    f.reopen();
    expect(f.repo.assets.findAssetByProducer(job.id)?.id).toBe(asset.id);
    await processImportJob({ db: f.repo.db, getSettings: () => f.settings, onLog() {} }, job);
    expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(1);
    expect(f.repo.assets.findAssetByImportKey(`import:${job.id}`)?.manifestation_id).toBe(old.id);
    expect(f.repo.assets.getManifestation(old.id)?.preferred_score).toBe(0);
  } finally { await f.close(); }
});
