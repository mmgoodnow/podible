import {
  forQueueAudioEditionRequest, forQueueBookSelection, forReadAudioEditionStatus,
} from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import { randomUUID } from "node:crypto";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { AttemptStore } from "@podible/lifecycle/store";
import { reservation } from "../../src/db/lifecycle/discovery";
import { archivedImport } from "../fixtures/archived-book";
import { worker } from "../architecture/lifecycle-probes";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { adoptBookContent } from "../../src/library/book-storage";
import { bookManualSelectionKey } from "../../src/library/quality-intent";
import { bookPartWriters } from "../../src/library/book-parts";
import { physicalFileProof } from "../../src/media/file-inventory";
import { selectionPin } from "../../src/runtime/persistence/engine-request";
import { credit, exercise, interrupted, offer, replacement } from "../architecture/lifecycle-book-upgrade";
import { queueBookSelection } from "../../src/media/book-selection";
import { sourceRow } from "../architecture/lifecycle-client";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { queueAudioEditionRequest, readAudioEditionStatus } from "../../src/library/audio-editions";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import type { MediaType } from "../../src/app-types";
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

async function fixture(media: MediaType = "audio", fileBacked = false) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "book-quality-")));
  const file = path.join(root, "app.sqlite");
  let db = openDatabase(fileBacked ? file : ":memory:");
  let repo = testStores(db);
  const settings = defaultSettings({ libraryRoot: root });
  function reopen() {
    if (!fileBacked) throw new Error("Cannot reopen an in-memory fixture");
    db.close();
    db = openDatabase(file);
    repo = testStores(db);
  }
  settings.agents.apiKey = "fake";
  repo.settings.ensureSettings(); repo.settings.updateSettings(settings);
  const book = repo.catalog.createBook({ title: "A complete book", author: "Author" });
  let n = 0;
  const manifestation = () => repo.assets.addManifestation({ bookId: book.id, kind: media, label: "English original edition", language: "en" });
  async function add(id: number, mime: string, sequence = 0,
    planned?: { multipart?: boolean; repairReviewJobId?: number; audioEditionRequestId?: number }, infoHash?: string) {
    const ext = mime === "audio/mp4" ? ".m4b" : mime === "audio/mpeg" ? ".mp3" : mime === "application/pdf" ? ".pdf" : ".epub";
    const source = path.join(root,".podible","downloads", `source-${++n}${ext}`);
    await fs.mkdir(path.dirname(source),{ recursive:true });
    await fs.writeFile(source, "%PDF-1.4\nVerified fixture bytes.");
    const file = await adoptBookContent(root, source);
    const size = (await fs.stat(file)).size;
    const release = repo.bookReleases.create({ bookId: book.id, mediaType: media, title: `A complete book English original narrator Unabridged ${ext}`,
      provider: "fixture", url: `https://fixture.invalid/${n}`, infoHash: infoHash ?? n.toString(16).padStart(40, "0"), status: "imported" });
    const choices = repo.jobs.acquisitionParts;
    const producerJobId = planned ? repo.jobs.transaction(() => {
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
  function chosen() { return repo.assets.editions(book.id)[media]?.manifestation.id; }
  function block(releaseId: number) {
    const nativeId = repo.bookReleases.get(releaseId)!.info_hash;
    // No book binding: legacy imports can have just the hash for this contribution.
    const torrent = new TorrentRecordsRepo(db).reserve({ clientId: "fixture", nativeId },
      { rootId: "books", relativePath: nativeId }, "");
    const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Bad part" }, admin.id);
  }
  return { root, get db() { return db; }, get repo() { return repo; }, reopen, settings, book, manifestation, add, pending, chosen, block,
    async close() { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test("restart preserves both manual import and repair evidence", async () => {
  const f = await fixture("audio", true);
  try {
    const { db, book } = f;
    const original = await f.add(f.manifestation().id, "audio/mp4");
    const manual = f.pending();
    const report = { id: archivedImport(f.db,book.id,original.source_release_id!,{userReportedIssue:true}) };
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
    const job = { id: archivedImport(f.db,book.id,original.source_release_id!,{userReportedIssue:true}) };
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
    const source = path.join(f.root,".podible","downloads","correct.pdf");
    await fs.mkdir(path.dirname(source),{ recursive:true });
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


test("a finishing multipart sibling cannot publish the incomplete upgrade or displace its recovery on restart", () =>
  exercise("book-pair-restart", async ({ app, poll, baseline, unchanged, upgrades, active, listen }, f) => {
    await poll(replacement, "crash-before-extension");
    expect(upgrades()).toHaveLength(1);
    const owner = upgrades()[0]!.id;
    expect(app.count("accepted")).toBe(baseline.accepted + 2);
    // Lose the first file's binding just as the second file is committed.
    // This is inside the real publication transaction on the resumed worker.
    f.db.exec(`CREATE TRIGGER lose_first AFTER INSERT ON lifecycle_file_sources
      WHEN NEW.part=1 BEGIN DELETE FROM lifecycle_file_sources WHERE version_id=NEW.version_id AND part=0; END`);
    await expect(worker(f.root, "finish")).rejects.toThrow(brokenPublication);
    await unchanged();
    expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE publisher_id=?").all(owner)).toEqual([]);
    f.db.exec("DROP TRIGGER lose_first");
    await app.run("next-search");
    expect(upgrades()).toEqual([{id: owner}]);
    expect(active()).toMatchObject([{owner}]);
    expect(await listen()).toEqual([1,2]);
    expect(app.count("accepted")).toBe(baseline.accepted + 2);
  }), 45_000);

test("multipart book recovery has one owner after a lost add reply: interrupted-handoff", () =>
  exercise("book-pair-ack", async ({ app, poll, upgrades, unchanged, baseline, active, listen }) => {
    await poll(replacement, "crash");
    expect(upgrades()).toHaveLength(1);
    const owner = upgrades()[0]!.id;
    await unchanged();
    expect(app.count("accepted")).toBe(baseline.accepted + 1);
    await app.run("crash-record-add");
    expect(app.count("stopped-receipt")).toBe(1);
    await unchanged();
    await app.run();
    expect(upgrades()).toEqual([{id: owner}]);
    expect(active()).toMatchObject([{owner}]);
    expect(await listen()).toEqual([1,2]);
    expect(app.count("accepted")).toBe(baseline.accepted + 2);
    expect(app.count("add-request")).toBe(baseline.accepted + 2);
  }), 45_000);

test("user-reported wrong-file repair can replace a held manual edition without equating it to the invalid original", () =>
  exercise("book-held-repair", async ({app, id, unchanged, active, original, baseline}, f) => {
    const key = bookManualSelectionKey(id, "audio"), hold = { selectedAt: "manual" };
    f.repo.settings.setJsonState(key, hold);
    const asset = f.repo.assets.editions(id).audio!.containers[0]!;
    const oldFile = f.repo.assets.getAssetFiles(asset.id)[0]!.path;
    const bytes = await fs.readFile(oldFile);
    const issue = {bookId:id, mediaType:"audio", releaseId:asset.source_release_id, manifestationId:asset.manifestation_id};
    const report = await app.rpc("library.reportImportIssue", issue);
    expect(await app.rpc("library.reportImportIssue",issue)).toMatchObject({jobId:report.jobId});
    await unchanged();
    await app.present([offer(credit,"m4b","part1.m4b"),offer(credit,"m4b","part2.m4b")]);
    await app.run();
    expect(f.repo.jobs.getJobStatus(report.jobId)).toBe("succeeded");
    expect(active()).toHaveLength(1);
    expect(active()[0]!.version).not.toBe(original.version);
    const playback = (await app.rpc("library.get",{bookId:id})).book.playback.audio;
    expect(await app.download(playback.streamUrl)).toEqual(await fs.readFile(path.join(f.root,"part2.m4b")));
    expect(await fs.readFile(oldFile)).toEqual(bytes);
    expect(f.repo.settings.getJsonState<typeof hold>(key)).toEqual(hold);
    await expect(app.rpc("library.reportImportIssue",issue)).rejects.toThrow();
    expect(app.sql("SELECT id FROM lifecycle_acquisitions WHERE reason='recovery'")).toHaveLength(1);
    await app.run();
    expect(app.count("accepted")).toBe(baseline.accepted+1);
  }, {original:[offer(credit,"m4b","part1.m4b")]}), 45_000);

test("repairing a completed manual choice keeps the replacement held against later upgrades", () =>
  exercise("book-repaired-choice", async ({app, id, item, active, poll, upgrades}, f) => {
    const selected = offer(credit,"m4b","part1.m4b");
    await app.present([selected]);
    const choice = queueBookSelection(forQueueBookSelection(f.repo), {
      bookId:id,mediaType:"audio",parts:[sourceRow(f.root,selected)],
    });
    await app.run();
    const manual = active()[0]!;
    expect(manual.owner).toBe(choice.acquisitionId);
    const asset = f.repo.assets.editions(id).audio!.containers[0]!;
    const bytes = await fs.readFile(f.repo.assets.getAssetFiles(asset.id)[0]!.path);
    expect(bytes).toEqual(await fs.readFile(path.join(f.root,selected.file)));
    const issue = {bookId:id, mediaType:"audio", releaseId:asset.source_release_id, manifestationId:asset.manifestation_id};
    await app.rpc("library.reportImportIssue",issue);
    const alternate = offer(credit,"mp3","alternate.mp3");
    const converted = Bun.spawnSync(["ffmpeg","-v","error","-nostdin","-i",path.join(f.root,"part2.m4b"),
      "-c:a","libmp3lame",path.join(f.root,alternate.file)]);
    if (converted.exitCode !== 0) throw Error(converted.stderr.toString());
    await app.present([selected,alternate]);
    await app.run();
    const repaired = active()[0]!;
    expect(repaired.version).not.toBe(manual.version);
    const playback = (await app.rpc("library.get",{bookId:id})).book.playback.audio;
    expect(await app.download(playback.streamUrl)).toEqual(await fs.readFile(path.join(f.root,alternate.file)));
    expect(selectionPin(f.db,item).pin?.kind).toBe("hold");
    await expect(app.rpc("library.reportImportIssue",issue)).rejects.toThrow();
    const downloads = app.count("accepted"), metadata = app.count("file-list");
    await poll([offer(credit,"m4b","part2.m4b")]);
    expect(active()).toEqual([repaired]);
    expect(upgrades()).toEqual([]);
    expect(app.count("file-list")).toBe(metadata);
    expect(app.count("accepted")).toBe(downloads);
  }), 45_000);
