import { expect, spyOn, test } from "bun:test";
import { recover, RejectedRelease } from "@podible/engine/acquisition";
import { Database } from "bun:sqlite";
import { Usage, type ModelProvider, type ModelRequest } from "@openai/agents-core";
import { promises as fs } from "node:fs";
import { writeFileSync, renameSync } from "node:fs";
import { randomUUID } from "node:crypto";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { installHandoffs } from "../../src/db/lifecycle/job-links";
import { legacyWriterCommands } from "../fixtures/jobs";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { adoptBookContent } from "../../src/library/book-storage";
import { assessBookQuality, type BookQualityAssessment } from "../../src/library/quality";
import { assessBookUpgrade } from "../../src/library/quality-agent";
import { currentBookQualityBaseline, stageBookUpgrade, stageBookRepair, finalizeBookUpgrade, bookManualSelectionKey, bookUpgradeKey } from "../../src/library/quality-state";
import { PENDING_EDITION_SCORE } from "../../src/library/asset-selection";
import { finalizeAudioEdition, queueAudioEditionRequest, readAudioEditionStatus,
  recordAudioEditionPart, stageAudioEdition } from "../../src/library/audio-editions";
import { TorrentRecordsRepo } from "../../src/media/torrent-records";
import { selectPreferredAudioManifestation, selectPreferredDownloadableEbookAsset } from "../../src/library/asset-selection";
import { inspectMetainfo } from "../../src/media/metainfo";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { feedIdentity } from "../../src/media/release-inbox";
import { processAcquireJob } from "../../src/worker/acquire";
import { bookRecovery } from "../../src/worker/book-recovery";
import { restoreBookRanking } from "../../src/worker/book-selection";
import { fingerprint } from "../../src/media/ranking";
import { processDownloadJob } from "../../src/worker/downloads";
import { processImportJob } from "../../src/worker/imports";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { machineHandlers, operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { MediaType } from "../../src/app-types";
import { libraryRouter } from "../../src/rpc/library-router";
import { RtorrentClient } from "../../src/rtorrent";
import * as service from "../../src/library/service";
import { OperationStore } from "../../src/db/operations";

const good: BookQualityAssessment = {
  requirements: { work: "compatible", language: "compatible", translation: "compatible", narration: "compatible", abridgement: "compatible", edition: "compatible" },
  improvement: "better", reason: "Same complete English edition and performance, better useful presentation.",
};
function model(replies: unknown[] | ((request: ModelRequest) => unknown)) {
  const calls: ModelRequest[] = [];
  const provider: ModelProvider = { getModel: () => ({
    async getResponse(request) {
      calls.push(request);
      const reply = typeof replies === "function" ? await replies(request) : replies.shift();
      if (!reply) throw new Error("Unexpected reviewer call");
      return { usage: new Usage(), output: [{ type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text: JSON.stringify(reply) }] }] };
    }, async *getStreamedResponse() { throw new Error("No streaming"); },
  }) };
  return { provider, calls };
}
async function fixture(media: MediaType = "audio", fileBacked = false) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "book-quality-")));
  const file = path.join(root, "app.sqlite");
  let db = new Database(fileBacked ? file : ":memory:");
  runMigrations(db);
  let repo = new BooksRepo(db);
  const settings = defaultSettings({ libraryRoot: root });
  function reopen() {
    if (!fileBacked) throw new Error("Cannot reopen an in-memory fixture");
    db.close();
    db = openDatabase(file);
    repo = new BooksRepo(db);
  }
  settings.agents.apiKey = "fake";
  repo.ensureSettings(); repo.updateSettings(settings);
  const book = repo.catalog.createBook({ title: "A complete book", author: "Author" });
  let n = 0;
  const manifestation = () => repo.assets.addManifestation({ bookId: book.id, kind: media, label: "English original edition", language: "en" });
  async function add(id: number, mime: string, sequence = 0,
    planned: boolean | { repairReviewJobId?: number } = false, infoHash?: string) {
    const ext = mime === "audio/mp4" ? ".m4b" : mime === "audio/mpeg" ? ".mp3" : mime === "application/pdf" ? ".pdf" : ".epub";
    const source = path.join(root, `source-${++n}${ext}`);
    await fs.writeFile(source, "%PDF-1.4\nVerified fixture bytes.");
    const file = await adoptBookContent(root, source);
    const size = (await fs.stat(file)).size;
    const release = repo.bookReleases.create({ bookId: book.id, mediaType: media, title: `A complete book English original narrator Unabridged ${ext}`,
      provider: "fixture", url: `https://fixture.invalid/${n}`, infoHash: infoHash ?? n.toString(16).padStart(40, "0"), status: "imported" });
    const choices = repo.acquisitionParts;
    const producerJobId = planned && choices ? repo.transaction(() => {
      const version = "book:" + id, offers = ["part-1","part-2"];
      if (planned === true && !sequence) choices.start({id:version,version,owner:null,offers});
      repo.bookTorrents.reserve({infoHash:release.info_hash,bookId:book.id,clientId:"fixture",rootPath:root,rootToken:randomUUID()});
      repo.bookTorrents.attach(release.info_hash,release.id);
      const job = repo.createJob({type:"download",releaseId:release.id,bookId:book.id,
        payload:{infoHash:release.info_hash,manifestationId:id,sequenceInManifestation:sequence,
          ...(planned !== true && planned)}});
      if (planned === true) choices.delegate({id:version,position:sequence,writer:job.id,offer:offers[sequence]!,release:"book:"+release.id});
      return job.id;
    }) : undefined;
    return repo.assets.addAsset({ bookId: book.id, manifestationId: id, sequenceInManifestation: sequence, kind: "single", mime, producerJobId,
      totalSize: size, durationMs: media === "audio" ? 120000 : null, sourceReleaseId: release.id,
      files: [{ path: file, sourcePath: source, size, start: 0, end: size - 1, durationMs: media === "audio" ? 120000 : 0 }] });
  }
  async function stage(parts = 1, preflight = good) {
    const baseline = currentBookQualityBaseline(repo, book.id, media)!;
    const candidate = manifestation();
    stageBookUpgrade(repo, { bookId: book.id, media, baseline, candidateId: candidate.id, parts, preflight });
    return candidate;
  }
  function chosen() { return media === "ebook" ? selectPreferredDownloadableEbookAsset(repo.assets.listAssetsByBook(book.id))?.manifestation_id :
    selectPreferredAudioManifestation(repo.assets.listManifestationsByBook(book.id).map(manifestation => ({ manifestation, containers: repo.assets.listAssetsByManifestation(manifestation.id) })))?.manifestation.id; }
  function block(releaseId: number) {
    const nativeId = repo.bookReleases.get(releaseId)!.info_hash;
    // No book binding: legacy imports can have just the hash for this contribution.
    const torrent = new TorrentRecordsRepo(db).reserve({ clientId: "fixture", nativeId },
      { rootId: "books", relativePath: nativeId }, "");
    const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Bad part" }, admin.id);
  }
  return { root, get db() { return db; }, get repo() { return repo; }, reopen, settings, book, manifestation, add, stage, chosen, block,
    async close() { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

for (const storage of ["original", "converted"]) {
  test(`a manual part cannot promote an earlier defective contribution (${storage})`, async () => {
    const f = await fixture();
    try {
      const { repo, book } = f;
      const old = f.manifestation();
      await f.add(old.id, "audio/mp4");
      const alternate = f.manifestation();
      const first = await f.add(alternate.id, "audio/mpeg");
      if (storage === "converted") convertApplication(f.db);
      f.block(first.source_release_id!);
      expect(() => repo.assets.addAsset({ bookId: book.id, manifestationId: alternate.id, sequenceInManifestation: 1,
        kind: "single", mime: "audio/mpeg", totalSize: 10, durationMs: 1000,
        files: [{ path: "manual.mp3", size: 10, start: 0, end: 9, durationMs: 1000 }] })).toThrow("confirmed defective");
      expect(repo.assets.listAssetsByManifestation(alternate.id)).toHaveLength(1);
      expect(repo.assets.editions(book.id).audio?.manifestation.id).toBe(old.id);
    } finally { await f.close(); }
  });

  test(`defective stored contributions cannot return through retry or fallback (${storage})`, async () => {
    const f = await fixture();
    try {
      const { repo, book } = f;
      const old = f.manifestation();
      await f.add(old.id, "audio/mp4");
      const alternate = f.manifestation();
      const first = await f.add(alternate.id, "audio/mpeg");
      if (storage === "converted") convertApplication(f.db);
      f.block(first.source_release_id!);
      const current = () => repo.assets.editions(book.id).audio?.manifestation.id;
      expect(() => repo.assets.setManifestationPreference(alternate.id, 2)).toThrow("confirmed defective");
      expect(() => repo.assets.setManifestationPreference(old.id, -1)).toThrow("confirmed defective");
      expect(current()).toBe(old.id);
      repo.bookReleases.setStatus(first.source_release_id!, "failed");
      repo.assets.setManifestationPreference(old.id, -1);
      expect(current()).toBeUndefined();
      expect(() => repo.bookReleases.setStatus(first.source_release_id!, "imported")).toThrow("confirmed defective");
      expect(repo.bookReleases.get(first.source_release_id!)?.status).toBe("failed");
      expect(current()).toBeUndefined();
    } finally { await f.close(); }
  });

  test(`defective legacy path import cannot publish or replace the selected ebook (${storage})`, async () => {
    const f = await fixture("ebook");
    try {
      const { repo, book, settings } = f;
      const old = f.manifestation();
      await f.add(old.id, "application/pdf");
      if (storage === "converted") convertApplication(f.db);
      const source = path.join(f.root, "bad.pdf");
      await fs.writeFile(source, "%PDF-1.4\nBad replacement");
      const release = repo.bookReleases.create({ bookId: book.id, mediaType: "ebook", title: "Bad replacement",
        provider: "fixture", url: "fixture", infoHash: "b".repeat(40), status: "downloaded" });
      const job = repo.createJob({ type: "import", bookId: book.id, releaseId: release.id,
        payload: { basePath: source, selectedPaths: [source] } });
      f.block(release.id);
      await expect(processImportJob({ repo, getSettings: () => settings, onLog() {} }, job)).rejects.toThrow("confirmed defective");
      expect(repo.assets.findAssetByImportKey(`import:${job.id}`)).toBeNull();
      expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
      expect(repo.assets.editions(book.id).ebook?.manifestation.id).toBe(old.id);
    } finally { await f.close(); }
  });

  test(`defective earlier part reported during review prevents upgrade (${storage})`, async () => {
    const f = await fixture();
    try {
      const old = f.manifestation();
      await f.add(old.id, "audio/mpeg");
      if (storage === "converted") convertApplication(f.db);
      const candidate = await f.stage(2);
      const first = await f.add(candidate.id, "audio/mp4", 0, true);
      await f.add(candidate.id, "audio/mp4", 1, true);
      const review = model(() => { f.block(first.source_release_id!); return good; });
      expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("retained");
      expect(review.calls).toHaveLength(1);
      expect(f.repo.getJsonState(bookUpgradeKey(candidate.id))).toMatchObject({ status: "retained" });
      expect(f.repo.assets.editions(f.book.id).audio?.manifestation.id).toBe(old.id);
      expect(f.repo.assets.getManifestation(candidate.id)?.preferred_score).toBe(PENDING_EDITION_SCORE);
      expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    } finally { await f.close(); }
  });

  test(`defective multipart repair leaves the explicit selection intact (${storage})`, async () => {
    const f = await fixture();
    try {
      const { repo, book } = f;
      const old = f.manifestation(), original = await f.add(old.id, "audio/mpeg");
      if (storage === "converted") {
        await f.add(f.manifestation().id, "audio/mp4");
        convertApplication(f.db);
        f.db.run("UPDATE lifecycle_publications SET version_id=? WHERE item_id=?", ["book:" + old.id, "audio:" + book.id]);
      }
      const key = bookManualSelectionKey(book.id, "audio"), choice = { selectedAt: "manual" };
      repo.setJsonState(key, choice);
      const report = repo.createJob({ type: "import", bookId: book.id, releaseId: original.source_release_id,
        payload: { userReportedIssue: true } });
      const candidate = f.manifestation();
      stageBookRepair(repo, { bookId: book.id, media: "audio", candidateId: candidate.id, parts: 2, reviewJobId: report.id });
      const first = await f.add(candidate.id, "audio/mp4");
      f.block(first.source_release_id!);
      await f.add(candidate.id, "audio/mp4", 1);
      expect(await finalizeBookUpgrade(repo, f.settings, candidate.id)).toBe("retained");
      expect(repo.assets.editions(book.id).audio?.manifestation.id).toBe(old.id);
      expect(repo.getJsonState<typeof choice>(key)).toEqual(choice);
    } finally { await f.close(); }
  });

  test(`defective requested audio stays pending instead of becoming a ready alternate (${storage})`, async () => {
    const f = await fixture();
    try {
      const { repo, book } = f;
      const old = f.manifestation();
      await f.add(old.id, "audio/mpeg");
      if (storage === "converted") convertApplication(f.db);
      const jobId = queueAudioEditionRequest(repo, book.id, "dramatized").jobId!;
      const candidate = repo.assets.addManifestation({ bookId: book.id, kind: "audio", preferredScore: PENDING_EDITION_SCORE });
      stageAudioEdition(repo, jobId, candidate.id, 2);
      for (const index of [0, 1]) {
        const asset = await f.add(candidate.id, "audio/mp4", index);
        recordAudioEditionPart(repo, jobId, candidate.id, index, { releaseId: asset.source_release_id!, downloadJobId: jobId });
        if (!index) f.block(asset.source_release_id!);
      }
      await finalizeAudioEdition(repo, jobId, candidate.id);
      expect(readAudioEditionStatus(repo, book.id, "dramatized").status).not.toBe("ready");
      expect(repo.assets.getManifestation(candidate.id)?.preferred_score).toBe(PENDING_EDITION_SCORE);
      expect(repo.assets.editions(book.id).audio?.manifestation.id).toBe(old.id);
    } finally { await f.close(); }
  });
}

test.each(["conversion","revision 28","failed","manual"])("an earlier first download waits for review after %s", async mode => {
  const f = await fixture("ebook",true);
  try {
    const {book,settings} = f;
    if (mode !== "conversion") convertApplication(f.db);
    const reader = f.repo.identity.upsertUser({provider:"local",providerUserId:"one",username:"one"});
    f.repo.catalog.recordRequest(book.id,reader.id);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const register = async (title:string,automatic:boolean) => {
      const torrentBytes = bencode.encode({info:{name:title+".pdf",length:10,"piece length":16384,pieces:Buffer.alloc(20)}});
      const source = {provider:"fixture",providerGuid:title,url:"https://fixture.invalid/"+title,
        infoHash:inspectMetainfo(torrentBytes).infoHash};
      f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
      const {jobId} = await service.runSnatch(f.repo,settings,{...source,bookId:book.id,mediaType:"ebook",title},
        {automatic,requiresDemand:automatic,bookTorrentClient:client});
      const record = client.records.get(source.infoHash)!;
      writeFileSync(record.files[0]!.path,"%PDF-1.4\n%");
      Object.assign(record.snapshot,{complete:true,state:"seeding",bytesDone:10});
      return jobId!;
    };
    const writer = await register("first",mode !== "manual");
    if (mode === "failed") {
      const claim = f.repo.operations.claim("download",{id:f.repo.getJobExecution(writer)!.run_id,
        concurrency:1,leaseMs:30_000})!;
      f.repo.operations.advance(claim,()=>({to:"retry",reason:"Interrupted",at:0,limit:1}));
      expect(f.repo.getJobStatus(writer)).toBe("failed");
    }
    if (mode === "manual") f.repo.setJsonState(bookManualSelectionKey(book.id,"ebook"),
      {releaseTitle:"first",selectedAt:new Date().toISOString()});
    const id = f.repo.assets.listManifestationsByBook(book.id)[0]!.id;
    // Recreate the previous binary's empty, immediately eligible edition.
    f.repo.assets.setManifestationPreference(id,0);
    expect(f.db.run("DELETE FROM app_state WHERE key=?",[bookUpgradeKey(id)]).changes).toBe(1);
    if (mode === "conversion") convertApplication(f.db);
    else {
      legacyWriterCommands(f.db);
      f.db.exec("DROP TABLE lifecycle_writer_destinations; UPDATE lifecycle_installation SET revision=28");
    }
    f.reopen();
    expect(f.repo.getJsonState(bookUpgradeKey(id))).toMatchObject({status:"staged",parts:1});
    expect(f.repo.assets.getManifestation(id)?.preferred_score).toBe(PENDING_EDITION_SCORE);
    if (mode === "failed") f.repo.retryJob(writer);
    const chosen = mode === "manual" ? writer : await register("preferred",false);
    const tick = operationDispatcher({repo:f.repo,getSettings:()=>settings,bookTorrentClient:client,onLog() {}});
    for (let i=0;i<6 && f.repo.getJobStatus(chosen)!=="succeeded";i++) expect(await tick()).toBe(true);
    expect(f.repo.getJobStatus(writer)).toBe("succeeded");
    expect(f.repo.getJsonState(bookUpgradeKey(id))).toMatchObject({status:mode === "manual" ? "active" : "retained"});
    const selected = f.repo.assets.findAssetByProducer(chosen)!;
    expect(f.repo.assets.editions(book.id).ebook?.manifestation.id).toBe(selected.manifestation_id!);
    expect(client.adds).toHaveLength(mode === "manual" ? 1 : 2);
  } finally {await f.close();}
});

test.each(["conversion","revision 26","revision 27"])("unfinished alternate is hidden during %s but complete alternates remain playable",async mode => {
  const f = await fixture("audio",true);
  try {
    if (mode !== "conversion") convertApplication(f.db);
    const current = f.manifestation();
    await f.add(current.id,"audio/mpeg");
    const alternate = f.manifestation();
    f.repo.assets.setManifestationPreference(alternate.id,-1);
    await f.add(alternate.id,"audio/mpeg");
    const candidate = await f.stage(mode === "revision 27" ? 1 : 2);
    await f.add(candidate.id,"audio/mp4");
    f.repo.assets.setManifestationPreference(candidate.id,-1);
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).not.toBeNull();
    if (mode === "conversion") convertApplication(f.db);
    else f.db.run("UPDATE lifecycle_installation SET revision=?", [mode === "revision 27" ? 27 : 26]);
    f.reopen();
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    expect(f.repo.assets.listAssetsByManifestation(candidate.id)).toHaveLength(1);
    expect(f.repo.assets.getManifestationWithContainers(alternate.id)).not.toBeNull();
    expect(f.repo.assets.editions(f.book.id).audio?.manifestation.id).toBe(current.id);
  } finally { await f.close(); }
});

test.each(["choice","producer","origin","crossed files","changed during review"])(
  "a complete-looking book cannot publish with missing or changed ownership: %s", async fault => {
    const f = await fixture("audio", true);
    try {
      const old = f.manifestation();
      await f.add(old.id, "audio/mpeg");
      convertApplication(f.db);
      const candidate = await f.stage(2);
      const a = await f.add(candidate.id,"audio/mp4",0,true);
      const b = await f.add(candidate.id,"audio/mp4",1,true);
      const version = "book:"+candidate.id;
      const loseChoice = () => expect(f.db.run("DELETE FROM lifecycle_choices WHERE version_id=?",[version]).changes).toBe(1);
      if (fault === "choice") loseChoice();
      if (fault === "producer") expect(f.db.run("DELETE FROM book_import_outputs WHERE asset_id=?",[a.id]).changes).toBe(1);
      if (fault === "origin") expect(f.db.run("DELETE FROM lifecycle_version_transfers WHERE version_id=? AND acquisition_id=?",
        [version,"book:"+b.source_release_id]).changes).toBe(1);
      if (fault === "crossed files") expect(f.db.run(`UPDATE lifecycle_file_sources SET acquisition_id=
        CASE WHEN acquisition_id=?1 THEN ?2 ELSE ?1 END WHERE version_id=?3`,
        ["book:"+a.source_release_id,"book:"+b.source_release_id,version]).changes).toBe(2);
      f.reopen();
      const review = model(() => { loseChoice(); return good; });
      expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("retained");
      expect(review.calls).toHaveLength(fault === "changed during review" ? 1 : 0);
      expect(f.repo.assets.editions(f.book.id).audio?.manifestation.id).toBe(old.id);
    } finally { await f.close(); }
  });

test.each(["valid","producer","destination","origin","file","hold","during review","empty client","different client"])(
  "one-part publication checks the actual output again after restart: %s", async fault => {
    const f = await fixture("audio", true);
    try {
      const old = f.manifestation();
      await f.add(old.id, "audio/mpeg");
      convertApplication(f.db);
      const candidate = await f.stage();
      const asset = await f.add(candidate.id,"audio/mp4",0,{});
      expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
      const version = "book:"+candidate.id;
      const writer = f.repo.assets.producerForAsset(asset.id)!;
      const loseProducer = () => expect(f.db.run("DELETE FROM book_import_outputs WHERE asset_id=?",[asset.id]).changes).toBe(1);
      if (fault === "producer") loseProducer();
      if (fault === "destination") expect(f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.manifestationId',?) WHERE id=?",
        [old.id,writer]).changes).toBe(1);
      if (fault === "origin") expect(f.db.run("DELETE FROM lifecycle_version_transfers WHERE version_id=?",[version]).changes).toBe(1);
      if (fault === "file") expect(f.db.run("DELETE FROM lifecycle_file_sources WHERE version_id=?",[version]).changes).toBe(1);
      if (fault === "hold") expect(f.db.run("INSERT INTO lifecycle_origin_holds(version_id) VALUES(?)",[version]).changes).toBe(1);
      f.reopen();
      const review = model(() => {
        if (fault === "during review") loseProducer();
        if (fault.endsWith("client")) expect(f.db.run("UPDATE lifecycle_transfers SET client_id=?",
          [fault === "empty client" ? "" : "another client"]).changes).toBe(1);
        return good;
      });
      expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe(fault === "valid" ? "active" : "retained");
      expect(review.calls).toHaveLength(fault === "valid" || fault === "during review" || fault.endsWith("client") ? 1 : 0);
      expect(f.chosen()).toBe(fault === "valid" ? candidate.id : old.id);
      expect(!!f.repo.assets.getManifestationWithContainers(candidate.id)).toBe(fault === "valid");
    } finally { await f.close(); }
  });

test("book upgrades require every semantic requirement; format preference cannot override uncertainty or equal quality", () => {
  expect(assessBookQuality(good).upgrade).toBe(true);
  for (const requirement of Object.keys(good.requirements) as Array<keyof typeof good.requirements>) {
    for (const value of ["unknown", "incompatible"] as const)
      expect(assessBookQuality({ ...good, requirements: { ...good.requirements, [requirement]: value } }).upgrade).toBe(false);
  }
  for (const improvement of ["equal", "worse", "unknown"] as const)
    expect(assessBookQuality({ ...good, improvement }).upgrade).toBe(false);
  expect(assessBookQuality(good, false).upgrade).toBe(false);
});

test("staged multipart audio is invisible until every verified part passes the actual SDK reviewer; old manifestation survives", async () => {
  const f = await fixture();
  try {
    const old = f.manifestation(); await f.add(old.id, "audio/mpeg");
    const candidate = await f.stage(2); await f.add(candidate.id, "audio/mp4", 0);
    const review = model([good]);
    expect(f.chosen()).toBe(old.id);
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("waiting");
    expect(review.calls).toHaveLength(0);
    await f.add(candidate.id, "audio/mp4", 1);
    expect(f.chosen()).toBe(old.id);
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("active");
    expect(f.chosen()).toBe(candidate.id);
    expect(f.repo.assets.listAssetsByManifestation(old.id)).toHaveLength(1);
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("active");
    expect(review.calls).toHaveLength(1);
    expect(JSON.stringify(review.calls[0])).toContain("translation/translator");
    expect(JSON.stringify(review.calls[0])).toContain("transcoding alone does not improve sound quality");
    expect(JSON.stringify(f.repo.getJsonState(bookUpgradeKey(candidate.id)))).toContain("compatible");
  } finally { await f.close(); }
});

test("visual ebook PDF can beat EPUB, but only a verified compatible judgment promotes it", async () => {
  const f = await fixture("ebook");
  try {
    const old = f.manifestation(); await f.add(old.id, "application/epub+zip");
    const candidate = await f.stage(); await f.add(candidate.id, "application/pdf");
    expect(f.chosen()).toBe(old.id);
    const review = model([{ ...good, requirements: { ...good.requirements, narration: "not-applicable" }, reason: "The visual cookbook PDF preserves the same edition's diagrams and layout." }]);
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("active");
    expect(f.chosen()).toBe(candidate.id);
    expect(JSON.stringify(review.calls[0])).toContain("visual cookbook");
    expect(f.repo.assets.listAssetsByManifestation(old.id)).toHaveLength(1);
  } finally { await f.close(); }
});

test("manual choices and concurrent incumbent changes fence both staging and promotion", async () => {
  const f = await fixture();
  try {
    const old = f.manifestation(); await f.add(old.id, "audio/mpeg");
    const candidate = await f.stage(); await f.add(candidate.id, "audio/mp4");
    const review = model(() => { f.repo.setJsonState(bookManualSelectionKey(f.book.id, "audio"), { manual: true }); return good; });
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("retained");
    expect(f.chosen()).toBe(old.id);
    expect(() => stageBookUpgrade(f.repo, { bookId: f.book.id, media: "audio", baseline: currentBookQualityBaseline(f.repo, f.book.id, "audio")!,
      candidateId: f.manifestation().id, parts: 1, preflight: good })).toThrow("manual choice");
  } finally { await f.close(); }
  const g = await fixture();
  try {
    const old = g.manifestation(); await g.add(old.id, "audio/mpeg");
    const candidate = await g.stage(); await g.add(candidate.id, "audio/mp4");
    const review = model(() => { g.repo.assets.setManifestationPreference(old.id, 5); return good; });
    expect(await finalizeBookUpgrade(g.repo, g.settings, candidate.id, review.provider)).toBe("retained");
    expect(g.chosen()).toBe(old.id);
  } finally { await g.close(); }
});

test("bad file sizes never invoke the reviewer or activate a candidate", async () => {
  const f = await fixture();
  try {
    const old = f.manifestation(); await f.add(old.id, "audio/mpeg");
    const candidate = await f.stage(); const asset = await f.add(candidate.id, "audio/mp4");
    const file = f.repo.assets.getAssetFiles(asset.id)[0]!;
    await fs.truncate(file.path, 1);
    const review = model([good]);
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("retained");
    expect(review.calls).toHaveLength(0); expect(f.chosen()).toBe(old.id);
  } finally { await f.close(); }
});

test("relocation during the first physical proof cannot activate an unverified book file", async () => {
  const f = await fixture("audio", true);
  try {
    convertApplication(f.db);
    const old = f.manifestation(); await f.add(old.id, "audio/mpeg");
    const candidate = await f.stage();
    const asset = await f.add(candidate.id, "audio/mp4", 0, {});
    const file = f.repo.assets.getAssetFiles(asset.id)[0]!;
    const pending = finalizeBookUpgrade(f.repo, f.settings, candidate.id, model([good]).provider);
    // Leave the verified bytes intact; only the database binding changes.
    f.repo.assets.relocateAssetFile(file.id, file.path, file.path + ".missing");
    expect(await pending).toBe("retained");
    f.reopen();
    expect(f.chosen()).toBe(old.id);
    expect(f.repo.getJsonState(bookUpgradeKey(candidate.id))).toMatchObject({ status: "retained" });
  } finally { await f.close(); }
});

test.each([
  ["active", "better"], ["retained", "better"], ["retained", "equal"],
] as const)("a late book review preserves the first %s decision (late: %s)", async (winner, late) => {
  const f = await fixture("audio", true);
  try {
    convertApplication(f.db);
    const old = f.manifestation(); await f.add(old.id, "audio/mpeg");
    const candidate = await f.stage(); await f.add(candidate.id, "audio/mp4", 0, {});
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const slow = model(async () => {
      entered.resolve();
      await release.promise;
      return { ...good, improvement: late };
    });
    const pending = finalizeBookUpgrade(f.repo, f.settings, candidate.id, slow.provider);
    await entered.promise;
    const first = model([{ ...good, improvement: winner === "active" ? "better" : "equal", reason: "First decision" }]);
    const result = await finalizeBookUpgrade(f.repo, f.settings, candidate.id, first.provider);
    const saved = f.repo.getJsonState<object>(bookUpgradeKey(candidate.id));
    const changes = f.db.query("SELECT total_changes()").values();
    release.resolve();
    expect(await pending).toBe(winner);
    expect(result).toBe(winner);
    expect(f.db.query("SELECT total_changes()").values()).toEqual(changes);
    f.reopen();
    expect(f.chosen()).toBe(winner === "active" ? candidate.id : old.id);
    expect(f.repo.getJsonState<object>(bookUpgradeKey(candidate.id))).toEqual(saved);
  } finally { await f.close(); }
});

test.each(["managed","historical","old report","lost registration","moved client","revoked",
  "missing pin","old managed","old observed","old moved","old unproven"])(
  "a wrong-file report can publish another file from the same release after restart: %s", async mode => {
  const f = await fixture("ebook", true);
  try {
    const historical = mode === "historical" || mode === "old report";
    if (!historical) convertApplication(f.db);
    const {repo,book} = f;
    const old = f.manifestation();
    const original = await f.add(old.id,"application/pdf",0,{});
    if (historical) convertApplication(f.db);
    const job = repo.createJob({type:"import",bookId:book.id,releaseId:original.source_release_id,
      payload:{userReportedIssue:true}});
    const candidate = repo.assets.ensureManifestation("book-repair:"+job.id, {
      bookId:book.id,kind:"ebook",preferredScore:PENDING_EDITION_SCORE,
    });
    stageBookRepair(repo,{bookId:book.id,media:"ebook",candidateId:candidate.id,parts:1,reviewJobId:job.id});
    const key = "book-quality-repair:" + candidate.id;
    expect(repo.getJsonState(key)).toMatchObject({reported:{
      releaseId:original.source_release_id,clientId:historical ? null : "fixture",
    }});
    const source = path.join(f.root,"correct.pdf");
    await fs.writeFile(source,"%PDF-1.4 Correct edition");
    const file = await adoptBookContent(f.root,source);
    const size = (await fs.stat(file)).size;
    repo.assets.addAsset({bookId:book.id,manifestationId:candidate.id,sequenceInManifestation:0,
      producerJobId:job.id,sourceReleaseId:original.source_release_id,kind:"single",mime:"application/pdf",totalSize:size,
      files:[{path:file,sourcePath:source,size,start:0,end:size-1,durationMs:0}]});
    if (mode.startsWith("old ") || mode === "missing pin") {
      expect(f.db.run("UPDATE app_state SET value_json=json_remove(value_json,'$.reported') WHERE key=?",[key]).changes).toBe(1);
      if (mode === "old managed" || mode === "old moved" || mode === "old observed") {
        const hash = repo.bookReleases.get(job.release_id!)!.info_hash;
        const binding = repo.bookTorrents.get(hash)!;
        if (mode === "old observed") {
          expect(f.db.run("UPDATE torrent_keys SET observation_json=?",[
            JSON.stringify({ref:{nativeId:hash,clientId:binding.client_id}})]).changes).toBe(1);
        } else repo.setJsonState("canonical-book-download:"+binding.client_id+":"+hash,{rootToken:binding.root_token});
      }
      if (mode !== "missing pin") {
        f.db.run("UPDATE manifestation_keys SET preferred_score=-1 WHERE id=?",[candidate.id]);
        f.db.run("UPDATE lifecycle_installation SET revision=27");
      }
    }
    if (mode === "moved client" || mode === "old moved" || mode === "missing pin")
      expect(f.db.run("UPDATE lifecycle_transfers SET client_id='different'").changes).toBe(1);
    f.reopen();
    expect(f.repo.assets.getManifestationWithContainers(candidate.id)).toBeNull();
    if (mode === "lost registration")
      expect(f.db.run("DELETE FROM lifecycle_version_transfers WHERE version_id=?",["book:"+candidate.id]).changes).toBe(1);
    const finish = finalizeBookUpgrade(f.repo,f.settings,candidate.id);
    const valid = historical || mode === "managed" || mode === "old managed" || mode === "old observed";
    if (mode === "revoked") {
      expect(f.db.run("UPDATE jobs SET payload_json='{}' WHERE id=?",[job.id]).changes).toBe(1);
      await expect(finish).rejects.toThrow("Invalid explicit book repair provenance");
    } else expect(await finish).toBe(valid ? "active" : "retained");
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
  let source:ReturnType<typeof spyOn>|undefined;
  try {
    const old = f.manifestation(), asset = await f.add(old.id,"application/pdf");
    convertApplication(f.db);
    const repo = f.repo, bookId = f.book.id;
    const release = repo.bookReleases.get(asset.source_release_id!)!;
    const job = repo.createJob({type:"import",bookId,releaseId:release.id,payload:{userReportedIssue:true}});
    const dir = path.join(f.root,"report");
    await fs.mkdir(dir);
    for (const name of ["first","second"]) await fs.writeFile(path.join(dir,name+".pdf"),"PDF "+name);
    source = spyOn(RtorrentClient.prototype,"getImportSource").mockResolvedValue({basePath:dir,selectedPaths:[]});
    const review = model(() => {
      repo.bookTorrents.reserve({infoHash:release.info_hash,bookId,clientId:"fixture",rootPath:f.root,rootToken:randomUUID()});
      repo.bookTorrents.attach(release.info_hash,release.id);
      return {selectedIndices:[0],confidence:1,reason:"Alternate file"};
    });
    await expect(processImportJob({repo,getSettings:()=>f.settings,modelProvider:review.provider,onLog(){}},job))
      .rejects.toThrow("Repair source changed during inspection");
    f.reopen();
    expect(f.chosen()).toBe(old.id);
    expect(f.repo.assets.findAssetByProducer(job.id)).toBeNull();
    expect(f.repo.assets.listManifestationsByBook(bookId)).toHaveLength(1);
  } finally { source?.mockRestore(); await f.close(); }
});

test("overlapping book repairs commit the verified preference only once", async () => {
  const f = await fixture("audio", true);
  try {
    convertApplication(f.db);
    const { repo, book } = f;
    const original = await f.add(f.manifestation().id, "audio/mpeg");
    const report = repo.createJob({ type: "import", bookId: book.id, releaseId: original.source_release_id,
      payload: { userReportedIssue: true } });
    const candidate = f.manifestation();
    stageBookRepair(repo, { bookId: book.id, media: "audio", candidateId: candidate.id, parts: 1, reviewJobId: report.id });
    await f.add(candidate.id, "audio/mp4", 0, { repairReviewJobId: report.id });
    const finalize = () => finalizeBookUpgrade(repo, f.settings, candidate.id);
    expect(await Promise.all([finalize(), finalize()])).toEqual(["active", "active"]);
    f.reopen();
    expect(f.repo.assets.getManifestation(candidate.id)?.preferred_score).toBe(1);
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id)).toBe("active");
  } finally { await f.close(); }
});

test.each(["kept","removed","redirected"])("a verified book upgrade pins its discovery handoff across review: %s", async handoff => {
  const f = await fixture("audio",true);
  try {
    convertApplication(f.db);
    const {repo,book} = f;
    const old = f.manifestation();
    await f.add(old.id,"audio/mpeg");
    const candidate = await f.stage();
    const unrelated = repo.createJob({type:"acquire",bookId:book.id,payload:{media:["audio"]}});
    const parent = repo.createJob({type:"acquire",bookId:book.id,payload:{media:["audio"]}});
    const asset = await f.add(candidate.id,"audio/mp4",0,{});
    const writer = repo.assets.producerForAsset(asset.id)!;
    repo.transaction(() => {
      repo.linkContinuation(parent.id,writer);
      repo.acquisitionParts!.pinCoordinator("book:"+candidate.id,parent.id,writer);
    });
    if (handoff === "redirected")
      expect(f.db.run("UPDATE lifecycle_job_handoffs SET previous_job_id=? WHERE job_id=?",[unrelated.id,writer]).changes).toBe(1);
    const review = model(() => {
      if (handoff === "removed")
        expect(f.db.run("DELETE FROM lifecycle_job_handoffs WHERE job_id=?",[writer]).changes).toBe(1);
      return good;
    });
    const status = await finalizeBookUpgrade(repo,f.settings,candidate.id,review.provider);
    expect(review.calls).toHaveLength(1);
    f.reopen();
    expect(status).toBe(handoff === "removed" ? "retained" : "active");
    expect(f.chosen()).toBe(handoff === "removed" ? old.id : candidate.id);
    if (handoff === "redirected")
      expect(f.db.query("SELECT publisher_id IS NULL FROM lifecycle_publications WHERE status='active'").values()).toEqual([[1]]);
    if (handoff === "kept") {
      const publication = () => f.db.query(`SELECT p.publisher_id,v.acquisition_id FROM lifecycle_publications p
        JOIN lifecycle_versions v ON v.id=p.version_id WHERE p.status='active'`).values();
      expect(publication()).toEqual([["discovery:"+parent.id,"book:"+asset.source_release_id]]);
      f.repo.assets.setManifestationPreference(old.id,0);
      expect(publication()).toEqual([["discovery:"+parent.id,"book:"+asset.source_release_id]]);
      f.repo.assets.setManifestationPreference(old.id,5);
      expect(f.db.query("SELECT publisher_id IS NULL FROM lifecycle_publications WHERE status='active'").values()).toEqual([[1]]);
    }
  } finally { await f.close(); }
});

test("same-size canonical replacement during the awaited reviewer cannot activate an upgrade", async () => {
  const f = await fixture();
  try {
    const old = f.manifestation(); await f.add(old.id, "audio/mpeg");
    const candidate = await f.stage(); const asset = await f.add(candidate.id, "audio/mp4");
    const file = f.repo.assets.getAssetFiles(asset.id)[0]!;
    const review = model(() => {
      writeFileSync(file.path + ".replacement", Buffer.alloc(file.size, 120));
      renameSync(file.path + ".replacement", file.path);
      return good;
    });
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("retained");
    expect(review.calls).toHaveLength(1); expect(f.chosen()).toBe(old.id);
    expect(JSON.stringify(f.repo.getJsonState(bookUpgradeKey(candidate.id)))).toContain("bytes changed");
  } finally { await f.close(); }
});

test("missing imported files retain the staged candidate rather than promoting or failing the primary import", async () => {
  const f = await fixture("ebook");
  try {
    const old = f.manifestation(); await f.add(old.id, "application/pdf");
    const candidate = await f.stage(); const asset = await f.add(candidate.id, "application/epub+zip");
    await fs.unlink(f.repo.assets.getAssetFiles(asset.id)[0]!.path);
    const review = model([good]);
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id, review.provider)).toBe("retained");
    expect(f.chosen()).toBe(old.id); expect(review.calls).toHaveLength(0);
  } finally { await f.close(); }
});

test("quality reviewer without credentials declines safely instead of trusting a container ranking", async () => {
  const settings = defaultSettings(); settings.agents.apiKey = "";
  expect(await assessBookUpgrade(settings, { title: "Book", author: "Author", description: null,
    media: "audio", editionPreference: "", current: {}, candidate: {}, phase: "release" })).toBeNull();
});

test("an imported upgrade without a reviewer stays retained", async () => {
  const f = await fixture();
  try {
    const old = f.manifestation(); await f.add(old.id, "audio/mpeg");
    const candidate = await f.stage(); await f.add(candidate.id, "audio/mp4");
    f.settings.agents.apiKey = "";
    expect(await finalizeBookUpgrade(f.repo, f.settings, candidate.id)).toBe("retained");
    expect(f.repo.getJsonState(bookUpgradeKey(candidate.id))).toMatchObject({
      status: "retained", reason: "No quality reviewer available", assessment: null,
    });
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
    convertApplication(f.db);
    f.db.run("UPDATE lifecycle_publications SET version_id=?", ["book:" + choice.id]);
    f.repo.bookReleases.setStatus(alternate.source_release_id!, "failed");
    expect(currentBookQualityBaseline(f.repo, f.book.id, "audio")?.id).toBe(choice.id);
  } finally { await f.close(); }
});

for (const storage of ["original", "converted"]) test(`an invalid preferred ebook does not hide the remaining valid upgrade baseline (${storage})`, async () => {
  const f = await fixture("ebook");
  try {
    const valid = f.manifestation(); await f.add(valid.id, "application/pdf");
    const invalid = f.manifestation(), invalidAsset = await f.add(invalid.id, "application/epub+zip");
    f.repo.assets.setManifestationPreference(invalid.id, 10);
    if (storage === "converted") {
      convertApplication(f.db);
      f.db.exec(`CREATE TEMP TRIGGER no_fallback BEFORE INSERT ON lifecycle_publications
        BEGIN SELECT RAISE(ABORT,'blocked fallback'); END;`);
      expect(() => f.repo.bookReleases.setStatus(invalidAsset.source_release_id!, "failed")).toThrow("blocked fallback");
      expect(f.repo.bookReleases.get(invalidAsset.source_release_id!)?.status).toBe("imported");
      expect(f.repo.assets.editions(f.book.id).ebook?.manifestation.id).toBe(invalid.id);
      f.db.exec("DROP TRIGGER no_fallback");
    }
    f.repo.bookReleases.setStatus(invalidAsset.source_release_id!, "failed", "Wrong imported ebook");
    expect(currentBookQualityBaseline(f.repo, f.book.id, "ebook")?.id).toBe(valid.id);
    expect(f.repo.assets.editions(f.book.id).ebookAsset?.mime).toBe("application/pdf");
    f.repo.bookReleases.setStatus(invalidAsset.source_release_id!, "imported");
    // Recovery of an alternate must not displace a working publication.
    expect(f.repo.assets.editions(f.book.id).ebook?.manifestation.id).toBe(storage === "converted" ? valid.id : invalid.id);
  } finally { await f.close(); }
});

for (const storage of ["original", "converted"]) test(`RSS acquisition stages an ebook upgrade, download/import verifies and promotes it without changing audio or deleting old files (${storage})`, async () => {
  const f = await fixture("ebook");
  try {
    const old = f.manifestation(); await f.add(old.id, "application/epub+zip");
    if (storage === "converted") convertApplication(f.db);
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
    const job = f.repo.createJob({ type: "acquire", bookId: f.book.id, payload: { bookId: f.book.id, media: ["ebook"], feedCandidateIds: ids, considerUpgrade: true } });
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"));
    const review = model([{ selections: [{ parts: [0], manifestation: { label: "Same illustrated edition", editionNote: null, language: "en" } }], confidence: 1, reason: "Same complete edition" }, good,
      { selectedIndices: [0], confidence: 1, reason: "Complete PDF" }, good]);
    const ctx = { repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider, bookTorrentClient: client, onLog() {} };
    await processAcquireJob(ctx, job);
    expect(client.adds).toHaveLength(1); expect(f.chosen()).toBe(old.id);
    const record = client.records.get(metadata.infoHash)!;
    await fs.writeFile(record.files[0]!.path, bytes);
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: bytes.length });
    await processDownloadJob(ctx, f.repo.listJobsByType("download")[0]!);
    expect(f.repo.listJobsByType("import")).toHaveLength(0);
    expect(f.chosen()).not.toBe(old.id);
    expect(f.repo.assets.listAssetsByManifestation(old.id)).toHaveLength(1);
    expect(f.repo.assets.getManifestation(audio.id)?.preferred_score).toBe(0);
    if (storage === "converted") {
      expect(f.db.query(`SELECT status,phase,item_id FROM lifecycle_acquisitions a
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id WHERE reason='upgrade'`).values())
        .toEqual([["finished","imported","ebook:" + f.book.id]]);
      expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    }
    expect(review.calls).toHaveLength(4);
  } finally { await f.close(); }
});

for (const at of ["queued", "search", "add", "lost-reply", "manual-after-lost", "pin", "renew", "second-reader", "one-shot",
  "handoff", "resume-read", "running", "late-reader", "pause-retry"] as const) {
  test(`automatic book acquisition rechecks demand around external work: ${at}`, async () => {
    const f = await fixture("ebook");
    const search = spyOn(service, "runSearchBatch");
    try {
      convertApplication(f.db);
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
      const ctx = {repo,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
      const add = client.ensureAdded.bind(client);
      client.ensureAdded = async input => {
        const ref = await add(input);
        if (at === "add" || at === "second-reader") withdraw();
        if (at === "lost-reply" || at === "manual-after-lost") throw new Error("Lost acknowledgement");
        return ref;
      };
      if (at === "one-shot") withdraw();
      const jobId = at === "one-shot" ? (await libraryRouter.routes.acquire.handler({
        repo,startTime:0,request:new Request("http://fixture.invalid"),session:null,
      }, { bookId:book.id,media:["ebook"] })).jobId : service.triggerAutoAcquire(repo,book.id,["ebook"]);
      if (at === "queued" || at === "renew") withdraw();
      if (at === "pin") {
        f.db.exec(`CREATE TRIGGER reject_pin BEFORE UPDATE OF state_json ON operations
          WHEN NEW.kind='acquire' AND json_type(NEW.state_json,'$.ebook.adding')='object'
          BEGIN SELECT raise(ABORT,'pin interrupted'); END`);
        await expect(operationDispatcher(ctx)()).rejects.toThrow("pin interrupted");
        expect(f.db.query("SELECT 1 FROM app_state WHERE key GLOB 'torrent-retirement:admission:v1:*'").get()).toBeNull();
        withdraw();
        f.db.exec("DROP TRIGGER reject_pin; UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      }
      if (at === "renew") {
        const advance = repo.operations.advance.bind(repo.operations);
        const finish = spyOn(OperationStore.prototype,"advance").mockImplementationOnce((claim,apply) => {
          // The other request joins after the worker observes no demand,
          // but before it takes the write lock to close the reservation.
          repo.catalog.recordRequest(book.id,reader.id);
          expect(service.triggerAutoAcquire(repo,book.id,["ebook"])).toBe(jobId);
          return advance(claim,apply);
        });
        try {
          expect(await operationDispatcher(ctx)()).toBe(true);
          expect(finish).toHaveBeenCalledTimes(1);
          expect(search).not.toHaveBeenCalled();
          expect(repo.getJobStatus(jobId)).toBe("queued");
        } finally { finish.mockRestore(); }
      }
      if (at === "lost-reply" || at === "manual-after-lost") {
        await expect(operationDispatcher(ctx)()).rejects.toThrow("Lost acknowledgement");
        if (at === "manual-after-lost") repo.setJsonState(bookManualSelectionKey(book.id,"ebook"),
          {releaseId:999,releaseTitle:"A different edition",selectedAt:new Date().toISOString()});
        else withdraw();
        f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      }
      expect(await operationDispatcher({...ctx,repo:new BooksRepo(f.db)})()).toBe(true);
      const child = ["handoff","resume-read","running","late-reader","pause-retry"].includes(at);
      const wanted = child || at === "second-reader" || at === "one-shot" || at === "renew";
      expect(repo.getJobStatus(jobId)).toBe(wanted ? "succeeded" : "cancelled");
      expect(search).toHaveBeenCalledTimes(at === "queued" ? 0 : 1);
      expect(client.adds).toHaveLength(at === "queued" || at === "search" || at === "pin" ? 0 : 1);
      expect(client.resumes).toHaveLength(0);
      expect(repo.listJobsByType("download")).toHaveLength(wanted ? 1 : 0);
      if (child) {
        const download = repo.listJobsByType("download")[0]!;
        const tick = () => operationDispatcher({...ctx,repo:new BooksRepo(f.db)})();
        expect(await tick()).toBe(true); // subscribe
        const inspect = client.inspect.bind(client);
        if (at === "handoff") withdraw();
        else if (at === "resume-read") {
          let reads = 0;
          client.inspect = async ref => {
            const snapshot = await inspect(ref);
            if (++reads === 2) withdraw();
            return snapshot;
          };
        } else {
          expect(await tick()).toBe(true);
          expect(client.resumes).toEqual([infoHash]);
          withdraw();
          if (at === "late-reader") client.inspect = async ref => {
            const snapshot = await inspect(ref);
            repo.catalog.recordRequest(book.id,reader.id);
            return snapshot;
          };
          if (at === "pause-retry") {
            const pause = client.quiesce.bind(client);
            client.quiesce = async ref => { await pause(ref); throw new Error("Lost pause reply"); };
            await expect(tick()).rejects.toThrow("Lost pause reply");
            f.db.run("UPDATE operations SET due_ms=0 WHERE kind='download'");
          }
        }
        expect(await tick()).toBe(true);
        if (at === "late-reader") {
          expect(repo.getJobStatus(download.id)).toBe("queued");
          expect(client.controls).toEqual([]);
          expect(service.triggerAutoAcquire(repo,book.id,["ebook"])).toBe(download.id);
          expect(await tick()).toBe(true);
          expect(client.resumes).toEqual([infoHash]);
          expect(repo.operations.signalTransfers("torrent:" + infoHash)).toBe(1);
          return;
        }
        expect(repo.getJobStatus(download.id)).toBe("cancelled");
        expect(client.controls).toEqual(at === "running" || at === "pause-retry" ? ["quiesce"] : []);
        expect(client.resumes).toHaveLength(at === "running" || at === "pause-retry" ? 1 : 0);
        expect(repo.catalog.getBook(book.id)?.ebookStatus).toBe("wanted");
        expect(repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([download.release_id!]);
        expect(repo.assets.listAssetsByBook(book.id)).toEqual([]);
        if (at === "running") {
          repo.catalog.recordRequest(book.id,reader.id);
          const upstream = spyOn(globalThis,"fetch").mockResolvedValue(new Response(torrentBytes));
          try {
            const next = service.triggerAutoAcquire(repo,book.id,["ebook"]);
            const again = model([{primaryQuery:"A complete book Author",alternateQuery:null},
              {selections:[{parts:[0]}],confidence:1,reason:"Complete edition"}]);
            await operationDispatcher({...ctx,modelProvider:again.provider})();
            expect(repo.getJobStatus(next)).toBe("succeeded");
            expect(repo.listReleaseDownloadJobs(download.release_id!)).toHaveLength(2);
            await tick();
            await tick();
            expect(client.resumes).toEqual([infoHash,infoHash]);
            expect(client.adds).toEqual([infoHash]);
          } finally { upstream.mockRestore(); }
        }
        return;
      }
      if (wanted) {
        const tick = operationDispatcher({...ctx,repo:new BooksRepo(f.db)});
        expect(await tick()).toBe(true);
        expect(await tick()).toBe(true);
        expect(client.resumes).toEqual([infoHash]);
      }
      if (at === "add" || at === "lost-reply" || at === "manual-after-lost") {
        const release = repo.bookReleases.byInfoHash(infoHash)!;
        expect(release.status).toBe("failed");
        expect(repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([release.id]);
        expect(f.db.query(`SELECT json_array_length(value_json,'$.users') FROM app_state
          WHERE key GLOB 'torrent-retirement:admission:v1:*'`).values()).toEqual([[0]]);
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
    convertApplication(f.db);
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
    const review = model([query, query, picked, ...(audio ? [picked] : [])]);
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"),audio ? "transmission:"+randomUUID() : undefined);
    if (audio) client.beforeAdd = () => { client.failAddReplyOnce = true; };
    const context = () => ({ repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider,
      bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
    const parent = service.triggerAutoAcquire(f.repo, bookId, ["audio", "ebook"]);
    f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [parent]);
    client.failAddReplyOnce = true;
    await expect(operationDispatcher(context())()).rejects.toThrow("Lost add acknowledgment");
    const run = f.repo.getJobExecution(parent)!.run_id;
    const failed = f.repo.operations.get(run)!;
    expect(failed.status).toBe("failed");
    if (audio) {
      expect(JSON.parse(failed.state_json!).audio.adding.cache.infoHash).toBe(audio.infoHash);
      expect(JSON.parse(failed.state_json!).ebook.adding.cache.infoHash).toBe(ebook.infoHash);
      const users = (infoHash:string) => f.repo.registrations.state({clientId:client.id,infoHash}).users;
      expect(users(audio.infoHash)).toHaveLength(1);
      expect(users(ebook.infoHash)).toHaveLength(1);
      expect(f.repo.catalog.withdrawRequest(bookId,reader.id)).toBe(true);
      const settle = async () => {
        f.reopen();
        const claim = f.repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:30_000})!;
        expect(claim.stage).toBe("settle-add");
        await machineHandlers(context()).acquire(claim);
      };
      await settle();
      const pending = f.repo.operations.get(run)!;
      expect(JSON.parse(pending.state_json!).audio).toBeUndefined();
      expect(users(audio.infoHash)).toEqual([]);
      expect(users(ebook.infoHash)).toHaveLength(1);
      const inspect = spyOn(client,"inspect").mockRejectedValueOnce(new Error("client disconnected"));
      await expect(settle()).rejects.toThrow("client disconnected");
      expect(f.repo.operations.get(run)).toMatchObject({status:"failed",state_json:pending.state_json});
      expect(users(ebook.infoHash)).toHaveLength(1);
      f.repo.retryJob(parent);
      expect(f.repo.bookReservations(bookId,["audio","ebook"])).toEqual([]);
      await settle();
      expect(inspect.mock.calls.map(([ref]) => ref.nativeId)).toEqual([ebook.infoHash,ebook.infoHash]);
      expect(users(ebook.infoHash)).toEqual([]);
      expect(f.repo.getJobStatus(parent)).toBe("cancelled");
      expect(f.repo.listJobsByType("download")).toEqual([]);
      expect(client.adds.sort()).toEqual([audio.infoHash,ebook.infoHash].sort());
      expect(search).toHaveBeenCalledTimes(2);
      return;
    }
    expect(JSON.parse(failed.state_json!).audio).toBeUndefined();
    expect(JSON.parse(failed.state_json!).ebook.adding.cache.infoHash).toBe(ebook.infoHash);
    const other = offer(media === "audio" ? "separate.mp3" : "separate.pdf");
    const independent = await service.runSnatch(f.repo, f.settings, { ...other, bookId, mediaType: media },
      { bookTorrentClient: client });
    const owner = independent.jobId!;
    const searches = search.mock.calls.length;
    f.reopen();
    if (scenario === "mismatched audio")
      f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.infoHash',?) WHERE id=?", [ebook.infoHash, owner]);
    if (scenario !== "audio") {
      expect(() => f.repo.retryJob(parent)).toThrow();
      expect(f.repo.operations.get(run)).toMatchObject({ status: "failed", state_json: failed.state_json });
      expect(f.repo.getJobStatus(owner)).toBe("queued");
      return;
    }
    expect(service.triggerAutoAcquire(f.repo, bookId, ["ebook"])).toBe(parent);
    expect(f.repo.bookReservations(bookId, ["audio"])!.map(row => row.job)).toEqual([owner]);
    expect(f.repo.reservationWanted(parent, "audio:" + bookId)).toBe(false);
    expect(f.repo.reservationWanted(parent, "ebook:" + bookId)).toBe(true);
    const claim = f.repo.operations.claim("acquire", { id: run, concurrency: 1, leaseMs: 30_000 });
    await machineHandlers(context()).acquire(claim!);
    expect(f.repo.getJobStatus(parent)).toBe("succeeded");
    expect(f.repo.getJobStatus(owner)).toBe("queued");
    expect(f.repo.bookReleases.byInfoHash(ebook.infoHash)?.status).toBe("snatched");
    expect(f.repo.listJobsByType("download")).toHaveLength(2);
    expect(f.repo.listJobsByType("acquire")).toHaveLength(1);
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
      convertApplication(f.db);
      const feed = feedIdentity({name:"Fixture",baseUrl:"https://fixture.invalid/api"},"ebook");
      f.repo.releaseInbox.ensureFeed(feed,"Fixture","ebook",new Date().toISOString());
      const torrentBytes = bencode.encode({info:{name:"book.pdf",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
      const infoHash = inspectMetainfo(torrentBytes).infoHash;
      const source = {provider:"Fixture",providerGuid:"edition",url:"https://fixture.invalid/edition",infoHash};
      f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
      const ids = f.repo.releaseInbox.ingest(feed,[{...source,title:"A complete book Author English PDF",
        infoHash: outcome === "listing-replaced" ? null : infoHash,
        guid:"edition",mediaType:"ebook", sizeBytes:100,seeders:5,leechers:0,raw:{guid:"edition"}}],new Date().toISOString());
      const job = f.repo.createJob({type:"acquire",bookId:f.book.id,payload:{
        bookId:f.book.id,media:["ebook"],feedCandidateIds:ids,considerUpgrade:true,
      }});
      const review = model([{selections:[{parts:[0]}],confidence:1,reason:"Complete edition"},good]);
      const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"), "transmission:" + randomUUID());
      const ctx = {repo:f.repo,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
      const add = client.ensureAdded.bind(client);
      client.ensureAdded = async input => { await add(input); throw new Error("Lost acknowledgement"); };
      await expect(operationDispatcher(ctx)()).rejects.toThrow("Lost acknowledgement");
      const protections = () => f.db.query(`SELECT json_array_length(value_json, '$.users')
        FROM app_state WHERE key GLOB 'torrent-retirement:admission:v1:*'`).values();
      expect(protections()).toEqual([[1]]);
      expect(f.repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([]);
      if (outcome === "listing-replaced") {
        const changed = bencode.encode({info:{name:"different.pdf",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
        f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes:changed,infoHash:inspectMetainfo(changed).infoHash});
      } else if (outcome === "manual-hold") {
        f.repo.setJsonState(bookManualSelectionKey(f.book.id,"ebook"), {selectedAt:new Date().toISOString()});
      } else {
        const admin = f.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
        const torrent = new TorrentRecordsRepo(f.db).get(client.id,infoHash)!;
        f.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:torrent.id,reason:"Defective"},admin.id);
      }
      if (outcome === "changed-location") client.records.get(infoHash)!.snapshot.location.relativePath = "foreign";
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      const tick = operationDispatcher({...ctx,repo:new BooksRepo(f.db)});
      if (outcome === "listing-replaced") {
        expect(await tick()).toBe(true);
        expect(client.adds).toEqual([infoHash]);
        expect(f.repo.bookReleases.byInfoHash(infoHash)?.status).toBe("snatched");
        expect(f.repo.listJobsByType("download")).toHaveLength(1);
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
        expect(record).toMatchObject({status:"failed",book_id:f.book.id});
        expect(f.repo.bookTorrents.get(infoHash)?.releaseIds).toEqual([record!.id]);
        expect(protections()).toEqual([[0]]);
        expect(f.repo.getJobStatus(job.id)).toBe("succeeded");
      }
      expect(client.adds).toEqual([infoHash]);
      expect(client.resumes).toEqual([]);
      expect(f.repo.listJobsByType("download")).toHaveLength(0);
      expect(f.chosen()).toBe(old.id);
      if (outcome === "manual-hold") {
        const upstream = spyOn(globalThis, "fetch").mockResolvedValue(new Response(torrentBytes));
        try {
          const result = await service.runSnatch(f.repo,f.settings,{
            ...source,bookId:f.book.id,mediaType:"ebook",title:"A complete book Author English PDF",
          }, {bookTorrentClient:client});
          expect(result.jobId).not.toBeNull();
          expect(f.repo.bookReleases.byInfoHash(infoHash)?.status).toBe("snatched");
          expect(f.repo.listJobsByType("download")).toHaveLength(1);
          expect(client.adds).toEqual([infoHash]);
        } finally { upstream.mockRestore(); }
      }
    } finally { await f.close(); }
  });
}

for (const stage of ["observe-transfer", "inspect"]) {
  test.each(["automatic", "fixed", "manual hold before replacement"])("a book blocked after handoff at " + stage + " recovers once: %s", async mode => {
    const f = await fixture("audio", true);
    const search = spyOn(service, "runSearchBatch");
    try {
      convertApplication(f.db);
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
      const step = () => operationDispatcher({repo:f.repo,getSettings:()=>f.settings,modelProvider:review.provider,
        bookTorrentClient:client,downloadNetworkAvailable:async () => true,onLog() {}})();
      const parent = fixed ? queueAudioEditionRequest(f.repo,f.book.id,"narrated").jobId!
        : service.triggerAutoAcquire(f.repo,f.book.id,["audio"]);
      expect(await step()).toBe(true);
      expect(f.repo.getJobStatus(parent)).toBe("succeeded");
      const child = f.repo.listJobsByType("download")[0]!;
      const id = f.repo.getJobExecution(child.id)!.run_id;
      const hash = client.adds[0]!;
      expect(await step()).toBe(true);
      if (stage === "inspect") {
        Object.assign(client.records.get(hash)!.snapshot, {complete:true,state:"seeding",bytesDone:100});
        spyOn(client, "files").mockRejectedValueOnce(new Error("Interrupted inspection"));
        await expect(step()).rejects.toThrow("Interrupted inspection");
        f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
      }
      expect(f.repo.operations.get(id)?.stage).toBe(stage);
      const torrent = new TorrentRecordsRepo(f.db).get(client.id,hash)!;
      f.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:torrent.id,reason:"Defective"},admin.id);
      f.reopen();
      expect(await step()).toBe(true);
      expect(f.repo.getJobStatus(child.id)).toBe("cancelled");
      expect(f.repo.bookReleases.get(child.release_id!)?.status).toBe("failed");
      expect(f.repo.activityReads.decisions([child.id]).get(child.id)?.filter(d => d.reason === "blocked").map(d => d.outcome))
        .toEqual([fixed ? "stop" : "next"]);
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
      const replacements = () => f.repo.listJobsByType("acquire").filter(job => job.id !== parent);
      expect(replacements()).toHaveLength(fixed ? 0 : 1);
      if (mode === "manual hold before replacement") {
        expect(replacements()[0]!.status).toBe("queued");
        const key = bookManualSelectionKey(f.book.id, "audio");
        const hold = { releaseTitle: "Manual selection", selectedAt: new Date().toISOString() };
        f.repo.setJsonState(key, hold);
        f.reopen();
        expect(await step()).toBe(true);
        expect(f.repo.getJsonState<typeof hold>(key)).toEqual(hold);
        expect(f.repo.listJobsByType("download").map(job => job.id)).toEqual([child.id]);
        expect(replacements()[0]!.status).toBe("cancelled");
      } else if (!fixed) {
        expect(await step()).toBe(true);
        expect(replacements().map(job => job.status)).toEqual(["succeeded"]);
      }
      expect(client.adds).toEqual(mode === "automatic" ? [hash, offers.find(offer => offer.infoHash !== hash)!.infoHash] : [hash]);
      expect(client.resumes).toEqual([]);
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
    convertApplication(f.db);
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
    const context = () => ({ repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider,
      bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
    const tick = () => operationDispatcher(context())();
    const [first, second] = offers.map(offer => offer.infoHash);
    const submissions: string[] = [];
    client.beforeAdd = hash => {
      submissions.push(hash);
      if (hash === (firstLost ? first : second)) client.failAddReplyOnce = true;
    };
    const parent = service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"]);
    const run = f.repo.getJobExecution(parent)!.run_id;
    const exhausted = scenario === "explicit parent retry" || scenario === "return after parent failure";
    if (exhausted) f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [parent]);
    await expect(tick()).rejects.toThrow("Lost add acknowledgment");
    if (firstLost) {
      expect(submissions).toEqual([first]);
      expect(f.repo.listJobsByType("download")).toHaveLength(0);
      f.reopen();
      expect(JSON.parse(f.repo.operations.get(run)!.state_json!).ebook.adding)
        .toMatchObject({ part: 0, cache: { infoHash: first } });
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
      expect(await tick()).toBe(true);
      expect(f.repo.getJobStatus(parent)).toBe("succeeded");
      expect(f.repo.listJobsByType("download")).toHaveLength(2);
      expect(client.resumes).toEqual([]);
    }
    if (exhausted) {
      f.reopen();
      expect(f.repo.getJobStatus(parent)).toBe("failed");
      const child = f.repo.listReleaseDownloadJobs(f.repo.bookReleases.byInfoHash(first!)!.id)[0]!;
      expect(child.status).toBe("queued");
      expect(f.repo.bookReleases.byInfoHash(second!)).toBeNull();
      expect(submissions).toEqual([first, second]);

      if (scenario === "explicit parent retry") {
        // Retry before renewed demand can mask a conflict with the parent's own delegate.
        expect(f.repo.retryJob(parent).status).toBe("queued");
      } else {
        expect(f.db.query("SELECT status FROM lifecycle_acquisitions WHERE id=?").get("discovery:"+parent))
          .toEqual({status:"open"});
      }
      const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "next", username: "next" });
      f.repo.catalog.recordRequest(f.book.id, reader.id);
      const joined = service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"]);
      if (scenario === "return after parent failure") expect(joined).toBe(parent);
      else expect([parent, child.id]).toContain(joined);
      expect(f.repo.getJobStatus(parent)).toBe("queued");
      expect(f.repo.getJobExecution(parent)!.run_id).toBe(run);
      expect(f.repo.listJobsByType("acquire")).toHaveLength(1);
      expect(f.repo.getJobStatus(child.id)).toBe("queued");
    }
    if (!firstLost) f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now() + 60_000, run]);
    async function complete(hash: string) {
      const record = client.records.get(hash)!;
      await fs.writeFile(record.files[0]!.path, bytes);
      Object.assign(record.snapshot, { state: "seeding", complete: true, bytesDone: bytes.length });
      // Both children are ready together after a lost first reply.
      const release = f.repo.bookReleases.byInfoHash(hash)!;
      const child = f.repo.listReleaseDownloadJobs(release.id)[0]!;
      const id = f.repo.getJobExecution(child.id)!.run_id;
      for (let step = 0; step < 2; step++) {
        const claim = f.repo.operations.claim("download", { id, concurrency: 1, leaseMs: 30_000 });
        await machineHandlers(context()).download(claim!);
      }
      expect(f.repo.bookReleases.byInfoHash(hash)?.status).toBe("imported");
    }
    await complete(first!);
    f.reopen();
    expect(currentBookQualityBaseline(f.repo, f.book.id, "ebook")).toBeNull();
    const asset = f.repo.assets.listAssetsByBook(f.book.id)[0]!;
    const key = bookUpgradeKey(asset.manifestation_id!);
    expect(f.repo.getJsonState(key)).toMatchObject({ status: "staged", parts: 2, baseline: null, preflight: null });
    if (!firstLost) {
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
      expect(await tick()).toBe(true);
    }
    expect(f.repo.getJobStatus(parent)).toBe("succeeded");
    expect(f.repo.bookReleases.byInfoHash(second!)?.status).toBe("snatched");
    expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
    const incumbent = scenario === "manual" ? f.manifestation() : null;
    if (incumbent) await f.add(incumbent.id, "application/pdf");
    if (scenario === "truncated") await fs.truncate(f.repo.assets.getAssetFiles(asset.id)[0]!.path, 10);
    await complete(second!);
    const edition = f.repo.assets.getManifestation(asset.manifestation_id!)!;
    expect(f.repo.assets.listAssetsByManifestation(edition.id).map(asset => asset.sequence_in_manifestation)).toEqual([0, 1]);
    expect(Boolean(f.repo.assets.getManifestationWithContainers(edition.id))).toBe(scenario !== "truncated");
    const promoted = scenario === "complete" || exhausted || firstLost;
    expect(f.repo.getJsonState(key)).toMatchObject({ status: promoted ? "active" : "retained", assessment: null });
    expect(edition.preferred_score).toBe(scenario === "truncated" ? PENDING_EDITION_SCORE : incumbent ? -1 : 0);
    expect(currentBookQualityBaseline(f.repo, f.book.id, "ebook")?.id).toBe(promoted ? edition.id : incumbent?.id);
    expect(review.calls).toHaveLength(4);
    expect(f.repo.listJobsByType("download")).toHaveLength(2);
    expect(submissions).toEqual([first, second]);
    expect(client.adds).toEqual([first, second]);
    expect(search).toHaveBeenCalledTimes(1);
  } finally { offline.mockRestore(); search.mockRestore(); await f.close(); }
});

test.each(["same", "reversed", "changed", "changed-later", "lost-add", "absent-add", "different-offer",
  "live sibling", "recovery first", "old partial selection", "repeated identical selection", "missing producer",
  "failed transfer sibling", "withdrawn transfer sibling", "reranked survivor stalls", "reranked siblings stall",
  "inherited child blocked second add", "inherited child explicit retry", "retryable inherited child during pending second add",
  "migration during pending second add",
  "migration during pending second add with queued successor"])(
  "returning demand after the last live part was withdrawn: %s", async scenario => {
  const f = await fixture("ebook", true);
  const search = spyOn(service, "runSearchBatch");
  const upstream = spyOn(globalThis, "fetch");
  try {
    convertApplication(f.db);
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
    const legacySuccessor = scenario === "migration during pending second add with queued successor";
    const migrate = legacySuccessor || scenario === "migration during pending second add";
    const explicitRetry = scenario === "inherited child explicit retry";
    const retryableChild = scenario === "retryable inherited child during pending second add";
    const interruptedReturn = migrate || explicitRetry || retryableChild || scenario === "inherited child blocked second add";
    const reranked = interruptedReturn || scenario === "reranked survivor stalls" || scenario === "reranked siblings stall";
    upstream.mockImplementation((async input => {
      const descriptor = descriptors.get(String(input));
      if (!descriptor) throw new Error("Unexpected fetch");
      return new Response(descriptor);
    }) as typeof fetch);
    search.mockResolvedValue({ results: reranked ? [...offers, offer("former")] : offers, failures: [] });
    const reviewer = (parts = [0, 1]) => model([{ primaryQuery: "A complete book Author", alternateQuery: null },
      { selections: reranked ? [{ parts }, { parts: [2] }] : [{ parts }], confidence: 1, reason: "Both volumes" },
      { selectedIndices: [0], confidence: 1, reason: "One volume" }]);
    let review = reviewer();
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"),
      interruptedReturn ? "transmission:" + randomUUID() : undefined);
    const context = () => ({ repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider,
      bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
    async function request() {
      f.repo.catalog.recordRequest(f.book.id, reader.id);
      const parent = service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"]);
      expect(await operationDispatcher(context())()).toBe(true);
      expect(f.repo.getJobStatus(parent)).toBe("succeeded");
    }
    const hashes = offers.map(offer => offer.infoHash);
    const [first, second] = scenario === "changed-later" ? [...hashes].reverse() : hashes;
    const download = (hash: string) => f.repo.listReleaseDownloadJobs(f.repo.bookReleases.byInfoHash(hash)!.id)[0]!;
    async function turn(hash: string) {
      const id = f.repo.getJobExecution(download(hash).id)!.run_id;
      const claim = f.repo.operations.claim("download", { id, concurrency: 1, leaseMs: 30_000 });
      await machineHandlers(context()).download(claim!);
    }
    async function complete(hash: string, subscribed = false) {
      const record = client.records.get(hash)!;
      await fs.writeFile(record.files[0]!.path, bytes);
      Object.assign(record.snapshot, { state: "seeding", complete: true, bytesDone: bytes.length });
      if (subscribed) f.repo.operations.signalTransfers("torrent:" + hash);
      else await turn(hash);
      await turn(hash);
      expect(download(hash).status).toBe("succeeded");
    }
    const live = scenario === "live sibling" || scenario === "recovery first" || reranked;
    const lost = scenario === "lost-add" || scenario === "different-offer" || scenario === "old partial selection" || live;
    const interrupted = lost || scenario === "absent-add";
    if (interrupted) {
      if (lost) client.beforeAdd = hash => { if (hash === second) client.failAddReplyOnce = true; };
      else client.rejectedHashes.add(second!);
      await expect(request()).rejects.toThrow(lost ? "Lost add acknowledgment" : "Fixture torrent engine unavailable");
      client.beforeAdd = undefined;
      client.rejectedHashes.clear();
    } else await request();
    if (scenario === "failed transfer sibling" || scenario === "withdrawn transfer sibling") {
      const failed = scenario === "failed transfer sibling";
      const writers = hashes.map(hash => download(hash).id);
      const operation = (hash: string) => f.repo.operations.get(f.repo.getJobExecution(download(hash).id)!.run_id)!;
      await turn(first!);
      await turn(first!);
      expect(operation(first!)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
      await turn(second!);
      if (failed) {
        // Exhaust the worker, not the release: the registered transfer still belongs to this slot.
        f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [download(second!).id]);
        client.failResumeOnce = true;
        await expect(turn(second!)).rejects.toThrow("Lost resume acknowledgment");
        expect(operation(second!)).toMatchObject({ stage: "observe-transfer", status: "failed" });
        expect(f.repo.reservationWanted(download(second!).id, "ebook:" + f.book.id)).toBe(true);
      } else {
        await turn(second!);
        expect(operation(second!)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
      }
      expect(f.repo.catalog.withdrawRequest(f.book.id, reader.id)).toBe(true);
      if (!failed) {
        f.repo.operations.signalTransfers("torrent:" + second);
        await turn(second!);
        expect(download(second!).status).toBe("cancelled");
      }
      f.reopen();
      const group = f.repo.bookChoice(download(first!))!;
      expect(group.slots.map(slot => slot.writer)).toEqual(writers);
      expect(download(first!).status).toBe("queued");
      const next = f.repo.identity.upsertUser({ provider: "local", providerUserId: "next", username: "next" });
      f.repo.catalog.recordRequest(f.book.id, next.id);
      const joined = service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"]);
      expect({
        searches: f.repo.listJobsByType("acquire").length,
        writers: writers.map(id => f.repo.getJobStatus(id)),
      }).toEqual({ searches: 1, writers: ["queued", "queued"] });
      expect(writers).toContain(joined);

      review = model(hashes.map(() => ({ selectedIndices: [0], confidence: 1, reason: "One volume" })));
      for (const hash of hashes) {
        await complete(hash, operation(hash).stage === "observe-transfer");
        if (hash === first) expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      }
      const published = f.repo.assets.editions(f.book.id).ebook;
      expect(group.version).toBe("book:" + published?.manifestation.id);
      expect(published?.containers.map(asset => asset.id))
        .toEqual(writers.map(id => f.repo.assets.findAssetByImportKey("import:" + id)!.id));
      expect(f.repo.bookReservations(f.book.id, ["ebook"])).toEqual([]);
      expect(f.repo.listJobsByType("download")).toHaveLength(2);
      expect(client.adds).toEqual(hashes);
      expect(search).toHaveBeenCalledTimes(1);
      return;
    }
    if (scenario === "repeated identical selection") {
      async function renew() {
        f.reopen();
        review = reviewer();
        f.repo.catalog.recordRequest(f.book.id, reader.id);
        service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"]);
        // Restoring the cancelled writers directly and selecting the pair
        // again are both valid. Neither may split the two imports.
        if (f.repo.listJobsByType("acquire").some(job => job.status === "queued"))
          expect(await operationDispatcher(context())()).toBe(true);
      }
      expect(f.repo.catalog.withdrawRequest(f.book.id, reader.id)).toBe(true);
      for (const hash of hashes) {
        await turn(hash);
        expect(download(hash).status).toBe("cancelled");
      }
      await renew();
      await complete(first!);
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      expect(f.repo.catalog.withdrawRequest(f.book.id, reader.id)).toBe(true);
      await turn(second!);
      expect(download(second!).status).toBe("cancelled");

      await renew();
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      await complete(second!);
      const published = f.repo.assets.editions(f.book.id).ebook;
      expect(published?.containers.map(asset => asset.sequence_in_manifestation)).toEqual([0, 1]);
      expect(published?.containers.map(asset => asset.source_release_id))
        .toEqual(hashes.map(hash => f.repo.bookReleases.byInfoHash(hash)!.id));
      expect(f.repo.bookReservations(f.book.id, ["ebook"])).toEqual([]);
      expect(client.adds).toEqual(hashes);
      return;
    }
    if (live) {
      async function acquireTurn(jobId: number) {
        const id = f.repo.getJobExecution(jobId)!.run_id;
        const claim = f.repo.operations.claim("acquire", { id, concurrency: 1, leaseMs: 30_000 });
        await machineHandlers(context()).acquire(claim!);
      }
      async function stall(hash: string) {
        await turn(hash);
        await turn(hash);
        const { snapshot } = client.records.get(hash)!;
        snapshot.observedAt = new Date(Date.parse(snapshot.observedAt) + 11 * 60_000).toISOString();
        expect(f.repo.operations.signalTransfers("torrent:" + hash)).toBe(1);
        await turn(hash);
        expect(f.repo.bookReleases.byInfoHash(hash)?.status).toBe("failed");
      }
      // Settle the parent's lost B reply before A gets a turn to see the withdrawal.
      const survivor = download(first!);
      const parent = f.repo.listJobsByType("acquire")[0]!;
      expect(f.repo.catalog.withdrawRequest(f.book.id, reader.id)).toBe(true);
      const id = f.repo.getJobExecution(parent.id)!.run_id;
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
      await acquireTurn(parent.id);
      expect(f.repo.getJobStatus(parent.id)).toBe("cancelled");
      expect(f.repo.getJobStatus(survivor.id)).toBe("queued");
      const retained = f.repo.bookReleases.byInfoHash(second!)!;
      expect(retained.status).toBe("failed");
      expect(f.repo.listReleaseDownloadJobs(retained.id)).toHaveLength(0);

      f.reopen();
      f.repo.catalog.recordRequest(f.book.id, reader.id);
      const recovery = service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"]);
      expect(service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"])).toBe(recovery);
      if (scenario === "recovery first" || reranked) {
        // The same ordered edition wins again, but its only fallback has changed.
        const replacement = reranked ? offer("current") : null;
        if (replacement) search.mockResolvedValue({ results: [...offers, replacement], failures: [] });
        review = reviewer();
        if (interruptedReturn && replacement) {
          // A is inherited. B is already at the client, but the returning
          // parent has not committed B's new writer when inspection fails.
          if (explicitRetry) f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [recovery]);
          const inspect = client.inspect.bind(client);
          client.inspect = async ref => {
            if (ref.nativeId === second) throw new Error("Interrupted returning registration");
            return inspect(ref);
          };
          await expect(acquireTurn(recovery)).rejects.toThrow("Interrupted returning registration");
          client.inspect = inspect;
          const run = f.repo.getJobExecution(recovery)!.run_id;
          const pending = JSON.parse(f.repo.operations.get(run)!.state_json!).ebook;
          expect(pending.adding).toMatchObject({ part: 1, cache: { infoHash: second } });
          const originalRanking = JSON.parse(survivor.payload_json!).remainingChoices;
          expect(pending.approved.remainingChoices).not.toBe(originalRanking);
          expect(f.repo.listReleaseDownloadJobs(retained.id)).toHaveLength(0);
          if (retryableChild) {
            // A still owns its slot, but exhausts its worker retries while B is pinned.
            const submissions: string[] = [];
            client.beforeAdd = hash => { submissions.push(hash); };
            await turn(first!);
            f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [survivor.id]);
            client.failResumeOnce = true;
            await expect(turn(first!)).rejects.toThrow("Lost resume acknowledgment");
            f.reopen();
            expect(f.repo.getJobStatus(survivor.id)).toBe("failed");
            expect(f.repo.reservationWanted(survivor.id, "ebook:" + f.book.id)).toBe(true);
            f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
            expect(await operationDispatcher(context())()).toBe(true);
            expect(f.repo.getJobStatus(recovery)).toBe("succeeded");
            f.reopen();
            const sibling = download(second!);
            const group = f.repo.bookChoice(sibling)!;
            expect(group.slots.map(slot => slot.writer)).toEqual([survivor.id, sibling.id]);
            if (f.repo.getJobStatus(survivor.id) === "failed")
              expect(f.repo.retryJob(survivor.id).status).toBe("queued");
            review = model(hashes.map(() => ({ selectedIndices: [0], confidence: 1, reason: "One volume" })));
            await complete(first!, true);
            await complete(second!);
            expect(group.version).toBe("book:" + f.repo.assets.editions(f.book.id).ebook?.manifestation.id);
            expect(f.repo.listJobsByType("download")).toHaveLength(2);
            expect(f.repo.listJobsByType("acquire")).toHaveLength(2);
            expect(f.repo.bookReservations(f.book.id, ["ebook"])).toEqual([]);
            expect(submissions).toEqual([]);
            expect(client.adds).toEqual(hashes);
            expect(search).toHaveBeenCalledTimes(2);
            return;
          }
          const successors = () => f.repo.listJobsByType("acquire").filter(job => job.id !== parent.id && job.id !== recovery);
          let legacyJob: number | undefined;
          if (legacySuccessor) {
            await stall(first!);
            expect(successors()).toHaveLength(1);
            legacyJob = successors()[0]!.id;
            const execution = f.repo.getJobExecution(legacyJob)!;
            expect(f.repo.operations.get(execution.run_id)).toMatchObject({ status: "ready", state_json: null });
            // Keep the real stall, cancellation and handoff. Before shared recovery,
            // A reserved its own ranking and passed that same key to its successor.
            const key = "recover:choices:" + originalRanking;
            f.repo.setJsonState(key, "child");
            expect(f.db.run(`UPDATE jobs SET dedupe_key=?, payload_json=json_set(payload_json, '$.remainingChoices', ?)
              WHERE id=?`, [key, originalRanking, legacyJob]).changes).toBe(1);
          }
          if (migrate) f.db.exec("DROP TABLE lifecycle_choice_recovery");
          f.reopen();
          let successorRun: string | undefined;
          if (migrate) {
            // The only delegated job still carries the cancelled parent's ranking.
            if (!legacySuccessor) await stall(first!);
            expect(successors()).toHaveLength(1);
            const successor = successors()[0]!;
            if (legacySuccessor) expect(successor.id).toBe(legacyJob!);
            expect(f.repo.recoveries.successor(successor.id)).toEqual({
              coordinator: recovery, ranking: pending.approved.remainingChoices,
            });
            await acquireTurn(successor.id);
            successorRun = f.repo.getJobExecution(successor.id)!.run_id;
            expect(f.repo.operations.get(successorRun)?.status).toBe("waiting");
            expect(client.adds).toEqual(hashes);
          } else {
            const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
            const torrent = new TorrentRecordsRepo(f.db).get(client.id, second!)!;
            f.repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Bad volume" }, admin.id);
          }
          if (explicitRetry) {
            expect(f.repo.getJobStatus(recovery)).toBe("failed");
            expect(f.repo.getJobStatus(survivor.id)).toBe("queued");
            expect(f.repo.retryJob(recovery).status).toBe("queued");
            expect(f.repo.getJobExecution(recovery)!.run_id).toBe(run);
          } else f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
          await acquireTurn(recovery);
          expect(f.repo.getJobStatus(recovery)).toBe("succeeded");
          expect(f.repo.listReleaseDownloadJobs(retained.id)).toHaveLength(0);
          f.reopen();
          if (successorRun) {
            f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [successorRun]);
            expect(await operationDispatcher(context())()).toBe(true);
            expect(f.repo.operations.get(successorRun)?.status).toBe("done");
          } else {
            expect(download(replacement.infoHash).status).toBe("queued");
            await stall(first!);
          }
          expect(f.repo.listJobsByType("acquire")).toHaveLength(migrate ? 3 : 2);
          expect(download(replacement.infoHash).status).toBe("queued");
          expect(client.adds).toEqual([...hashes, replacement.infoHash]);
          expect(client.resumes).toEqual([first!]);
          expect(search).toHaveBeenCalledTimes(2);
          return;
        }
        await acquireTurn(recovery);
        expect(f.repo.listReleaseDownloadJobs(retained.id)).toHaveLength(1);
        if (replacement) {
          expect(f.repo.getJobStatus(recovery)).toBe("succeeded");
          f.reopen();
          const sibling = download(second!);
          const group = f.repo.bookChoice(sibling)!;
          expect(group.slots.map(slot => slot.writer)).toEqual([survivor.id, sibling.id]);
          expect(f.repo.bookChoice(download(first!))?.id).toBe(group.id);
          if (scenario === "reranked siblings stall") {
            await stall(second!);
            f.reopen();
          }
          await stall(first!);
          f.reopen();
          const replacements = f.repo.listJobsByType("acquire").filter(job => job.status === "queued");
          for (const job of replacements) await acquireTurn(job.id);
          expect({
            recoveries: replacements.length,
            registered: client.adds.map(hash => f.repo.bookReleases.byInfoHash(hash)?.provider_guid),
          }).toEqual({ recoveries: 1, registered: ["first", "second", "current"] });
          expect(download(replacement.infoHash).status).toBe("queued");
          expect(search).toHaveBeenCalledTimes(2);
          return;
        }
      }
      await complete(first!);
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      // Joining A alone cannot fill B's unowned slot. Allow discovery or direct recovery.
      if (!f.repo.listReleaseDownloadJobs(retained.id).length) {
        review = reviewer();
        expect(await operationDispatcher(context())()).toBe(true);
      }
      expect(f.repo.listReleaseDownloadJobs(retained.id)).toHaveLength(1);
      review = model([{ selectedIndices: [0], confidence: 1, reason: "Second volume" }]);
      await complete(second!);
      const published = f.repo.assets.editions(f.book.id).ebook;
      expect(published?.containers.map(asset => asset.sequence_in_manifestation)).toEqual([0, 1]);
      expect(published?.containers[0]?.id).toBe(f.repo.assets.findAssetByImportKey("import:" + survivor.id)!.id);
      expect(f.repo.listJobsByType("download")).toHaveLength(2);
      expect(client.adds).toEqual(hashes);
      return;
    }
    await complete(first!);
    const original = f.repo.assets.listAssetsByBook(f.book.id)[0]!;
    if (scenario === "missing producer") {
      expect(f.db.run("DELETE FROM book_import_outputs WHERE asset_id=?", [original.id]).changes).toBe(1);
      f.reopen();
      expect(download(first!).status).toBe("succeeded");
      expect(() => service.triggerAutoAcquire(f.repo, f.book.id, ["ebook"])).toThrow("Missing committed part");
      expect(f.repo.listJobsByType("acquire")).toHaveLength(1);
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      expect(client.adds).toEqual(hashes);
      return;
    }
    if (!interrupted) {
      await turn(second!);
      await turn(second!);
    }
    expect(f.repo.catalog.withdrawRequest(f.book.id, reader.id)).toBe(true);
    expect(f.repo.catalog.claims(f.repo.catalog.getBook(f.book.id)!)).toEqual([]);
    if (interrupted) {
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      expect(await operationDispatcher(context())()).toBe(true);
      expect(f.repo.listJobsByType("acquire")[0]!.status).toBe("cancelled");
      expect(f.repo.listJobsByType("download")).toHaveLength(1);
      const retained = f.repo.bookReleases.byInfoHash(second!);
      if (lost) expect(retained?.status).toBe("failed");
      else expect(retained).toBeNull();
    } else {
      await turn(second!);
      expect(download(second!).status).toBe("cancelled");
      expect(client.controls).toEqual(["quiesce"]);
    }
    if (scenario === "old partial selection") {
      const key = bookUpgradeKey(original.manifestation_id!);
      const saved = f.repo.acquisitionParts!.get("book:"+original.manifestation_id)!;
      f.repo.setJsonState(key, { ...f.repo.getJsonState<object>(key),
        selection:{jobId:saved.owner,offers:saved.slots.map(slot => slot.offer)} });
      legacyWriterCommands(f.db);
      f.db.exec("DROP TABLE lifecycle_choice_parts; DROP TABLE lifecycle_choices");
    }
    f.reopen();
    review = reviewer(scenario === "reversed" ? [1, 0] : [0, 1]);
    expect(f.repo.bookReservations(f.book.id, ["ebook"])).toEqual([]);
    if (interrupted) {
      // The edition owns the ordered selection, not the search worker's private ranking.
      expect(f.repo.acquisitionParts!.get("book:"+original.manifestation_id)).toMatchObject({
        owner:expect.any(Number),slots:[{offer:expect.any(String),writer:expect.any(Number)},
          {offer:expect.any(String),writer:null}],
      });
      expect(f.db.run("DELETE FROM app_state WHERE key GLOB 'acquisition:ranking:*'").changes).toBeGreaterThan(0);
    }
    if (scenario === "different-offer") {
      const other = bencode.encode({ info: { name: "other.pdf", length: bytes.length,
        "piece length": 16384, pieces: Buffer.alloc(20) } });
      const replacement = { ...offers[1]!, guid: "other", url: "https://fixture.invalid/other", infoHash: inspectMetainfo(other).infoHash };
      descriptors.set(replacement.url, other);
      search.mockResolvedValue({ results: [offers[0]!, replacement], failures: [] });
      await request();
      // Part one is owned by the original edition. A different second
      // volume alone could never publish, so don't register it.
      expect(f.repo.bookReleases.byInfoHash(replacement.infoHash)).toBeNull();
      expect(client.adds).toEqual([first,second]);
      expect(f.repo.assets.listAssetsByManifestation(original.manifestation_id!).map(asset => asset.id)).toEqual([original.id]);
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      expect(f.repo.bookReleases.byInfoHash(second!)?.status).toBe("failed");
      return;
    }
    if (scenario.startsWith("changed")) {
      descriptors.set(offers[1]!.url, bencode.encode({ info: { name: "different.pdf", length: bytes.length,
        "piece length": 16384, pieces: Buffer.alloc(20) } }));
      await expect(request()).rejects.toThrow("Returning book part changed identity");
      expect(download(second!).status).toBe("cancelled");
      expect(client.adds).toEqual(hashes);
      return;
    }
    await request();
    await complete(second!);
    const published = f.repo.assets.editions(f.book.id).ebook;
    if (scenario === "reversed") {
      expect(f.repo.assets.listAssetsByManifestation(original.manifestation_id!)).toHaveLength(1);
      expect(published).toBeNull();
      return;
    }
    expect(published?.manifestation.id).toBe(original.manifestation_id!);
    if (scenario === "same") {
      const approved = f.repo.acquisitionParts!.get("book:"+original.manifestation_id)!.owner;
      expect(f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE status='active'").values())
        .toEqual([["discovery:"+approved]]);
    }
    expect(published?.containers.map(asset => asset.sequence_in_manifestation)).toEqual([0, 1]);
    expect(published?.containers[0]?.id).toBe(original.id);
    expect(client.adds).toEqual([first, second]);
    expect(search).toHaveBeenCalledTimes(2);
  } finally { upstream.mockRestore(); search.mockRestore(); await f.close(); }
});

test("a finishing multipart sibling cannot publish the incomplete upgrade or displace its recovery on restart", async () => {
  const f = await fixture("ebook", true);
  const search = spyOn(service, "runSearchBatch");
  try {
    const old = f.manifestation();
    await f.add(old.id, "application/epub+zip");
    convertApplication(f.db);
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
      { selectedIndices: [0], confidence: 1, reason: "Second volume" }, good]);
    const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"));
    const context = () => ({ repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider,
      bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
    f.repo.createJob({ type: "acquire", bookId: f.book.id, payload: { bookId: f.book.id, media: ["ebook"], considerUpgrade: true } });
    expect(await operationDispatcher(context())()).toBe(true);
    const [first, second] = offers.map(offer => offer.infoHash);
    expect(client.adds).toEqual([first, second]);
    async function turn(hash: string) {
      const release = f.repo.bookReleases.byInfoHash(hash)!;
      const job = f.repo.listReleaseDownloadJobs(release.id)[0]!;
      const id = f.repo.getJobExecution(job.id)!.run_id;
      const claim = f.repo.operations.claim("download", { id, concurrency: 1, leaseMs: 30_000 });
      await machineHandlers(context()).download(claim!);
    }
    await turn(first!);
    await turn(first!);
    await turn(second!);
    const stalled = client.records.get(first!)!.snapshot;
    stalled.observedAt = new Date(Date.parse(stalled.observedAt) + 11 * 60_000).toISOString();
    expect(f.repo.operations.signalTransfers("torrent:" + first)).toBe(1);
    await turn(first!);
    const recovery = f.repo.listJobsByType("acquire")[0]!;
    expect(f.repo.bookReleases.byInfoHash(first!)?.status).toBe("failed");
    f.reopen();
    const finished = client.records.get(second!)!;
    await fs.writeFile(finished.files[0]!.path, bytes);
    Object.assign(finished.snapshot, { state: "seeding", complete: true, bytesDone: bytes.length });
    await turn(second!);
    expect(f.repo.bookReleases.byInfoHash(second!)?.status).toBe("imported");
    expect(f.chosen()).toBe(old.id);
    expect(await operationDispatcher(context())()).toBe(true);
    expect(f.repo.getJobStatus(recovery.id)).toBe("succeeded");
    expect(f.repo.listJobsByType("acquire")).toHaveLength(2);
    expect(client.adds).toEqual(offers.map(offer => offer.infoHash));
    expect(f.chosen()).toBe(old.id);
    expect(search).toHaveBeenCalledTimes(1);
  } finally { search.mockRestore(); await f.close(); }
});

for (const outcome of ["parent-first", "child-first", "withdrawn", "withdrawn-during-inspection", "renewed", "explicit"] as const) {
  test(`multipart book recovery has one owner after a lost add reply: ${outcome}`, async () => {
    const explicit = outcome === "explicit";
    const renewed = outcome === "renewed";
    const withdrawDuringInspection = renewed || outcome === "withdrawn-during-inspection";
    const media: MediaType = explicit ? "audio" : "ebook";
    const f = await fixture(media, true);
    const search = spyOn(service, "runSearchBatch");
    const offline = spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected external fetch"));
    try {
      convertApplication(f.db);
      const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
      f.repo.catalog.recordRequest(f.book.id, reader.id);
      const offers = ["first", "second", "third", "backup"].map((guid, index) => {
        const name = guid + (explicit ? ".m4b" : ".pdf");
        const file = withdrawDuringInspection && index === 0 ? "readme.txt" : name;
        const torrentBytes = bencode.encode({info:{name:file,length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
        const infoHash = inspectMetainfo(torrentBytes).infoHash;
        const source = { provider: "Fixture", providerGuid: guid, url: "https://fixture.invalid/" + guid, infoHash };
        f.repo.registrationCache.put({ ...source, key: torrentCacheKeyFor(source), torrentBytes });
        return { ...source, guid, title: "A complete book Author English " + name, mediaType: media,
          sizeBytes: 100, seeders: 10 - index, leechers: 0, raw: {} };
      });
      const [first, second, , backup] = offers;
      const parentFirst = outcome === "parent-first";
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
      const client = new MockBookTorrentClient(path.join(f.root, ".podible", "downloads"));
      const tick = () => operationDispatcher({ repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider,
        bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} })();
      const parent = explicit ? queueAudioEditionRequest(f.repo, f.book.id, "narrated").jobId! :
        service.triggerAutoAcquire(f.repo, f.book.id, [media]);
      const lost = parentFirst ? backup! : second!;
      client.beforeAdd = hash => { if (hash === lost.infoHash) client.failAddReplyOnce = true; };
      await expect(tick()).rejects.toThrow("Lost add acknowledgment");
      expect(client.adds).toEqual([first!.infoHash, lost.infoHash]);
      expect(f.repo.bookTorrents.get(lost.infoHash)?.releaseIds).toEqual([]);
      f.reopen();
      // The first part fails while the parent still owns an uncertain add.
      expect(await tick()).toBe(true);
      expect(await tick()).toBe(true);
      const { snapshot, files } = client.records.get(first!.infoHash)!;
      if (withdrawDuringInspection) {
        await fs.writeFile(files[0]!.path, Buffer.alloc(100));
        Object.assign(snapshot, { complete: true, state: "seeding", bytesDone: 100 });
        const list = client.files.bind(client);
        client.files = async ref => {
          if (ref.nativeId === first!.infoHash) {
            expect(f.repo.bookReleases.byInfoHash(ref.nativeId)?.status).toBe("downloaded");
            expect(f.repo.catalog.withdrawRequest(f.book.id, reader.id)).toBe(true);
            client.files = list;
          }
          return list(ref);
        };
      } else snapshot.observedAt = new Date(Date.parse(snapshot.observedAt) + 11 * 60_000).toISOString();
      expect(f.repo.operations.signalTransfers("torrent:" + first!.infoHash)).toBe(1);
      expect(await tick()).toBe(true);
      expect(f.repo.bookReleases.byInfoHash(first!.infoHash)?.status).toBe("failed");
      expect(f.repo.listJobsByType("acquire")).toHaveLength(parentFirst || explicit || withdrawDuringInspection ? 1 : 2);
      if (withdrawDuringInspection) {
        const child = f.repo.listJobsByType("download")[0]!;
        expect(f.repo.activityReads.decisions([child.id]).get(child.id)?.[0]).toMatchObject({ outcome: "stop", reason: "invalid-files" });
      }
      if (renewed) {
        f.repo.catalog.recordRequest(f.book.id, reader.id);
        expect(service.triggerAutoAcquire(f.repo, f.book.id, [media])).toBe(parent);
      }
      const recovery = f.repo.listJobsByType("acquire").find(job => job.id !== parent);
      if (recovery) {
        // Even if the replacement runs first, it cannot submit until the
        // parent settles the ambiguous response for the second download.
        f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now()+60_000,f.repo.getJobExecution(parent)!.run_id]);
        expect(await tick()).toBe(true);
        expect(f.repo.operations.get(f.repo.getJobExecution(recovery.id)!.run_id)?.status).toBe("waiting");
        expect(client.adds).toEqual([first!.infoHash,lost.infoHash]);
      }
      if (outcome === "withdrawn") expect(f.repo.catalog.withdrawRequest(f.book.id, reader.id)).toBe(true);
      f.reopen();
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [f.repo.getJobExecution(parent)!.run_id]);
      client.beforeAdd = hash => { expect(hash).toBe(backup!.infoHash); };
      expect(await tick()).toBe(true);
      const reconciled = f.repo.bookReleases.byInfoHash(lost.infoHash)!;
      expect(f.repo.bookTorrents.get(lost.infoHash)?.releaseIds).toEqual([reconciled.id]);
      expect(reconciled.status).toBe(parentFirst ? "snatched" : "failed");
      if (recovery) {
        f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [f.repo.getJobExecution(recovery.id)!.run_id]);
        expect(await tick()).toBe(true);
      }
      const replaced = parentFirst || outcome === "child-first" || renewed;
      expect(client.adds).toEqual([first!.infoHash, lost.infoHash, ...(replaced && !parentFirst ? [backup!.infoHash] : [])]);
      expect(f.repo.listJobsByType("download")).toHaveLength(replaced ? 2 : 1);
      if (withdrawDuringInspection) expect(f.repo.getJobStatus(parent)).toBe(renewed ? "succeeded" : "cancelled");
      if (renewed) {
        const replacement = f.repo.bookReleases.byInfoHash(backup!.infoHash)!;
        expect(f.repo.listReleaseDownloadJobs(replacement.id)).toMatchObject([{ status: "queued" }]);
        expect(f.repo.listJobsByType("acquire")).toHaveLength(1);
      }
      expect(client.resumes).toEqual([first!.infoHash]);
      if (explicit) expect(readAudioEditionStatus(f.repo, f.book.id, "narrated").status).toBe("failed");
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
    convertApplication(f.db);
    const torrentBytes = bencode.encode({info:{name:"reading.m4b",length:100,"piece length":16384,pieces:Buffer.alloc(20)}});
    const infoHash = inspectMetainfo(torrentBytes).infoHash;
    const source = {provider:"Fixture",providerGuid:"reading",url:"https://fixture.invalid/reading",infoHash};
    f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
    search.mockResolvedValue({results:[{...source,title:"A complete book Author English Unabridged M4B",
      guid:"reading",mediaType:"audio",sizeBytes:100,seeders:5,leechers:0,raw:{}}],failures:[]});
    const review = model([{primaryQuery:"A complete book Author",alternateQuery:null},
      {selections:[{parts:[0],audioEdition:"narrated"}],confidence:1,reason:"Unabridged reading"}]);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const resume = () => operationDispatcher({repo:new BooksRepo(f.db),getSettings:()=>f.settings,
      modelProvider:review.provider,bookTorrentClient:client,onLog() {}})();
    queueAudioEditionRequest(f.repo,f.book.id,"narrated");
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
    expect(readAudioEditionStatus(f.repo,f.book.id,"narrated").status).toBe("no_match");
  } finally { search.mockRestore(); await f.close(); }
});

for (const scenario of [null, 0, 1, "multipart","multipart-only","imported-part","child-first","legacy-part","stalled","tampered","failed","exhausted","changed","blocked-backup"] as const) test(`book discovery queues one complete edition at a time (interrupt: ${scenario})`, async () => {
  const multipart = scenario === "multipart" || scenario === "multipart-only" || scenario === "child-first" || scenario === "legacy-part" || scenario === "imported-part";
  const interrupt = multipart && scenario !== "imported-part" ? 1 : scenario === "tampered" ? 0 : typeof scenario === "number" ? scenario : null;
  const firstRejected = scenario === 1 || scenario === "failed";
  const f = await fixture("ebook", scenario === "exhausted" || scenario === "blocked-backup");
  try {
    const old = f.manifestation();
    await f.add(old.id,"application/epub+zip");
    convertApplication(f.db);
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
      await f.add(other.id,"application/pdf",0,false,offers[0]!.infoHash);
    }
    const ids = f.repo.releaseInbox.ingest(feed,offers.slice(0,multipart ? 3 : 2).map((offer,i) =>
      (scenario === "failed" || scenario === "imported-part") && i === 0 ? {...offer, infoHash:null} : offer),new Date().toISOString());
    const job = f.repo.createJob({type:"acquire",bookId:f.book.id,payload:{
      bookId:f.book.id,media:["ebook"],feedCandidateIds:ids,considerUpgrade:true,
    }});
    const selections = scenario === "multipart-only" ? [{parts:[0,1]}] :
      multipart ? [{parts:[0,1]},{parts:[2]}] : [{parts:[0]},{parts:[1]}];
    const review = model([{selections,confidence:1,reason:"Complete editions"},
      scenario === 1 ? {...good,improvement:"equal"} : good,scenario === "exhausted" ? {...good,improvement:"equal"} : good,
      {primaryQuery:"A complete book Author",alternateQuery:null},
      {selections:[{parts:[0]}],confidence:1,reason:"New edition"},good]);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const ctx = {repo:f.repo,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
    if (interrupt !== null) {
      client.beforeAdd = hash => {
        if (hash === offers[interrupt]!.infoHash) throw new Error("Interrupted after approval");
      };
      await expect(operationDispatcher(ctx)()).rejects.toThrow("Interrupted after approval");
      expect(review.calls).toHaveLength(multipart ? 2 : 2 + interrupt);
      client.beforeAdd = hash => { expect(hash).toBe(offers[interrupt]!.infoHash); };
      ctx.repo = new BooksRepo(f.db);
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquire'");
      if (multipart) f.db.run("UPDATE books SET author='Corrected author' WHERE id=?", [f.book.id]);
      if (scenario === "child-first") {
        const child = f.repo.listJobsByType("download")[0]!;
        const release = f.repo.bookReleases.get(child.release_id!)!;
        const policy = bookRecovery(ctx,child,release,{});
        await recover({items:["ebook:"+f.book.id],assertActive() {},recovery:policy},
          new RejectedRelease("stalled",String(release.id)));
        await operationDispatcher(ctx)();
        expect(f.repo.getJobStatus(job.id)).toBe("succeeded");
        expect(client.adds).toEqual([offers[0]!.infoHash]);
        expect(f.repo.listJobsByType("acquire")).toHaveLength(2);
        expect(f.repo.listJobsByType("download")).toHaveLength(1);
        return;
      }
      if (scenario === "legacy-part") {
        // Part one predates private rankings. Its recovery key was the digest
        // of the unused tail, not of the entire ranking.
        const op = f.repo.operations.get(f.repo.getJobExecution(job.id)!.run_id)!;
        const state = JSON.parse(op.state_json!);
        const {rankingId,...receipt} = state.ebook;
        const plan = restoreBookRanking(f.repo,job.id,rankingId,0);
        const tail = {v:1,sourceJob:job.id,position:0,rules:plan.ranking.rules,partIds:plan.partIds!.slice(1),
          decision:{...plan.decision,selections:plan.decision.selections.slice(1)}};
        const id = fingerprint(tail);
        f.repo.setJsonState("release-selection:book:"+id,tail);
        receipt.approved.remainingChoices = id;
        f.db.run("UPDATE operations SET state_json=? WHERE id=?",[JSON.stringify({...state,ebook:{...receipt,...plan}}),op.id]);
        f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.remainingChoices',?) WHERE type='download'",[id]);
        f.db.exec("DROP TABLE lifecycle_choice_recovery");
        installHandoffs(f.db);
        f.settings.agents.editionPreference = "New preference";
      }
      if (scenario === "tampered") {
        expect(f.db.run(`UPDATE app_state SET value_json=json_set(value_json,
          '$.attempts[1].selection.parts[0].url','https://fixture.invalid/changed')
          WHERE key='acquisition:ranking:' || (SELECT state_json ->> '$.ebook.rankingId' FROM operations WHERE kind='acquire')`).changes).toBe(1);
        await expect(operationDispatcher(ctx)()).rejects.toThrow("Mismatched selection checkpoint");
        expect(client.adds).toHaveLength(0);
        return;
      }
    }
    const tick = operationDispatcher(ctx);
    const offline = multipart ? spyOn(globalThis, "fetch").mockRejectedValue(new Error("Indexer offline")) : undefined;
    try {
      for (let i=0; i<4 && f.repo.getJobStatus(job.id)!=="succeeded"; i++) expect(await tick()).toBe(true);
      if (offline) expect(offline).not.toHaveBeenCalled();
    } finally { offline?.mockRestore(); }
    expect(f.repo.getJobStatus(job.id)).toBe("succeeded");
    if (scenario === "imported-part") {
      const queued = f.repo.listJobsByType("download").map(child => f.repo.bookReleases.get(child.release_id!)!.info_hash);
      const fallback = offers[2]!.infoHash;
      expect({adds:client.adds,queued}).toEqual({adds:[fallback],queued:[fallback]});
      expect(f.repo.bookReleases.byInfoHash(offers[1]!.infoHash)).toBeNull();
      expect(review.calls).toHaveLength(3);
      expect(f.repo.activityReads.decisions([job.id]).get(job.id)?.map(d => d.outcome))
        .toEqual(["selected","next","selected"]);
      expect(f.chosen()).toBe(old.id);
      return;
    }
    const selected = multipart ? offers.slice(0,2) : [offers[firstRejected ? 1 : 0]!];
    expect(client.adds).toEqual(selected.map(offer => offer.infoHash));
    if (scenario !== "legacy-part") expect(review.calls).toHaveLength(firstRejected ? 3 : 2);
    expect(f.repo.listJobsByType("download")).toHaveLength(selected.length);
    if (multipart) {
      const ids = f.repo.listJobsByType("download").map(job => JSON.parse(job.payload_json!).remainingChoices);
      expect(ids[0]).toMatch(/^[a-f0-9]{64}$/);
      expect(ids[0]).toEqual(ids[1]);
      if (scenario === "legacy-part") {
        expect(f.repo.getJsonState("release-selection:book:"+ids[0])).toBeTruthy();
        return;
      }
      expect(f.db.query(`SELECT reference ->> '$.rankingId' FROM lifecycle_events WHERE
        event='candidate-selected' AND reference ->> '$.acquisitionId'=?`).values("discovery:"+job.id)).toEqual([[ids[0]]]);
      expect(f.db.query(`SELECT json_array_length(value_json,'$.attempts[0].selection.parts'),
        json_array_length(value_json,'$.attempts') FROM app_state WHERE key=?`)
        .values("acquisition:ranking:"+ids[0])).toEqual([[2,scenario === "multipart-only" ? 1 : 2]]);
      for (const child of f.repo.listJobsByType("download")) {
        const release = f.repo.bookReleases.get(child.release_id!)!;
        const policy = bookRecovery(ctx,child,release,{});
        await recover({items:["ebook:"+f.book.id],assertActive() {},recovery:policy},
          new RejectedRelease("stalled",String(release.id)));
      }
      expect(f.repo.listJobsByType("acquire").filter(j => j.id !== job.id)).toHaveLength(1);
    }
    expect(f.db.query(`SELECT item_id,reference ->> '$.position' FROM lifecycle_events
      WHERE event='candidate-selected' AND reference ->> '$.acquisitionId'=? ORDER BY sequence`).values("discovery:"+job.id))
      .toEqual((scenario === "failed" ? [0,1] : [firstRejected ? 1 : 0]).map(position => ["ebook:"+f.book.id,position]));
    expect(JSON.stringify(f.db.query("SELECT reference FROM lifecycle_events").values())).not.toContain("fixture.invalid");
    expect(f.db.query(`SELECT item_id,reference ->> '$.reason' FROM lifecycle_events
      WHERE event='candidate-rejected' AND reference ->> '$.acquisitionId'=?`).values("discovery:"+job.id))
      .toEqual(firstRejected ? [["ebook:"+f.book.id,scenario === "failed" ? "blocked" : "not-improved"]] : []);
    if (scenario === "stalled" || scenario === "exhausted" || scenario === "changed" || scenario === "blocked-backup") {
      const resume = () => operationDispatcher({...ctx,repo:new BooksRepo(f.db),downloadNetworkAvailable:async () => true})();
      expect(await resume()).toBe(true);
      expect(await resume()).toBe(true);
      const hash = offers[0]!.infoHash;
      const record = client.records.get(hash)!;
      record.snapshot.observedAt = new Date(Date.parse(record.snapshot.observedAt)+11*60_000).toISOString();
      expect(f.repo.operations.signalTransfers("torrent:"+hash)).toBe(1);
      expect(await resume()).toBe(true);
      const recovery = f.repo.listJobsByType("acquire")[0]!;
      expect(recovery.id).not.toBe(job.id);
      expect(f.repo.activityReads.decisions([recovery.id]).get(recovery.id)?.map(d => [d.outcome,d.reason]))
        .toEqual([["next","stalled"],["selected",null]]);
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
      expect(f.repo.getJobStatus(recovery.id)).toBe("succeeded");
      expect(review.calls).toHaveLength(scenario === "stalled" ? 3 : 6);
      if (scenario === "blocked-backup") {
        // Both rankings start at local index zero, but only slot one was blocked.
        expect(client.adds).toEqual(offers.map(offer => offer.infoHash));
        expect(client.resumes).not.toContain(offers[1]!.infoHash);
        expect(f.repo.bookReleases.byInfoHash(offers[1]!.infoHash)?.status).toBe("failed");
        expect(f.db.query(`SELECT reference ->> '$.position' FROM lifecycle_events
          WHERE event='candidate-selected' ORDER BY sequence`).values()).toEqual([[0],[1],[2]]);
        expect(f.chosen()).toBe(old.id);
        return;
      }
      expect(client.adds).toEqual([offers[0]!.infoHash,offers[scenario === "stalled" ? 1 : 2]!.infoHash]);
      if (scenario === "exhausted") {
        // First transfer stalled, second edition failed comparison and the
        // single fresh result took the last slot, even across a job boundary.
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
        expect(f.repo.bookReleases.byInfoHash(finalHash)?.status).toBe("failed");
        expect(f.repo.listJobsByType("acquire")).toHaveLength(2);
        const tail = f.repo.listJobsByType("download")[0]!.id;
        expect(f.repo.activityReads.decisions([tail]).get(tail)?.map(d => [d.outcome,d.reason]))
          .toEqual([["stop","stalled"],["selected",null],["next","not-improved"],["next","stalled"],["selected",null]]);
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
    convertApplication(f.db);
    const feed = feedIdentity({ name:"Fixture",baseUrl:"https://fixture.invalid/api" },"ebook");
    f.repo.releaseInbox.ensureFeed(feed,"Fixture","ebook",new Date().toISOString());
    const offer = { title:"A complete book Author English Original PDF",provider:"Fixture",guid:"equal",
      url:"https://fixture.invalid/private",mediaType:"ebook" as const,sizeBytes:2048,
      infoHash:"a".repeat(40),seeders:5,leechers:0,raw:{} };
    const ids = f.repo.releaseInbox.ingest(feed,[offer],new Date().toISOString());
    const job = f.repo.createJob({ type:"acquire",bookId:f.book.id,payload:{
      bookId:f.book.id,media:["ebook"],feedCandidateIds:ids,considerUpgrade:true,
    } });
    const choice = { selections:[{parts:[0],manifestation:{label:"Current edition",editionNote:null,language:"en"}}],
      confidence:1,reason:"Complete book" };
    const review = model([choice,{...good,improvement:"equal"},choice,{...good,improvement:"equal"}]);
    const client = new MockBookTorrentClient(path.join(f.root,".podible","downloads"));
    const ctx = {repo:f.repo,getSettings:()=>f.settings,modelProvider:review.provider,bookTorrentClient:client,onLog() {}};
    await processAcquireJob(ctx,job);
    await processAcquireJob({...ctx,repo:new BooksRepo(f.db)},job);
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
    const next = f.repo.createJob({type:"acquire",bookId:f.book.id,payload:{bookId:f.book.id,media:["ebook"]}});
    expect(f.repo.candidateHistory(next.id,"discovery:"+next.id,"ebook:"+f.book.id).entries).toEqual([]);
  } finally { await f.close(); }
});

test("user-reported wrong-file repair can replace a held manual edition without equating it to the invalid original", async () => {
  const f = await fixture("ebook");
  let legacy: ReturnType<typeof spyOn> | undefined, search: ReturnType<typeof spyOn> | undefined;
  try {
    const old = f.manifestation(), oldAsset = await f.add(old.id, "application/pdf");
    f.db.query("UPDATE manifestations SET edition_note='Wrong translator and wrong language' WHERE id=?").run(old.id);
    const hold = { selectedAt: "original-manual-choice" };
    f.repo.setJsonState(bookManualSelectionKey(f.book.id, "ebook"), hold);
    const file = f.repo.assets.getAssetFiles(oldAsset.id)[0]!;
    legacy = spyOn(RtorrentClient.prototype, "getImportSource").mockResolvedValue({ basePath: file.source_path!, selectedPaths: [file.source_path!] });
    const report = await libraryRouter.routes.reportImportIssue.handler({ repo: f.repo, startTime: 0,
      request: new Request("http://fixture.invalid"), session: null }, {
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
    const ctx = { repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider, bookTorrentClient: client, onLog() {} };
    await processImportJob(ctx, f.repo.getJob(report.jobId)!);
    const acquire = f.repo.listJobsByType("acquire")[0]!;
    expect(JSON.parse(acquire.payload_json!).repairReviewJobId).toBe(report.jobId);
    await processAcquireJob(ctx, acquire);
    expect(client.adds).toHaveLength(1);
    const record = client.records.get(metadata.infoHash)!;
    await fs.writeFile(record.files[0]!.path, bytes);
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: bytes.length });
    await processDownloadJob(ctx, f.repo.listJobsByType("download")[0]!);
    expect(f.repo.listJobsByType("import").map(job => job.id)).toEqual([report.jobId]);
    expect(f.chosen()).not.toBe(old.id);
    expect(f.repo.assets.listAssetsByManifestation(old.id)).toHaveLength(1);
    expect(await fs.readFile(file.path, "utf8")).toContain("Verified fixture bytes");
    expect(f.repo.getJsonState<unknown>(bookManualSelectionKey(f.book.id, "ebook"))).toEqual(hold);
    expect(review.calls).toHaveLength(3); // Query plan, selection and import, never invalid-incumbent equivalence.
    const ordinaryRetry = f.repo.createJob({ type: "acquire", bookId: f.book.id, payload: { bookId: f.book.id, media: ["ebook"], priorFailure: true } });
    await processAcquireJob(ctx, ordinaryRetry);
    expect(client.adds).toHaveLength(1); expect(review.calls).toHaveLength(3);
    const fakeRepair = f.repo.createJob({ type: "acquire", bookId: f.book.id,
      payload: { bookId: f.book.id, media: ["ebook"], repairReviewJobId: f.repo.listJobsByType("download")[0]!.id } });
    await expect(processAcquireJob(ctx, fakeRepair)).rejects.toThrow("repair provenance");
  } finally { legacy?.mockRestore(); search?.mockRestore(); await f.close(); }
});

test("replaying a pre-staging wrong-file publication reuses its asset without creating or rewiring a manifestation", async () => {
  const f = await fixture("ebook");
  let source: ReturnType<typeof spyOn> | undefined;
  try {
    const old = f.manifestation(), asset = await f.add(old.id, "application/pdf");
    const job = f.repo.createJob({ type: "import", bookId: f.book.id, releaseId: asset.source_release_id,
      payload: { userReportedIssue: true, rejectedSourcePaths: [] } });
    f.db.query("UPDATE assets SET import_key=? WHERE id=?").run(`import:${job.id}`, asset.id);
    const directory = path.join(f.root, "old-review"); await fs.mkdir(directory);
    await fs.writeFile(path.join(directory, "a.pdf"), "old review choice");
    await fs.writeFile(path.join(directory, "b.pdf"), "other choice");
    source = spyOn(RtorrentClient.prototype, "getImportSource").mockResolvedValue({ basePath: directory, selectedPaths: [path.join(directory, "a.pdf")] });
    const review = model([{ selectedIndices: [0], confidence: 1, reason: "Persisted alternative selection" }]);
    await processImportJob({ repo: f.repo, getSettings: () => f.settings, modelProvider: review.provider, onLog() {},
      execution: { key: "old-review", assertActive() {}, async sleep() {},
        async run<T>(name: string, handler: () => T | Promise<T>): Promise<T> {
          if (name === "import:review:publish") return { assetId: asset.id, linkedFiles: f.repo.assets.getAssetFiles(asset.id).map(file => file.path) } as T;
          return handler();
        } } }, job);
    expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(1);
    expect(f.repo.assets.findAssetByImportKey(`import:${job.id}`)?.manifestation_id).toBe(old.id);
    expect(f.repo.assets.getManifestation(old.id)?.preferred_score).toBe(0);
  } finally { source?.mockRestore(); await f.close(); }
});
