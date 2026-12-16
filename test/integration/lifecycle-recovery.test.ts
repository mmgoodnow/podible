import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { offlineDatabase, offlineJob } from "../fixtures/offline-lifecycle";
import { stageBookUpgrade } from "../../src/library/quality-state";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { BooksRepo } from "../../src/repo";
import { saveBookRanking } from "../../src/worker/book-selection";
import { fingerprint } from "../../src/media/ranking";

const decisions = ["child", "parent", "stop", "dedupe-only"] as const;
type Decision = typeof decisions[number];

function selection(bookId: number, title: string) {
  const part = (name: string) => ({
    mediaType: "audio" as const, provider: "fixture", title: title + " " + name,
    guid: bookId + ":" + name, url: `https://fixture.invalid/${bookId}/${name}`,
    infoHash: fingerprint([bookId, name]).slice(0, 40), sizeBytes: 100, seeders: 1, leechers: 0, raw: {},
  });
  const parts = [part("first"), part("second")];
  const manifestation = { label: null, editionNote: null, language: null };
  const rules = fingerprint([bookId, "audio"]);
  const review = {
    partIds: null, decision: {
      mode: "agent" as const, trigger: "forced" as const, confidence: 1, reason: "Complete readings", error: null,
      selections: [{ manifestation, parts }, { manifestation, parts: [part("backup")] }],
    },
  };
  const offers = parts.map(item => releaseOfferFromResult(item).key);
  return { parts, offers, rules, review };
}

function seed(repo: BooksRepo, decision: Decision) {
  const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
  const book = repo.catalog.createBook({ title: "Edition " + decision, author: "Fixture", addedByUserId: reader.id });
  const bookId = book.id;
  repo.catalog.recordRequest(bookId, reader.id);
  const parent = repo.createJob({ type: "acquire", bookId, payload: { bookId, media: ["audio"] } });
  const claim = repo.operations.claim("acquire", {
    id: repo.getJobExecution(parent.id)!.run_id, concurrency: 10, leaseMs: 30_000,
  })!;
  const { parts, offers, rules, review } = selection(bookId, book.title);
  let ranking: string;
  if (decision === "dedupe-only") {
    // Legacy downloads carried a digest of the unused tail, not the full ranking.
    const tail = { v: 1, sourceJob: parent.id, position: 0, rules, partIds: null,
      decision: { ...review.decision, selections: review.decision.selections.slice(1) } };
    ranking = fingerprint(tail);
    repo.setJsonState("release-selection:book:" + ranking, tail);
  } else ranking = saveBookRanking(repo, parent.id, rules, 0, review, false);
  const key = "recover:choices:" + ranking;
  const edition = repo.assets.addManifestation({ bookId, kind: "audio" });
  const choice = "book:" + edition.id;
  const choices = repo.acquisitionParts!;
  repo.transaction(() => choices.start({ id: choice, owner: parent.id, version: choice, offers }));
  stageBookUpgrade(repo, { bookId, media: "audio", candidateId: edition.id, parts: parts.length,
    baseline: null, preflight: null });

  // A parent can take recovery after submitting only the first part.
  const downloads = parts.slice(0, decision === "parent" ? 1 : 2).map((item, position) => {
    const { infoHash, provider, title, mediaType, url } = item;
    repo.bookTorrents.reserve({ bookId, infoHash, clientId: "transmission:11111111-1111-4111-8111-111111111111",
      rootPath: "/fixture/downloads", rootToken: "22222222-2222-4222-8222-222222222222" });
    const release = repo.bookReleases.create({ bookId, infoHash, provider, title, mediaType, url,
      providerGuid: item.guid, status: "snatched" });
    repo.bookTorrents.attach(infoHash, release.id);
    const job = repo.createJob({ type: "download", bookId, releaseId: release.id, previousJobId: parent.id,
      authorization: "request", payload: { infoHash, manifestationId: edition.id, sequenceInManifestation: position,
        remainingChoices: ranking } });
    repo.transaction(() => choices.delegate({ id: choice, position, writer: job.id,
      offer: offers[position]!, release: "book:" + release.id }));
    return job;
  });
  repo.operations.advance(claim, () => ({ to: "done" }));
  if (decision !== "dedupe-only") repo.setJsonState(key, decision);
  // A wrong-file repair deliberately omits remainingChoices. Its dedupe key still owns the handoff.
  const successor = decision === "child" || decision === "dedupe-only"
    ? repo.createJob({ type: "acquire", bookId, previousJobId: downloads[0]!.id, idempotencyKey: key,
      payload: { bookId, media: ["audio"], priorFailure: true, forceAgent: true,
        ...(decision === "child" ? { remainingChoices: ranking } : { repairReviewJobId: downloads[0]!.id }) } })
    : null;
  if (decision !== "parent") {
    repo.bookReleases.setStatus(downloads[0]!.release_id!, "failed", "Unusable volume");
    repo.markJobCancelled(downloads[0]!.id);
  }
  return { ranking_id: ranking, choice_id: choice, coordinator_job_id: parent.id,
    decision: decision === "dedupe-only" ? "child" : decision, successor_job_id: successor?.id ?? null };
}

function seedOffline(db: Database, decision: Decision) {
  const title = "Edition " + decision;
  const bookId = Number(db.run(`INSERT INTO books(title,author,added_at,updated_at)
    VALUES(?,'Fixture','then','then')`, [title]).lastInsertRowid);
  db.run("INSERT INTO book_requests(book_id,user_id,source,created_at) VALUES(?,1,'direct','then')", [bookId]);
  const parent = offlineJob(db, bookId, { bookId, media: ["audio"] }, { status: "done" });
  const edition = Number(db.run(`INSERT INTO manifestations(book_id,kind,total_size,preferred_score,created_at,updated_at)
    VALUES(?,'audio',0,-2,'then','then')`, [bookId]).lastInsertRowid);
  const state = (key: string, value: unknown) =>
    db.run("INSERT INTO app_state VALUES(?,?,'then')", [key, JSON.stringify(value)]);
  const { parts, offers, rules, review } = selection(bookId, title);
  const { selections, ...summary } = review.decision;
  const tail = decision === "dedupe-only";
  const plan = tail
    ? { v: 1, sourceJob: parent.id, position: 0, rules, partIds: null,
        decision: { ...summary, selections: selections.slice(1) } }
    : { v: 1, acquisitionId: "discovery:" + parent.id, baseline: rules, first: 0, position: 0,
        attempts: selections.map(selection => ({ selection, ids: null })), context: { review: summary, backup: false } };
  const ranking = fingerprint(plan);
  state((tail ? "release-selection:book:" : "acquisition:ranking:") + ranking, plan);
  state("book-quality-upgrade:" + edition, { version: 1, status: "staged", candidateId: edition, bookId,
    media: "audio", parts: parts.length, baseline: null, preflight: null, reason: null, assessment: null,
    selection: { jobId: parent.id, offers } });

  const downloads = parts.slice(0, decision === "parent" ? 1 : 2).map((part, position) => {
    const failed = position === 0 && decision !== "parent";
    const releaseId = Number(db.run(`INSERT INTO releases(book_id,provider,provider_guid,title,media_type,info_hash,url,
      snatched_at,status,updated_at) VALUES(?,'fixture',?,?,'audio',?,?,'then',?,'then')`,
      [bookId, part.guid, part.title, part.infoHash, part.url, failed ? "failed" : "snatched"]).lastInsertRowid);
    const torrent = db.run(`INSERT INTO media_torrents(client_id,native_id,location_json,offer_key)
      VALUES('fixture',?,'{}',?)`, [part.infoHash, offers[position]!]).lastInsertRowid;
    db.run("INSERT INTO book_torrent_bindings VALUES(?,?,?,'then')", [torrent, bookId, releaseId]);
    return offlineJob(db, bookId, { infoHash: part.infoHash, manifestationId: edition,
      sequenceInManifestation: position, remainingChoices: ranking }, { releaseId, status: failed ? "cancelled" : "ready" });
  });
  const key = "recover:choices:" + ranking;
  if (!tail) state(key, decision);
  const successor = tail || decision === "child" ? offlineJob(db, bookId, {
    bookId, media: ["audio"], priorFailure: true, forceAgent: true,
    ...(tail ? { repairReviewJobId: downloads[0]!.id } : { remainingChoices: ranking }),
  }, { dedupeKey: key }) : null;
  return { ranking_id: ranking, choice_id: "book:" + edition, coordinator_job_id: parent.id,
    decision: tail ? "child" : decision, successor_job_id: successor?.id ?? null };
}

function recoveries(db: Database) {
  return db.query(`SELECT ranking_id, choice_id, coordinator_job_id, decision, successor_job_id
    FROM lifecycle_choice_recovery ORDER BY ranking_id`).all();
}

function checkIntegrity(db: Database) {
  expect(db.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  expect(db.query("PRAGMA foreign_key_check").values()).toEqual([]);
  expect(db.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
}

function guardReopen(db: Database) {
  // Catch both replay of existing rows and a second scan for previously unseen decisions.
  db.run("INSERT INTO app_state VALUES(?,?,'later')", ["recover:choices:" + fingerprint("after upgrade"), JSON.stringify("stop")]);
  db.exec(`CREATE TRIGGER reject_reimport BEFORE INSERT ON lifecycle_choice_recovery
    BEGIN SELECT RAISE(ABORT,'Repeated recovery migration'); END`);
}

function convertOffline(file: string) {
  using db = offlineDatabase(file);
  db.exec(`INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at)
    VALUES(1,'local','reader','reader','then','then')`);
  const rows = decisions.map(decision => seedOffline(db, decision))
    .sort((a, b) => a.ranking_id.localeCompare(b.ranking_id));
  convertApplication(db);
  // Conversion must install the decisions before any subsequent startup.
  checkIntegrity(db);
  expect(recoveries(db)).toEqual(rows);
  guardReopen(db);
  return rows;
}

function upgradeShared(file: string) {
  using db = openDatabase(file);
  const repo = new BooksRepo(db);
  const rows = decisions.map(decision => seed(repo, decision))
    .sort((a, b) => a.ranking_id.localeCompare(b.ranking_id));
  db.exec("DROP TABLE lifecycle_choice_recovery; UPDATE lifecycle_installation SET revision=26");
  using upgraded = openDatabase(file);
  checkIntegrity(upgraded);
  expect(recoveries(upgraded)).toEqual(rows);
  guardReopen(upgraded);
  return rows;
}

for (const [path, prepare] of [["shared upgrade", upgradeShared], ["offline conversion", convertOffline]] as const) {
  test(`${path} imports ranked book recovery owners and exact successor jobs only once`, () => {
    const root = mkdtempSync(join(tmpdir(), "lifecycle-recovery-"));
    const file = join(root, "app.sqlite");
    try {
      const expected = prepare(file);
      using reopened = openDatabase(file);
      checkIntegrity(reopened);
      expect(recoveries(reopened)).toEqual(expected);
      const repo = new BooksRepo(reopened);
      for (const row of expected) {
        const { reservation } = repo.recoveries.forPart(row.choice_id, row.ranking_id)!;
        expect(reservation.decided).toBe(true);
        expect(reservation.claim("child", "next")).toBe("stop");
        expect(reservation.claim("parent", "next")).toBe(row.decision === "parent" ? "next" : "stop");
        if (row.successor_job_id !== null) expect(repo.recoveries.successor(row.successor_job_id))
          .toEqual({ ranking: row.ranking_id, coordinator: row.coordinator_job_id });
      }
      const deleted = expected.find(row => row.decision === "child")!;
      repo.markJobCancelled(deleted.successor_job_id!);
      expect(reopened.run("DELETE FROM jobs WHERE id=?", [deleted.successor_job_id]).changes).toBe(1);
      expect(reopened.run("DELETE FROM lifecycle_choices WHERE id=?", [deleted.choice_id]).changes).toBe(1);
      expect(recoveries(reopened)).toEqual(expected.map(row => row === deleted
        ? { ...row, successor_job_id: null, choice_id: null } : row));
      checkIntegrity(reopened);
    } finally { rmSync(root, { recursive: true, force: true }); }
  });
}
