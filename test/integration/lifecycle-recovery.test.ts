import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { BooksRepo } from "../../src/repo";
import { fingerprint } from "../../src/media/ranking";

const decisions = ["child", "parent", "stop"] as const;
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

function seedRecovery(db: Database, decision: Decision) {
  const repo = new BooksRepo(db);
  const title = "Edition " + decision;
  const bookId = repo.catalog.createBook({title,author:"Fixture"}).id;
  const parent = repo.createJob({type:"acquire",bookId,payload:{bookId,media:["audio"]}});
  const edition = repo.assets.addManifestation({bookId,kind:"audio",preferredScore:-2});
  const choice = "book:" + edition.id;
  const {offers,rules,review} = selection(bookId,title);
  const {selections,...summary} = review.decision;
  const plan = {v:1,acquisitionId:"discovery:"+parent.id,baseline:rules,first:0,position:0,
    attempts:selections.map(selection => ({selection,ids:null})),context:{review:summary,backup:false}};
  const ranking = repo.transaction(() => repo.rankings.save(plan));
  const writer = repo.createJob({type:"metadata_hydration",bookId});
  const successor = decision === "child" ? repo.createJob({type:"acquire",bookId,
    payload:{bookId,media:["audio"],remainingChoices:ranking,priorFailure:true}}) : null;
  repo.transaction(() => {
    db.run("INSERT INTO lifecycle_choices VALUES(?,?,?,2)",[choice,parent.id,choice]);
    offers.forEach((offer,i) => db.run(`INSERT INTO lifecycle_choice_parts
      (choice_id,position,offer,writer_job_id,release_id,transfer_id,role) VALUES(?,?,?,?,?,?,'delegate')`,
      [choice,i,offer,writer.id,choice+":release:"+i,choice+":transfer:"+i]));
    repo.recoveries.coordinate(choice,parent.id,ranking);
    const recovery = repo.recoveries.forPart(choice,ranking)!;
    const action = decision === "stop" ? "stop" : "next";
    expect(recovery.reservation.claim(decision === "parent" ? "parent" : "child",action)).toBe(action);
    if (successor) {
      db.run("INSERT INTO lifecycle_job_handoffs VALUES(?,?,?,0)",[successor.id,writer.id,"audio:"+bookId]);
      recovery.bind(writer.id,successor.id);
    }
  });
  return {ranking_id:ranking,choice_id:choice,coordinator_job_id:parent.id,decision,successor_job_id:successor?.id ?? null};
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

function prepare(file: string) {
  using db = openDatabase(file);
  const rows = decisions.map(decision => seedRecovery(db, decision))
    .sort((a, b) => a.ranking_id.localeCompare(b.ranking_id));
  const { rankings } = new BooksRepo(db);
  for (const row of rows) expect(fingerprint(rankings.read(row.ranking_id))).toBe(row.ranking_id);
  checkIntegrity(db);
  expect(recoveries(db)).toEqual(rows);
  db.exec(`CREATE TRIGGER reject_replay BEFORE INSERT ON lifecycle_choice_recovery
    BEGIN SELECT RAISE(ABORT,'Repeated recovery decision'); END`);
  return rows;
}

test("ranked book recovery owners and exact successor jobs survive restart", () => {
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
