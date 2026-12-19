import { expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";

test("lost acknowledgement replays the entire split and rejects a changed command", () => {
  using db = openDatabase(":memory:");
  const repo = new BooksRepo(db);
  const book = repo.catalog.createBook({title:"One",author:"Test"});
  const command = {kind:"book",bookId:book.id,formats:["audio","ebook"],commandId:"request:1"} as const;
  const receipt = repo.admit(command);
  expect(receipt.all).toHaveLength(2);
  for (const {acquisition} of receipt.all) {
    expect(db.query("SELECT acquisition_id FROM jobs WHERE id=?").values(acquisition.jobId)).toEqual([[acquisition.id]]);
    repo.markJobCancelled(acquisition.jobId);
  }
  const restarted = new BooksRepo(db);
  expect(restarted.admit(command)).toEqual(receipt);
  expect(() => restarted.admit({...command,formats:["audio"]})).toThrow("Admission identity conflict");
  expect(restarted.listJobsByType("acquire")).toHaveLength(2);
  expect(restarted.admit({...command,commandId:"request:2"}).all.every(a=>!a.shared)).toBe(true);
});

test("a failed receipt rolls back reservations, scheduler records and request membership", () => {
  using db = openDatabase(":memory:");
  const repo = new BooksRepo(db);
  db.exec(`CREATE TEMP TRIGGER reject_receipt BEFORE INSERT ON lifecycle_events
    WHEN NEW.event LIKE 'admission:%' BEGIN SELECT RAISE(ABORT,'receipt failed'); END`);
  const work = {workId:"work",items:[{id:"track",format:"track",policyKey:"default"}]};
  expect(()=>repo.itemJobs.request(42,"test",work)).toThrow("receipt failed");
  for (const table of ["lifecycle_requests","lifecycle_acquisitions","lifecycle_events","jobs","job_executions","operations"])
    expect(db.query("SELECT count(*) FROM "+table).values()).toEqual([[0]]);
});

test("raw item and selected reuse jobs cannot replace admission, even with a plausible job key", () => {
  using db = openDatabase(":memory:");
  const repo = new BooksRepo(db);
  const id = crypto.randomUUID();
  const workId = "album:1";
  for (const action of ["initial","upgrade","reuse"]) {
    const payload = { v: 1, id, action, workId };
    const idempotencyKey = "item-job:" + id;
    repo.transaction(() => {
      expect(() => repo.createJob({type:"item_lifecycle",payload,idempotencyKey})).toThrow("require admission");
      expect(() => repo.createJob({type:"torrent_reuse",payload,idempotencyKey})).toThrow("require admission");
    });
  }
  expect(() => repo.createJob({type:"item_lifecycle"})).toThrow("require admission");
  expect(db.query("SELECT * FROM jobs").all()).toEqual([]);
  expect(db.query("SELECT * FROM job_executions").all()).toEqual([]);

  const request = repo.itemJobs.request(1,"album",{workId,items:[{id:"track",format:"audio",policyKey:"standard"}]});
  const review = repo.itemJobs.change(request.requestId,1,"withdraw");
  expect(JSON.parse(repo.getJob(review.jobId!)!.payload_json!)).toMatchObject({action:"retire",workId});
});
