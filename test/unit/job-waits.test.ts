import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";

test("only active provider waits are visible, never a stale or malformed wait", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Fixture",author:"Author"}).id;
  const job = repo.jobs.createJob({type:"acquire",bookId,payload:{bookId,media:["audio"]}});
  const run = repo.jobs.getJobExecution(job.id)!.run_id;
  db.query("UPDATE operations SET status='waiting',stage='wait-provider',state_json=? WHERE id=?").run(JSON.stringify({v:1,book:bookId}),run);
  expect(repo.jobs.jobWaits([job.id]).get(job.id)).toEqual([{reason:"provider-search", media:"audio"}]);
  expect(db.run("UPDATE lifecycle_items SET format='bad' WHERE id=?", ["audio:"+bookId]).changes).toBe(1);
  expect(() => repo.jobs.jobWaits([job.id])).toThrow();
  db.run("UPDATE lifecycle_items SET format='audio' WHERE id=?", ["audio:"+bookId]);
  repo.jobs.markJobCancelled(job.id);
  expect(repo.jobs.jobWaits([job.id]).size).toBe(0);
});
