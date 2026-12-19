import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";

test("only active provider waits are visible, never a stale or malformed wait", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const bookId = repo.catalog.createBook({title:"Fixture",author:"Author"}).id;
  const job = repo.createJob({type:"acquire",bookId,payload:{bookId,media:["audio"]}});
  const run = repo.getJobExecution(job.id)!.run_id;
  db.query("UPDATE operations SET status='waiting',stage='wait-provider',state_json=? WHERE id=?").run(JSON.stringify({v:1,book:bookId}),run);
  expect(repo.jobWaits([job.id]).get(job.id)).toEqual([{reason:"provider-search", media:"audio"}]);
  expect(db.run("UPDATE lifecycle_items SET format='bad' WHERE id=?", ["audio:"+bookId]).changes).toBe(1);
  expect(() => repo.jobWaits([job.id])).toThrow();
  db.run("UPDATE lifecycle_items SET format='audio' WHERE id=?", ["audio:"+bookId]);
  repo.markJobCancelled(job.id);
  expect(repo.jobWaits([job.id]).size).toBe(0);
});
