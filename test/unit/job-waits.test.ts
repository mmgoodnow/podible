import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";

test("only active provider waits are visible, never a stale or malformed wait", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const job = repo.createJob({type:"acquire"});
  const run = repo.getJobExecution(job.id)!.run_id;
  db.query("UPDATE operations SET status='waiting',stage='wait-provider',state_json=? WHERE id=?").run(JSON.stringify({waiting:["audio"]}),run);
  expect(repo.jobWaits([job.id]).get(job.id)).toEqual([{reason:"provider-search", media:"audio"}]);
  db.query("UPDATE operations SET state_json=? WHERE id=?").run(JSON.stringify({waiting:["bad"]}),run);
  expect(() => repo.jobWaits([job.id])).toThrow();
  repo.markJobCancelled(job.id);
  expect(repo.jobWaits([job.id]).size).toBe(0);
});
