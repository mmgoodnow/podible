import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";

test("only active provider waits are visible, never a stale or malformed wait", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Fixture",author:"Author"}).id;
  const id = repo.jobs.admit({kind:"book", bookId, formats:["audio"]}).primary!.acquisition.id;
  const receipt = repo.jobs.acquisitionReceipt(id);
  const run = "acquisition:" + id;
  const waits = () => repo.jobs.jobWaits([receipt]);
  expect(waits().size).toBe(0);
  expect(db.run("UPDATE operations SET status='waiting' WHERE id=?",[run]).changes).toBe(1);
  expect(waits().get(receipt)).toEqual([{reason:"provider-search", media:"audio"}]);
  expect(db.run("UPDATE lifecycle_items SET format='bad' WHERE id=?", ["audio:"+bookId]).changes).toBe(1);
  expect(waits().size).toBe(0);
  db.run("UPDATE lifecycle_items SET format='audio' WHERE id=?", ["audio:"+bookId]);
  expect(repo.operations.cancel(run)).toBe(true);
  expect(waits().size).toBe(0);
});
