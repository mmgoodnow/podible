import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { appRouter } from "../../src/trpc";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { testStores } from "../fixtures/stores";

test("Book activity follows the acquisition returned by the library without a job", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const book = repo.catalog.createBook({ title: "Piranesi", author: "Susanna Clarke" });
  const other = repo.catalog.createBook({ title: "Unloved", author: "Peyton Corinne" });
  const client = appRouter.createCaller(rpcContext(repo, rpcToken(repo, "reader")));
  const activity = (bookId: number) => client.book.activity({ bookId });
  expect((await activity(book.id)).activeAcquisition).toBe(false);
  const acquire = await client.library.acquire({ bookId: book.id, media: ["audio"] });
  expect(acquire.acquisitionId).toMatch(/^discovery:/);
  expect(acquire.acquisitionIds).toEqual([acquire.acquisitionId!]);
  expect(repo.operations.get("acquisition:" + acquire.acquisitionId)).toMatchObject({
    kind: "acquisition", status: "ready", stage: "run",
  });
  expect(repo.jobs.bookReservations(book.id, ["audio"])).toMatchObject([
    { acquisition: acquire.acquisitionId, items: ["audio"] },
  ]);
  const receipt = repo.jobs.acquisitionReceipt(acquire.acquisitionId!);
  expect(await activity(book.id)).toMatchObject({
    activeAcquisition: true, watchDownload: false,
    jobs: [{ id: receipt, type: "acquisition", status: "queued", state: "queued", nextRunAt: null }],
  });
  expect(await activity(other.id)).toMatchObject({ activeAcquisition: false, watchDownload: false, jobs: [] });
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='jobs'").all()).toEqual([]);
  expect(repo.jobs.listJobsByType("acquire")).toEqual([]);
});
