import { expect, test } from "bun:test";
import type { Catalog } from "@podible/engine/values/evidence";
import { createPodibleFetchHandler } from "../../src/http";
import { lifecycleIdentities } from "../../src/runtime/lifecycle-catalog";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumCatalog, albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";

test("static additions cannot reuse a format, storage family, work, or cross-family item", () => {
  const reader = albumRegistration;
  expect(lifecycleIdentities([reader])[0]?.formats).toEqual(["album-track"]);
  expect(() => lifecycleIdentities([reader, reader])).toThrow();
  expect(() => lifecycleIdentities([reader, { ...reader, format: "disc" }])).toThrow();
  expect(() => lifecycleIdentities([{ ...reader, format: "audiobook" }])).toThrow();
  expect(() => lifecycleIdentities([{ ...reader, catalog: { ...reader.catalog!,
    entries: [...reader.catalog!.entries, ...reader.catalog!.entries] } }])).toThrow();
  const bind = (catalog: Catalog, family = "album") => lifecycleIdentities([{ ...reader, catalog: {
    family, entries: [{ catalogId: "sunburst", catalog }],
  } }]);
  expect(() => bind(albumCatalog, "books")).toThrow();
  expect(() => bind({ ...albumCatalog, work: "movie:42" })).toThrow();
  const item = albumCatalog.items[0]!;
  expect(() => bind({ ...albumCatalog, items: [{ ...item, format: "movie" }] })).toThrow();
  expect(() => bind({ ...albumCatalog, items: [{ ...item, id: "movie:42" }] })).toThrow();
  expect(() => bind({ ...albumCatalog, items: [item, item] })).toThrow();
});

test("the normal authenticated items request admits precisely the declared work and format", async () => {
  await using f = await fixture();
  const token = rpcToken(f.repo, f.user.id);
  const server = createPodibleFetchHandler(f.db, Date.now(), null, { lifecycleReaders: [albumRegistration] });
  const request = async (params: object, auth: string = token, method = "items.request") => {
    const res = await server(new Request("https://podible.invalid/rpc", { method: "POST",
      headers: { authorization: "Bearer " + auth, "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) }));
    return await res.json() as { result?: { jobId: number }; error?: unknown };
  };
  for (const input of [{ ...albumRequest, catalogId: "unknown" }, { ...albumRequest, family: "movie" },
    { ...albumRequest, workId: "movie:42" }]) expect((await request(input)).error).toBeDefined();
  expect((await request(albumRequest, "bad-token")).error).toBeDefined();
  const jobs = () => f.db.query("SELECT id FROM jobs WHERE type = 'item_lifecycle'").values();
  expect(jobs()).toEqual([]);
  const receipt = await request(albumRequest);
  expect(receipt.error).toBeUndefined();
  expect(receipt.result?.jobId).toBeGreaterThan(0);
  expect(jobs()).toEqual([[receipt.result!.jobId]]);
  expect(f.db.query("SELECT id, work_id, format FROM lifecycle_items WHERE work_id=?").values(albumCatalog.work))
    .toEqual([[albumCatalog.items[0]!.id, albumCatalog.work, albumRegistration.format]]);
  const scope = { family: albumRequest.family };
  expect((await request(scope, token, "requests.list")).result).toMatchObject({
    catalog: [{ workId: albumCatalog.work, itemId: albumCatalog.items[0]!.id, title: "Sunburst", ready: false, files: [] }],
  });
  expect((await request(scope, token, "library.list")).result).toMatchObject({ catalog: [] });
  await f.reopen();
  const pending = () => {
    const job = f.repo.jobs.getJob(receipt.result!.jobId);
    const run = f.repo.jobs.getJobExecution(receipt.result!.jobId)!;
    return { job, run, operation: f.repo.operations.get(run.run_id) };
  };
  const before = pending();
  expect(before.job).toMatchObject({ status: "queued", attempt_count: 0 });
  expect(() => operationDispatcher(f.context)).toThrow("Unsupported");
  expect(pending()).toEqual(before);

  // Startup inspects declarations only. No media can be read until the
  // engine requests it under the job's lease.
  const unexpected = () => { throw Error("Early reader callback"); };
  const declared = { ...albumRegistration, reader: { readListings: unexpected, readFiles: unexpected } };
  const other = { ...albumCatalog, work: "album:unrelated", items: [
    { ...albumCatalog.items[0]!, id: "album:unrelated:recording" },
  ] };
  expect(() => operationDispatcher({ ...f.context, lifecycleReaders: [{ ...declared,
    catalog: { family: albumRequest.family, entries: [{ catalogId: "other", catalog: other }] },
  }] })).toThrow("Unsupported pending catalog work");
  expect(typeof operationDispatcher({ ...f.context, lifecycleReaders: [declared] })).toBe("function");
  expect(pending()).toEqual(before);
});
