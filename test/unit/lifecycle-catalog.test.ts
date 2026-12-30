import { expect, test } from "bun:test";
import { preservesCatalogScope } from "@podible/engine/demand";
import type { Catalog } from "@podible/engine/values/evidence";
import { createPodibleFetchHandler } from "../../src/http";
import { lifecycleIdentities } from "../../src/runtime/lifecycle-catalog";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumCatalog, albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { projectCatalog } from "../../src/runtime/persistence/engine-request";
import { rpcToken } from "../fixtures/rpc";

test("season membership includes future and unrequested episodes without granting their acquisition", async () => {
  await using f = await fixture();
  const source = fixtureTvEntry();
  const first = f.repo.tv.upsertEntry({ ...source, episodes: source.episodes.filter(ep => ep.key === "tvdb:7001") });
  const item = "tv:47:" + first.episodes[0]!.id;
  const work = "tv:" + first.id;
  const read = () => projectCatalog(f.db,work,"tv",[item]).catalog;
  const before = read();
  expect(before.itemSets?.map(set=>set.items)).toEqual([[item]]);
  const expanded = f.repo.tv.upsertEntry(source);
  const after = read();
  expect(after.revision).not.toBe(before.revision);
  expect(after.items.map(i=>i.id)).toEqual([item]);
  expect(after.searches[0]?.subjects).toEqual(["tvdb:7001"]);
  const inSeason = after.itemSets?.filter(set=>set.items.includes(item));
  const ids = ["tvdb:7001","tvdb:7002","tvdb:7003"].map(key=>
    "tv:47:" + expanded.episodes.find(ep=>ep.key===key)!.id);
  expect(inSeason).toHaveLength(1);
  expect([...(inSeason![0]!.items)].sort()).toEqual(ids.sort());
  expect(read()).toEqual(after);
});

test("unrelated roster growth preserves prior numbering, identities and complete pack evidence", async () => {
  await using f = await fixture();
  const entry = fixtureTvEntry();
  const original = f.repo.tv.upsertEntry({ ...entry, episodes: entry.episodes.slice(1, 3) });
  const items = original.episodes.map(ep => "tv:47:" + ep.id);
  const read = (ids: string[]) => projectCatalog(f.db, "tv:" + original.id, "tv", ids).catalog;
  const one = read(items.slice(0, 1)), both = read(items);
  f.repo.tv.upsertEntry(entry);
  const expanded = read(items.slice(0, 1));
  expect(preservesCatalogScope(one, expanded)).toBe(true);
  expect(preservesCatalogScope(both, read(items))).toBe(false);
  expect(preservesCatalogScope(one, read(items))).toBe(false);
  const table = expanded.numbers[0]!;
  const numbered = (catalog: Catalog, scheme: string): Catalog => ({
    ...catalog, numbers: catalog.numbers.map(t => ({ ...t, scheme })),
  });
  // The engine preserves an unfamiliar reader's numbering exactly as long as its meaning is unchanged.
  const previous = numbered(one, "provider:volume");
  expect(preservesCatalogScope(previous, numbered(expanded, "provider:volume"))).toBe(true);
  expect(preservesCatalogScope(previous, numbered(expanded, "provider:part"))).toBe(false);
  const changed = (rows: typeof table.rows) => ({ ...expanded, numbers: [{ ...table, rows }] });
  expect(preservesCatalogScope(one, changed(table.rows.filter(r => r.subject !== one.items[0]!.subject)))).toBe(false);
  expect(preservesCatalogScope(one, changed([...table.rows, { label: "s01e01", subject: "tvdb:7003" }]))).toBe(false);
  expect(preservesCatalogScope(one, { ...expanded, groups: [{ ...expanded.groups[0], names: ["Other"] }] })).toBe(false);
});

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
    return await res.json() as { result?: { requestId: string; acquisitionId: string | null }; error?: unknown };
  };
  for (const input of [{ ...albumRequest, catalogId: "unknown" }, { ...albumRequest, family: "movie" },
    { ...albumRequest, workId: "movie:42" }]) expect((await request(input)).error).toBeDefined();
  expect((await request(albumRequest, "bad-token")).error).toBeDefined();
  const pending = () => ({
    owners: f.db.query("SELECT id,status FROM lifecycle_acquisitions").values(),
    reservations: f.db.query("SELECT acquisition_id,item_id FROM lifecycle_acquisition_items WHERE reserved=1").values(),
    leases: f.db.query("SELECT id FROM operations WHERE kind='acquisition'").values(),
    otherOperations: f.db.query("SELECT id FROM operations WHERE kind!='acquisition'").values(),
    retiredTables: f.db.query("SELECT name FROM sqlite_schema WHERE name IN ('jobs','job_executions','job_commands')").values(),
  });
  expect(pending()).toEqual({ owners: [], reservations: [], leases: [], otherOperations: [], retiredTables: [] });
  const receipt = await request(albumRequest);
  expect(receipt.error).toBeUndefined();
  expect(receipt.result).not.toHaveProperty("jobId");
  const id = receipt.result?.acquisitionId;
  if (!id) throw Error("The authenticated request did not admit its catalog work");
  const run = "acquisition:" + id;
  const saved = () => ({ ...pending(), operation: f.repo.operations.get(run) });
  const before = saved();
  expect(pending()).toEqual({
    owners: [[id, "open"]], reservations: [[id, albumCatalog.items[0]!.id]], leases: [[run]],
    otherOperations: [], retiredTables: [],
  });
  expect(before.operation).toMatchObject({
    id: run, kind: "acquisition", status: "ready", stage: "run", lease: null,
    failures: 0, input_json: JSON.stringify({ acquisitionId: id }),
  });
  expect(f.db.query("SELECT id, work_id, format FROM lifecycle_items WHERE work_id=?").values(albumCatalog.work))
    .toEqual([[albumCatalog.items[0]!.id, albumCatalog.work, albumRegistration.format]]);
  const scope = { family: albumRequest.family };
  expect((await request(scope, token, "requests.list")).result).toMatchObject({
    catalog: [{ workId: albumCatalog.work, itemId: albumCatalog.items[0]!.id, title: "Sunburst", ready: false, files: [] }],
  });
  expect((await request(scope, token, "library.list")).result).toMatchObject({ catalog: [] });
  await f.reopen();
  expect(saved()).toEqual(before);
  expect(() => operationDispatcher(f.context)).toThrow("Unsupported");
  expect(saved()).toEqual(before);

  // Startup inspects declarations only. No media can be read until the
  // engine requests it under the acquisition lease.
  const unexpected = () => { throw Error("Early reader callback"); };
  const declared = { ...albumRegistration, reader: { readListings: unexpected, readFiles: unexpected } };
  const other = { ...albumCatalog, work: "album:unrelated", items: [
    { ...albumCatalog.items[0]!, id: "album:unrelated:recording" },
  ] };
  expect(() => operationDispatcher({ ...f.context, lifecycleReaders: [{ ...declared,
    catalog: { family: albumRequest.family, entries: [{ catalogId: "other", catalog: other }] },
  }] })).toThrow("Unsupported pending catalog work");
  expect(typeof operationDispatcher({ ...f.context, lifecycleReaders: [declared] })).toBe("function");
  expect(saved()).toEqual(before);
});
