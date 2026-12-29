import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { scenario } from "../architecture/lifecycle-library";
import { sourceRow } from "../architecture/lifecycle-client";
import { albumCatalog, albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { albumUpgrade } from "../fixtures/album-upgrade";
import { application } from "../fixtures/application";
import { fixture } from "../fixtures/pressure";
import { testStores } from "../fixtures/stores";

// Admission can reserve multiple opaque items. The playback test below
// uses the registered catalog's single ordered recording.
const itemIds = ["encore","opening"].map(name => albumCatalog.work + ":" + name);
function admission(storage: "fresh" | "converted") {
  const root = mkdtempSync(join(tmpdir(), "album-admission-"));
  const path = join(root, "app.sqlite");
  let db = application(path, storage);
  let repo = testStores(db);
  for (const username of ["first", "second"]) {
    const user = repo.identity.upsertUser({ provider:"local", providerUserId:username, username, isAdmin:false });
    repo.identity.createSession(user.id, hashSessionToken(username), null, "browser");
  }
  function serve(ids: string[]) {
    const catalog = { ...albumCatalog, items:ids.map(id => ({...albumCatalog.items[0]!, id})) };
    const registration = { ...albumRegistration, catalog:{ family:albumRequest.family,
      entries:[{catalogId:albumRequest.catalogId, catalog}] } };
    return createPodibleFetchHandler(db, Date.now(), null, { lifecycleReaders:[registration] });
  }
  let handle = serve(itemIds);
  async function rpc(user: string, action: string, params: object) {
    const response = await handle(new Request("http://localhost/rpc", {
      method: "POST", headers: { cookie: "podible_session=" + user, "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "items." + action, params }),
    }));
    return await response.json() as {
      error?: { code:number; message:string };
      result?: { requestId:string; acquisitionId:string };
    };
  }
  return {
    get db() { return db; }, get repo() { return repo; }, rpc,
    async request(user: string) {
      const { result, error } = await rpc(user, "request", albumRequest);
      expect(error).toBeUndefined();
      expect(result?.requestId).toBeString();
      expect(result?.acquisitionId).toBeString();
      return result!;
    },
    restart(ids = itemIds) {
      db.close();
      db = openDatabase(path);
      repo = testStores(db);
      handle = serve(ids);
    },
    checkClaims(count: number) {
      expect(db.query(`SELECT item_id, count(*) FROM lifecycle_demands WHERE withdrawn_at IS NULL
        GROUP BY item_id ORDER BY item_id`).values()).toEqual(itemIds.map(id => [id,count]));
      expect(db.query("SELECT item_id FROM lifecycle_publications").all()).toEqual([]);
      expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    },
    [Symbol.dispose]() {
      db.close();
      rmSync(root, {recursive:true, force:true});
    },
  };
}

test.each(["fresh", "converted"] as const)("two listeners share one acquisition across restart and cannot change each other’s requests (%s)", async storage => {
  using f = admission(storage);
  expect((await f.rpc("invalid", "request", albumRequest)).error?.code).toBe(-32001);
  expect((await f.rpc("first", "request", { ...albumRequest, family: "unknown" })).error?.message).toContain("Unsupported");
  expect(f.db.query("SELECT id FROM lifecycle_requests").all()).toEqual([]);
  const first = await f.request("first");
  expect(await f.request("first")).toEqual(first);
  const second = await f.request("second");
  expect(second.requestId).not.toBe(first.requestId);
  expect(second.acquisitionId).toBe(first.acquisitionId);
  for (const action of ["upgrade", "reuse", "withdraw"]) {
    expect((await f.rpc("second", action, { requestId:first.requestId })).error?.message).toContain("Active request not found");
  }
  f.checkClaims(2);
  f.restart();
  expect(await f.request("first")).toEqual(first);
  expect(await f.request("second")).toEqual(second);
  f.checkClaims(2);
});

test("a partial request cannot join an acquisition whose other reservation was lost", async () => {
  using f = admission("fresh");
  const first = await f.request("first");
  const operation = () => f.repo.operations.get("acquisition:" + first.acquisitionId);
  const before = operation();
  expect(before).toBeDefined();
  expect(f.db.run("UPDATE lifecycle_acquisition_items SET reserved=0 WHERE item_id=?", [itemIds[1]!]).changes).toBe(1);
  f.restart([itemIds[0]!]);
  expect((await f.rpc("second","request",albumRequest)).error).toBeDefined();
  expect(operation()).toEqual(before);
  f.checkClaims(1);
  // Prove the same narrow request is otherwise valid.
  expect(f.db.run("UPDATE lifecycle_acquisition_items SET reserved=1 WHERE item_id=?", [itemIds[1]!]).changes).toBe(1);
  expect((await f.request("second")).acquisitionId).toBe(first.acquisitionId);
});

test("repeating an explicit request restores item intent once without replacing the claim or job", async () => {
  using f = admission("fresh");
  const first = await f.request("first");
  const key = { namespace:"item", id:itemIds[0]! };
  f.repo.retention.evict(key, { expectedRevision:0, reason:"Storage pressure" });
  expect(f.repo.itemJobs.store.item(key.id)).toMatchObject({ evicted:true, claims:1 });
  expect(await f.request("first")).toEqual(first);
  expect(await f.request("first")).toEqual(first);
  expect(f.repo.itemJobs.store.item(key.id)).toMatchObject({ evicted:false, claims:1 });
  expect(f.repo.retention.events(key).map(event => event.action)).toEqual(["evicted","requested"]);
});

test("an unverified upgrade finishes without publishing, leaving room for a future attempt", async () => {
  await using f = await fixture();
  const app = await scenario(f, "unverified-upgrade", true);
  const { original, upgrade } = await albumUpgrade(f.root, app);
  await app.present([original]);
  const request = await app.rpc("items.request", albumRequest);
  await app.run();
  const active = () => app.sql("SELECT item_id, version_id, publisher_id FROM lifecycle_publications WHERE status='active'");
  const before = active();
  expect(before).toHaveLength(1);
  expect(before[0]![2]).toEqual(request.acquisitionId);
  const attempt = async (path: string) => {
    await app.present([{ ...original, visible: false }, { ...upgrade, path }]);
    const { acquisitionId } = await app.rpc("items.upgrade", { requestId: request.requestId });
    await app.run();
    return acquisitionId;
  };
  // The listing promises the right recording. Its files do not identify any tracks.
  const failed = await attempt("Unknown recording.m4b");
  expect(active()).toEqual(before);
  expect(app.sql("SELECT status FROM lifecycle_acquisitions WHERE reason='upgrade'")).toEqual([["finished"]]);
  expect(app.sql("SELECT COUNT(*) FROM lifecycle_publications")).toEqual([[1]]);
  expect(app.count("accepted")).toBe(1);
  const next = await attempt(upgrade.path);
  expect(next).not.toBe(failed);
  expect(active()).toHaveLength(1);
  expect(active()[0]![2]).toBe(next);
  expect(active()[0]![1]).not.toBe(before[0]![1]);
  expect(app.count("accepted")).toBe(2);
  expect(app.sql("SELECT native_id FROM lifecycle_transfers ORDER BY native_id").flat())
    .toEqual([original, upgrade].map(row => sourceRow(f.root, row).infoHash!).sort());
}, 30_000);
