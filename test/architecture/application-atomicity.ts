import { expect, spyOn } from "bun:test";
import { readFile, readdir } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { CURRENT_OPENLIBRARY_METADATA_VERSION } from "../../src/library/hydration";
import { testStores } from "../fixtures/stores";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { external, sourceRow } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";
import { recording, orderedItem } from "./application-integration-host";
import { fixture } from "../fixtures/pressure";

const cookie = "podible_session=atomicity";
type Handler = ReturnType<typeof createPodibleFetchHandler>;

async function rpc<T>(handler: Handler, method: string, params: object) {
  const response = await handler(new Request("http://localhost/rpc", {
    method: "POST", headers: { cookie, "Content-Type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
  }));
  expect(response.status).toBe(200);
  return await response.json() as { result?: T; error?: { code: number } };
}

export async function commitAtomically() {
  await using f = await fixture();
  f.repo.identity.createSession(f.user.id, hashSessionToken("atomicity"), null, "browser");
  const app = await scenario(f, "atomicity", true);
  await app.present([recording]);
  using network = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network"));
  using ports = external(f.root,"finish");
  const lifecycleReaders = [albumRegistration];
  const request = () => rpc<{ requestId: string; acquisitionId: string }>(
    createPodibleFetchHandler(f.repo.db, Date.now(), null, {lifecycleReaders}), "items.request", albumRequest);
  const rows = (query: string): unknown[][] => f.db.query(query).values();
  const empty = (...tables: string[]) => {
    for (const table of tables) expect(rows("SELECT * FROM " + table)).toEqual([]);
  };

  // FAIL preserves earlier writes, including the triggering row. Only the
  // production transaction can roll them back. Reopening removes the TEMP fault.
  let interrupted = 0;
  const sqlite = f.db as typeof f.db & { function(name: string, callback: () => number): void };
  sqlite.function("admission_fault", () => ++interrupted);
  f.db.exec(`CREATE TEMP TRIGGER interrupt_admission AFTER INSERT ON lifecycle_events
    WHEN NEW.event LIKE 'admission:%' AND EXISTS (SELECT 1 FROM lifecycle_demands WHERE item_id=NEW.item_id)
      AND EXISTS (SELECT 1 FROM operations o JOIN lifecycle_acquisitions a ON o.id='acquisition:'||a.id
        WHERE o.kind='acquisition')
    BEGIN SELECT admission_fault(); SELECT RAISE(FAIL,'interrupted admission'); END`);
  expect((await request()).error?.code).toBe(-32000);
  expect(interrupted).toBe(1);
  expect(f.db.inTransaction).toBe(false);
  await f.reopen();
  empty("lifecycle_requests", "lifecycle_request_items", "lifecycle_works", "lifecycle_acquisitions",
    "lifecycle_events", "operations");
  expect(app.count("accepted")).toBe(0);
  const { requestId, acquisitionId: acquisition } = (await request()).result!;
  await f.reopen();
  const run = "acquisition:"+acquisition;
  expect(rows("SELECT id,user_id,item_id FROM lifecycle_demands")).toEqual([[requestId,f.user.id,orderedItem]]);
  expect(rows("SELECT id FROM operations WHERE kind='acquisition'")).toEqual([[run]]);
  expect(rows("SELECT event FROM lifecycle_events WHERE event LIKE 'admission:%'")).toHaveLength(1);

  async function finish() {
    // Simulate expiry of the retry delay following the interrupted write.
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
    const tick = operationDispatcher({...f.context,lifecycleReaders, downloadNetworkAvailable:async()=>true});
    for (let i=0;i<20;i++) {
      if (f.repo.operations.get(run)?.status==="done") return;
      expect(await tick()).toBe(true);
    }
    throw Error("Acquisition did not finish");
  }
  const owners = () => rows(`SELECT x.acquisition_id,t.native_id,p.release_id FROM lifecycle_acquisition_transfers x
    JOIN lifecycle_source_pairs p USING(acquisition_id,transfer_id) JOIN lifecycle_transfers t ON t.id=x.transfer_id
    JOIN lifecycle_transfer_custody c ON c.transfer_id=t.id
    WHERE t.registration_id IS NOT NULL AND p.release_id='offer:'||t.offer_key`);
  f.db.exec(`CREATE TEMP TRIGGER interrupt_binding AFTER INSERT ON lifecycle_source_pairs
    WHEN EXISTS (SELECT 1 FROM lifecycle_transfers WHERE id=NEW.transfer_id AND registration_id IS NOT NULL)
    BEGIN SELECT RAISE(FAIL,'interrupted transfer'); END`);
  await expect(finish()).rejects.toThrow("interrupted transfer");
  expect(f.db.inTransaction).toBe(false);
  await f.reopen();
  expect(app.count("accepted")).toBe(1);
  empty("lifecycle_acquisition_transfers", "lifecycle_acquisition_releases", "lifecycle_source_pairs",
    "lifecycle_transfer_custody", "lifecycle_versions", "lifecycle_publications");
  expect(rows("SELECT id FROM lifecycle_transfers WHERE registration_id IS NOT NULL")).toEqual([]);

  // Staging, sealing, activation and the activation receipt now share one
  // transaction. A failed activation must not leave a partially staged version.
  f.db.exec(`CREATE TEMP TRIGGER interrupt_promotion AFTER INSERT ON lifecycle_publications
    WHEN NEW.status='active'
    BEGIN SELECT RAISE(FAIL,'interrupted promotion'); END`);
  await expect(finish()).rejects.toThrow("interrupted promotion");
  expect(f.db.inTransaction).toBe(false);
  await f.reopen();
  const bound = owners();
  expect(bound).toEqual([[acquisition,sourceRow(f.root,recording).infoHash,expect.stringMatching(/^offer:/)]]);
  expect(app.count("accepted")).toBe(1);
  empty("lifecycle_versions","lifecycle_publications","lifecycle_version_files");
  const receipts = () => rows(`SELECT c.value->>'$.item',c.value->>'$.version'
    FROM lifecycle_engine_events e, json_each(e.decision,'$.changes') c WHERE c.value->>'$.kind'='activate'`);
  expect(receipts()).toEqual([]);
  expect(f.repo.operations.get(run)?.status).not.toBe("done");
  expect(rows("SELECT id,finished_at FROM lifecycle_acquisitions")).toEqual([[acquisition, null]]);

  await finish();
  await f.reopen();
  expect(f.repo.operations.get(run)?.status).toBe("done");
  const active=rows("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
  expect(active).toEqual([[orderedItem,expect.any(String)]]);
  expect(receipts()).toEqual(active);
  expect(owners()).toEqual(bound);
  expect(app.count("accepted")).toBe(1);
  expect(app.count("add-request")).toBe(1);
  expect(network).not.toHaveBeenCalled();
  expect(rows("PRAGMA foreign_key_check")).toEqual([]);
}

export async function preserveEdits() {
  await using f = await fixture();
  f.repo.identity.createSession(f.user.id, hashSessionToken("atomicity"), null, "browser");
  f.settings.auth.plex.ownerToken = "test-owner-token";
  f.settings.libraryRoot = join(f.root, "library");
  f.repo.settings.updateSettings(f.settings);
  const handler = createPodibleFetchHandler(f.repo.db, Date.now());
  using db = openDatabase(f.db.filename);
  const other = testStores(db);
  const editor = createPodibleFetchHandler(other.db, Date.now());
  const book = other.catalog.createBook({ title: "Concurrency", author: "Reader" });
  const key = "/works/OL123W";
  const fetching = Promise.withResolvers<void>();
  const parsing = Promise.withResolvers<void>();
  const resume = Promise.withResolvers<void>();
  const calls: string[] = [];
  using network = spyOn(globalThis, "fetch").mockImplementation((async input => {
    const { host, pathname } = new URL(String(input));
    calls.push(host + pathname);
    if (host === "plex.tv" && pathname === "/api/resources") return new Response(
      '<MediaContainer><Device name="Home" product="Plex Media Server" clientIdentifier="home" owned="1" provides="server"/></MediaContainer>');
    if (host === "openlibrary.org") {
      if (pathname === "/search.json") return Response.json({ docs: [{ key, first_publish_year: 1995 }] });
      if (pathname === key + ".json") return Response.json({ description: "Provider description", covers: [101] });
      if (pathname === key + "/editions.json") return Response.json({ entries: [] });
    }
    if (host === "covers.openlibrary.org") {
      if (pathname === "/b/id/101-L.jpg") {
        fetching.resolve();
        await resume.promise;
        return new Response("automatic cover");
      }
      if (pathname === "/b/id/202-L.jpg") return new Response("reader's choice");
    }
    throw Error("Unexpected provider request");
  }) as typeof fetch);
  expect((await rpc(handler, "adminWeb.plexServers", {})).result).toMatchObject({ source: "fresh" });
  const request = new Request("http://localhost/admin/plex/select", {
    method: "POST", headers: { cookie, "Content-Type": "application/x-www-form-urlencoded" }, body: "machineId=home",
  });
  const parse = request.formData.bind(request);
  using body = spyOn(request, "formData").mockImplementation(async () => {
    parsing.resolve();
    await resume.promise;
    return parse();
  });
  const selecting = handler(request);
  const hydrating = rpc(handler, "library.rehydrate", { bookId: book.id });
  const settings = other.settings.ensureSettings();
  settings.auth.plex.productName = "Concurrent editor";
  settings.feed.title = "Another feed";
  const series = [{ name: "Manual sequence", key: null, position: "3" }];
  try {
    await Promise.all([fetching.promise, parsing.promise]);
    expect(f.db.inTransaction).toBe(false);
    expect((await rpc(editor, "settings.update", { settings })).result).toEqual(settings);
    other.catalog.updateBookMetadata(book.id, {
      identifiers: { isbn: "123" }, language: "fra", series, wordCount: 456,
    });
    expect((await rpc(editor, "openlibrary.setCover", { bookId: book.id, coverId: 202 })).result)
      .toMatchObject({ cover: { coverId: 202 } });
    // Even a write of the same value would give hydration ownership of these columns.
    f.db.exec(`CREATE TEMP TRIGGER unrelated_columns BEFORE UPDATE OF word_count,language,series_json,cover_path ON books
      BEGIN SELECT RAISE(FAIL,'unrelated metadata write'); END`);
  } finally {
    resume.resolve();
  }
  const [selection, hydration] = await Promise.all([selecting, hydrating]);
  expect(selection.status).toBe(303);
  expect(selection.headers.get("location")).toBe("/settings?plex_notice=Selected%20server.");
  expect(hydration.result).toEqual({ attempted: 1, updatedBookIds: [book.id] });
  await f.reopen();
  settings.auth.plex.machineId = "home";
  expect(f.repo.settings.ensureSettings()).toEqual(settings);
  expect(f.repo.catalog.getBook(book.id)).toMatchObject({
    identifiers: { isbn: "123", openlibrary: key }, language: "fra", series, wordCount: 456,
    publishedAt: "1995-01-01T00:00:00.000Z", description: "Provider description",
  });
  expect(f.repo.catalog.getBookRow(book.id)?.openlibrary_metadata_version).toBe(CURRENT_OPENLIBRARY_METADATA_VERSION);
  const cover = f.repo.catalog.getBookRow(book.id)!.cover_path!;
  expect(await readFile(cover, "utf8")).toBe("reader's choice");
  expect(await readdir(dirname(cover))).toEqual([basename(cover)]);
  expect(calls).toEqual(["plex.tv/api/resources", "openlibrary.org/search.json",
    "openlibrary.org" + key + ".json", "openlibrary.org" + key + "/editions.json",
    "covers.openlibrary.org/b/id/101-L.jpg", "covers.openlibrary.org/b/id/202-L.jpg"]);
}
