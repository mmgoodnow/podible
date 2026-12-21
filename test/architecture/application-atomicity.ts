import { expect, spyOn } from "bun:test";
import { readFile, readdir } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { CURRENT_OPENLIBRARY_METADATA_VERSION } from "../../src/library/hydration";
import { testStores } from "../fixtures/stores";
import { album, albumClients, itemIds, offer } from "../fixtures/album";
import { fixture } from "../fixtures/pressure";
import { dispatchUntil } from "./upgrade";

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
  const disc = albumClients(f.root);
  const services = { itemServices: disc.services };
  const request = () => rpc<{ requestId: string; jobId: number }>(
    createPodibleFetchHandler(f.repo.db, Date.now(), null, {families: disc.families}), "items.request", album);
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
      AND EXISTS (SELECT 1 FROM jobs j JOIN job_executions x ON x.job_id=j.id JOIN operations o ON o.id=x.run_id
        WHERE j.type='item_lifecycle' AND j.acquisition_id IS NOT NULL)
    BEGIN SELECT admission_fault(); SELECT RAISE(FAIL,'interrupted admission'); END`);
  expect((await request()).error?.code).toBe(-32000);
  expect(interrupted).toBe(1);
  expect(f.db.inTransaction).toBe(false);
  await f.reopen();
  empty("lifecycle_requests", "lifecycle_request_items", "lifecycle_works", "lifecycle_acquisitions",
    "lifecycle_events", "jobs", "job_executions", "operations");
  expect(disc.registrations).toEqual([]);
  const { requestId, jobId } = (await request()).result!;
  await f.reopen();
  const run = f.repo.jobs.getJobExecution(jobId)!.run_id;
  const acquisition = f.db.query<{ id: string }, [number]>(
    "SELECT acquisition_id AS id FROM jobs WHERE id=? AND acquisition_id IS NOT NULL").get(jobId)!.id;
  expect(rows("SELECT id,user_id,item_id FROM lifecycle_demands ORDER BY item_id"))
    .toEqual(itemIds.map(id => [requestId, f.user.id, id]));
  expect(rows("SELECT job_id,run_id FROM job_executions")).toEqual([[jobId, run]]);
  expect(rows("SELECT event FROM lifecycle_events WHERE event LIKE 'admission:%'")).toHaveLength(1);
  const finish = () => dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(jobId) === "succeeded");

  f.db.exec(`CREATE TEMP TRIGGER interrupt_binding AFTER INSERT ON lifecycle_source_pairs
    WHEN EXISTS (SELECT 1 FROM lifecycle_transfers WHERE id=NEW.transfer_id AND registration_id IS NOT NULL)
    BEGIN SELECT RAISE(FAIL,'interrupted transfer'); END`);
  await expect(finish()).rejects.toThrow("interrupted transfer");
  expect(f.db.inTransaction).toBe(false);
  await f.reopen();
  const { transfer, release } = offer("original");
  const holds = () => f.repo.registrations.state({ clientId: transfer.clientId, infoHash: transfer.nativeId }).users;
  expect(disc.registrations).toEqual(["original"]);
  expect(disc.published.size).toBe(0);
  // The pre-add reservation must survive; it is not a committed binding.
  expect(holds().map(hold => hold.operationId)).toEqual([acquisition]);
  expect(rows("SELECT id,registration_id,location_json,consumer_manifest FROM lifecycle_transfers"))
    .toEqual([[transfer.id, null, null, "[]"]]);
  empty("lifecycle_acquisition_transfers", "lifecycle_acquisition_releases", "lifecycle_source_pairs", "lifecycle_versions");
  const owners = () => rows(`SELECT x.acquisition_id,x.transfer_id,p.release_id FROM lifecycle_acquisition_transfers x
    JOIN lifecycle_source_pairs p USING(acquisition_id,transfer_id) JOIN lifecycle_transfers t ON t.id=x.transfer_id
    WHERE t.registration_id IS NOT NULL AND t.offer_key=p.release_id`);

  f.db.exec(`CREATE TEMP TRIGGER interrupt_promotion AFTER UPDATE OF status ON operations
    WHEN NEW.kind='item_lifecycle' AND NEW.status='done'
      AND EXISTS (SELECT 1 FROM lifecycle_publications WHERE status='active')
      AND EXISTS (SELECT 1 FROM lifecycle_events WHERE event='activated')
    BEGIN SELECT RAISE(FAIL,'interrupted promotion'); END`);
  await expect(finish()).rejects.toThrow("interrupted promotion");
  expect(f.db.inTransaction).toBe(false);
  await f.reopen();
  expect(holds()).toEqual([]);
  expect(owners()).toEqual([[acquisition, transfer.id, release.id]]);
  expect(disc.published.size).toBe(1);
  const [version, coverage] = [...disc.published][0]!;
  expect(coverage.map(row => row.itemId).sort()).toEqual(itemIds);
  const publications = () => rows("SELECT item_id,version_id,status FROM lifecycle_publications ORDER BY item_id");
  const receipts = () => rows("SELECT item_id,reference FROM lifecycle_events WHERE event='activated' ORDER BY item_id");
  expect(publications()).toEqual(itemIds.map(id => [id, version, "staged"]));
  expect(rows("SELECT version_id,publisher_id FROM lifecycle_publication_intents")).toEqual([[version, acquisition]]);
  expect(receipts()).toEqual([]);
  expect(f.repo.operations.get(run)?.status).not.toBe("done");
  expect(rows("SELECT id,finished_at FROM lifecycle_acquisitions")).toEqual([[acquisition, null]]);

  await finish();
  await f.reopen();
  expect(f.repo.operations.get(run)?.status).toBe("done");
  expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
  expect(publications()).toEqual(itemIds.map(id => [id, version, "active"]));
  expect(receipts()).toEqual(itemIds.map(id => [id, version]));
  empty("lifecycle_publication_intents");
  expect(owners()).toEqual([[acquisition, transfer.id, release.id]]);
  expect(disc.registrations).toEqual(["original"]);
  expect(disc.published.size).toBe(1);
  expect(disc.removals).toEqual([]);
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
