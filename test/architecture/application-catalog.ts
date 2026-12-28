import { expect, spyOn } from "bun:test";
import { readFileSync } from "node:fs";
import type { output } from "zod";
import { createPodibleFetchHandler } from "../../src/http";
import type { catalogPage } from "../../src/rpc/library-router";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { album, tracks, workId } from "../fixtures/album";
import { fixtureMovie } from "../fixtures/movie-services";
import { type Mixed, novel, pdf, withMixed } from "./application-mixed-host";

type Claim = { requestId: string; jobId: number };
type Page = output<typeof catalogPage>;
const family = album.family;
const detail = { family, workId };

async function publish(f: Mixed) {
  const { first, repo, tick } = f.app;
  const { book: { id: bookId } } = await first<{ book: { id: number } }>("library.create", { openLibraryKey: novel.openLibraryKey });
  const { request: movie } = await first<{ request: { id: number; targetId: number } }>("movies.request", { tmdbId: fixtureMovie.tmdbId });
  const { request: tv } = await first<{ request: { requestId: number; targetId: number } }>("tv.request", { tmdbId: 70, seasonNumbers: [1] });
  const disc = await first<Claim>("items.request", album);
  using dispatch = spyOn(workerInvoker, "invoke");
  for (let turn = 0; turn < 24; turn++) {
    if (f.books.records.get(f.infoHash)?.snapshot.state === "downloading") f.completeBook();
    repo.operations.signalTransfers();
    if (!await tick()) break;
  }
  expect(dispatch.mock.calls.map(([kind]) => kind)).toEqual(expect.arrayContaining([
    "acquire", "movie_acquire", "tv_acquire", "item_lifecycle",
  ]));
  expect(repo.jobs.getJobStatus(disc.jobId)).toBe("succeeded");
  expect(f.disc.registrations).toEqual(["original"]);
  return { bookId, movie, tv, disc };
}

export async function readFamilies() {
  await withMixed(async f => {
    const { bookId, movie, tv, disc } = await publish(f);
    const { db, first, second, repo } = f.app;
    const single = await second<Claim>("items.request", { ...album, catalogId: "single" });
    expect(single.jobId).toBeNull();
    const shared = f.disc.disc("original");
    expect(readFileSync(shared.path)).toEqual(Buffer.alloc(4096, "original"));
    expect(db.query(`SELECT p.item_id,f.file_id FROM lifecycle_publications p
      JOIN lifecycle_version_files f USING(version_id,item_id)
      JOIN lifecycle_items i ON i.id=p.item_id WHERE i.work_id=? AND p.status='active' ORDER BY p.item_id`)
      .values(workId)).toEqual(tracks.map(t => [t.id, shared.id]).reverse());

    const page = await first("library.list");
    expect(page).toMatchObject({ items: [{ id: bookId, title: novel.title, ebookStatus: "imported",
      playback: { ebook: { sizeBytes: pdf.length } } }] });
    expect((await first<{ library: unknown }>("library.bootstrap")).library).toEqual(page);
    const book = await first("library.get", { bookId });
    expect(book).toMatchObject({ requestedByMe: true, releases: [{ url: "", provider_guid: null, error: null }] });
    expect(await second("library.get", { bookId })).toMatchObject({
      requestedByMe: false, book: { addedByUserId: null, addedByUser: null, ebookStatus: "imported" },
    });
    expect(await first("requests.list")).toMatchObject({ requests: [{ id: movie.id, available: true, state: "available" }] });
    expect(await second<{ requests: unknown[] }>("requests.list")).toEqual({ requests: [] });
    expect(await first("requests.get", { requestId: movie.id })).toMatchObject({ request: { available: true } });

    const [episode] = repo.tv.requestedEpisodeIds(tv.requestId);
    using reads = spyOn(rpcInvoker, "invoke");
    for (const [key, title, itemId] of [
      ["book", novel.title, "ebook:" + bookId], ["movie", fixtureMovie.title, "movie:" + movie.targetId],
      ["tv", "A Work", "tv:" + tv.targetId + ":" + episode], [family, "Live Set", tracks[0]!.id],
    ] as const) {
      const params = { family: key };
      const list = await first<Page>("library.list", params);
      const row = list.catalog[0]!;
      expect(row).toMatchObject({ itemId, title, ready: true, requestedByMe: true, files: [1] });
      expect(list.catalog.map(item => item.itemId)).toEqual(key === family ? tracks.map(t => t.id) : [itemId]);
      expect(await first<Page>("library.get", { ...params, workId: row.workId, itemId })).toEqual({ ...params, catalog: [row] });
      const mine = await first<Page>("requests.list", params);
      expect(mine.catalog.filter(entry => entry.ready)).toEqual(list.catalog);
      expect(mine.catalog.every(item => item.requestedByMe && item.requestIds.length > 0)).toBe(true);
      expect(await second("library.list", params)).toMatchObject({ catalog: list.catalog.map((item, i) => ({
        ...item, requestedByMe: key === family && i === 0, requestIds: key === family && i === 0 ? [single.requestId] : [],
      })) });
      if (key !== family) expect(await second<Page & { requests: [] }>("requests.list", params))
        .toEqual({ ...params, catalog: [], requests: [] });
    }
    const ordered = tracks.map(({ id }, position) => ({
      workId, itemId: id, position, title: "Live Set", itemTitle: ["Opening", "Encore"][position]!,
      ready: true, files: [1], requestedByMe: true, requestIds: [disc.requestId],
    }));
    expect(await first<Page>("library.get", detail)).toEqual({ family, catalog: ordered });
    expect(await second<Page & { requests: [] }>("requests.list", { family })).toEqual({
      requests: [], family, catalog: [{ ...ordered[0]!, requestIds: [single.requestId] }],
    });
    for (const [, , grants] of reads.mock.calls) expect(Object.keys(grants as object)).toEqual(["catalog"]);
    expect(f.disc.registrations).toEqual(["original"]);
  });
}

export async function denyUnavailable() {
  await withMixed(async f => {
    const { bookId, disc } = await publish(f);
    const { db, first, second, repo } = f.app;
    const unknown = { ...detail, itemId: workId + ":unknown" };
    using display = spyOn(f.disc.policy.sources, "display");
    using lookup = spyOn(f.disc.policy.sources, "lookup");
    using search = spyOn(f.disc.clients.indexer, "search");
    await expect(first("library.get", unknown)).rejects.toThrow("not_found");
    await expect(first("library.get", { ...detail, bookId })).rejects.toThrow("-32602");
    await expect(first("requests.list", { family, userId: f.second.id })).rejects.toThrow("-32602");
    await expect(first("library.list", { family: "unknown" })).rejects.toThrow("not_found");
    expect(display).not.toHaveBeenCalled();

    // The ordinary host starts on this same populated database. Even a
    // genuine request ID and a runnable upgrade cannot reactivate a catalog.
    const { jobId } = await first<Claim>("items.upgrade", { requestId: disc.requestId });
    const ordinary = createPodibleFetchHandler(db, Date.now());
    const state = () => ({
      requests: db.query("SELECT * FROM lifecycle_demands ORDER BY item_id,id").values(),
      operations: db.query("SELECT id,kind,input_json FROM operations ORDER BY id").values(), upgrade: f.app.operation(jobId),
      publications: db.query("SELECT * FROM lifecycle_publications ORDER BY item_id").values(),
    });
    const before = state();
    for (const [method, params] of [
      ["library.list", { family }], ["library.get", detail], ["requests.list", { family }],
      ["items.request", album], ["items.withdraw", { requestId: disc.requestId }],
    ] as const) {
      const response = await ordinary(new Request("https://podible.invalid/rpc", {
        method: "POST", headers: { authorization: "Bearer " + f.first.token, "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
      }));
      const body = await response.json();
      expect(body).toMatchObject({ error: { code: -32000, message: method.startsWith("items.")
        ? "Unsupported or ambiguous media family" : "Library item not found" } });
      expect(body).not.toHaveProperty("result");
      expect(JSON.stringify(body)).not.toContain("Live Set");
    }
    using dispatch = spyOn(workerInvoker, "invoke");
    expect(() => operationDispatcher({ db, getSettings: () => repo.settings.ensureSettings() })).toThrow("Unsupported or ambiguous media family");
    expect(dispatch).not.toHaveBeenCalled();
    expect(repo.jobs.getJobStatus(jobId)).toBe("queued");
    expect(state()).toEqual(before);
    expect(display).not.toHaveBeenCalled();
    expect(lookup).not.toHaveBeenCalled();
    expect(search).not.toHaveBeenCalled();

    // A missing shared file invalidates both items, not unrelated works.
    expect(db.run("DELETE FROM lifecycle_version_files WHERE file_id=?", [f.disc.disc("original").id]).changes).toBe(2);
    expect(await first<Page>("library.list", { family })).toMatchObject({ catalog: [] });
    expect(await first("library.get", detail)).toMatchObject({
      catalog: tracks.map(track => ({ itemId: track.id, ready: false, files: [], requestIds: [disc.requestId] })),
    });
    expect(await first("requests.list")).toMatchObject({ requests: [{ available: true }] });
    // A lost seal alone also removes readiness, including legacy playback.
    db.run("UPDATE lifecycle_versions SET file_manifest=NULL");
    for (const name of ["book", "movie", "tv", family]) {
      expect(await first<Page & { items: [] }>("library.list", { family: name })).toEqual({ family: name, items: [], catalog: [] });
      const mine = await first<Page>("requests.list", { family: name });
      expect(mine.catalog[0]).toMatchObject({ requestedByMe: true, ready: false, files: [] });
      expect(mine.catalog.some(entry => entry.ready)).toBe(false);
    }
    await expect(second("library.get", detail)).rejects.toThrow("not_found");
    expect(await first("library.get", { bookId })).toMatchObject({ book: { ebookStatus: "wanted", playback: { ebook: null } } });
    expect(await first("requests.list")).toMatchObject({ requests: [{ available: false }] });
    expect(state()).toEqual(before);
    expect(f.disc.registrations).toEqual(["original"]);
  });
}
