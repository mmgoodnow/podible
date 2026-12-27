import { expect, spyOn } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { RequestView } from "../../src/application/tv";
import type { MovieRequestView } from "../../src/movies/contracts";
import { currentEffects } from "../../src/runtime/execution-effects";
import { LostLease } from "../../src/runtime/lease";
import { queuePeriodicJob } from "../../src/worker/periodic";
import { album, itemIds, offer, tracks, workId } from "../fixtures/album";
import { fixtureMovie } from "../fixtures/movie-services";
import { type Mixed, novel, pdf, withMixed } from "./application-mixed-host";

type Claim = { requestId: string; acquisitionId: string };
const film = { tmdbId: fixtureMovie.tmdbId };
const opening = tracks[0]!.id, encore = tracks[1]!.id;
const source = offer("original").transfer;

async function requestAll(f: Mixed) {
  const { first, second, repo } = f.app;
  const [book, { request: movie }, { request: tv }, disc] = await Promise.all([
    first<{ book: { id: number }; acquisition_ids: string[] }>("library.create", { openLibraryKey: novel.openLibraryKey }),
    first<{ request: MovieRequestView }>("movies.request", film),
    second<{ request: RequestView }>("tv.request", { tmdbId: 70, seasonNumbers: [1] }),
    first<Claim>("items.request", album),
  ]);
  const [{ request: joined }, single] = await Promise.all([
    second<{ request: MovieRequestView }>("movies.request", film),
    second<Claim>("items.request", { ...album, catalogId: "single" }),
  ]);
  expect(movie).toMatchObject({ state: "queued", available: false });
  expect(movie.acquisition?.id).toBeNumber();
  expect(joined.id).not.toBe(movie.id);
  expect(joined.acquisition!.id).toBe(movie.acquisition!.id);
  expect(single.requestId).not.toBe(disc.requestId);
  expect(disc.acquisitionId).toBeString();
  expect(single.acquisitionId).toBe(disc.acquisitionId);
  const episodes = repo.tv.requestedEpisodes(tv.requestId);
  expect(episodes.map(ep => ep.key)).toEqual(["tvdb:7001", "tvdb:7002", "tvdb:7003"]);
  expect(f.app.db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
  return { bookId: book.book.id, bookAcquisitions: book.acquisition_ids, movie, tv, disc, joined, single, episodes };
}
type Requests = Awaited<ReturnType<typeof requestAll>>;

function claims(f: Mixed) {
  return f.app.db.query(`SELECT item_id,user_id FROM lifecycle_demands
    WHERE withdrawn_at IS NULL ORDER BY item_id,user_id`).values();
}

function expectClaims(f: Mixed, r: Requests, withdrawn: boolean) {
  const one = f.first.id, two = f.second.id;
  const target = "movie:" + r.movie.targetId;
  expect(claims(f)).toEqual([
    ...(withdrawn ? [] : [[encore, one], [opening, one]]),
    [opening, two], ["audio:" + r.bookId, one], ["ebook:" + r.bookId, one],
    ...(withdrawn ? [] : [[target, one]]),
    [target, two], ...r.episodes.map(ep => ["tv:" + r.tv.targetId + ":" + ep.id, two]),
  ]);
}

async function denyForeign(f: Mixed, r: Requests) {
  const { first, second } = f.app;
  const before = claims(f);
  await expect(first("requests.get", { requestId: r.joined.id })).rejects.toThrow("Movie request not found");
  await expect(first("requests.withdraw", { requestId: r.joined.id })).rejects.toThrow("Movie request not found");
  await expect(first("tv.myRequest", { requestId: r.tv.requestId })).rejects.toThrow("TV request not found");
  await expect(first("items.withdraw", { requestId: r.single.requestId })).rejects.toThrow("Active request not found");
  expect(await first<{ requests: RequestView[] }>("tv.myRequests")).toEqual({ requests: [] });
  expect(await second("library.get", { bookId: r.bookId })).toMatchObject({
    requestedByMe: false, book: { addedByUserId: null, addedByUser: null },
  });
  expect(claims(f)).toEqual(before);
}

async function compete(f: Mixed, interrupt: boolean) {
  const { db, tick } = f.app;
  const jobs = [tick(), tick(), tick(), tick()];
  const running = db.query("SELECT kind FROM operations WHERE status='running' ORDER BY kind").values();
  const outcomes = await Promise.allSettled(jobs);
  expect(running).toEqual([["acquire"], ["item_lifecycle"], ["movie_acquire"], ["tv_acquire"]]);
  const errors = outcomes.flatMap(result => result.status === "rejected" ? [result.reason] : []);
  expect(errors).toEqual(interrupt ? [expect.any(LostLease)] : []);
}

async function finishTransfers(f: Mixed) {
  const { tick, repo } = f.app;
  for (let i = 0; i < 12; i++) {
    if (f.books.records.get(f.infoHash)?.snapshot.state === "downloading") f.completeBook();
    repo.operations.signalTransfers();
    if (!await tick()) return;
  }
  throw Error("Mixed work did not drain");
}

function checkSeed(f: Mixed) {
  const bytes = Buffer.alloc(4096, "original");
  expect(f.disc.records.get(source.id)).toMatchObject({
    ref: { nativeId: source.nativeId }, state: "seeding", seedOnly: true, complete: true,
  });
  expect(readFileSync(f.disc.downloads.get(source.nativeId)!)).toEqual(bytes);
  expect(readFileSync(f.disc.disc("original").path)).toEqual(bytes);
  expect(f.disc.rpc.sends).toEqual([]);
  expect(f.disc.removals).toEqual([]);
}

async function checkBook(f: Mixed, r: Requests) {
  const { first, repo } = f.app;
  const asset = repo.assets.editions(r.bookId).ebook!;
  const detail = await first<{ book: { playback: { ebook: { downloadUrl: string } } } }>("library.get", { bookId: r.bookId });
  expect(detail).toMatchObject({
    requestedByMe: true, book: { title: novel.title, playback: { ebook: { sizeBytes: pdf.length, mimeType: "application/pdf" } } },
  });
  const download = await f.app.handler(new Request(detail.book.playback.ebook.downloadUrl, {
    headers: { authorization: "Bearer " + f.first.token },
  }));
  expect(download.status).toBe(200);
  expect(Buffer.from(await download.arrayBuffer())).toEqual(pdf);
  expect(asset.published).toBe(true);
  expect(readFileSync(f.books.records.get(f.infoHash)!.files[0]!.path)).toEqual(pdf);
  expect(f.books.adds).toEqual([f.infoHash]);
  expect(f.books.resumes).toEqual([f.infoHash]);
  expect(f.books.controls).toEqual([]);
  for (const id of r.bookAcquisitions) expect(f.app.acquisition(id).status).toBe("done");
}

async function checkVideo(f: Mixed, r: Requests, withdrawn: boolean) {
  const { first, second } = f.app;
  expect(await second("requests.list")).toMatchObject({
    requests: [{ id: r.joined.id, state: "available", available: true, movie: film }],
  });
  expect(await first("requests.get", { requestId: r.movie.id })).toMatchObject({
    request: { id: r.movie.id, state: withdrawn ? "withdrawn" : "available" },
  });
  expect(await second("tv.myRequest", { requestId: r.tv.requestId })).toMatchObject({
    request: { requestId: r.tv.requestId, withdrawn: false, progress: {
      episodeStates: r.episodes.map(({ id }, i) => ({ id, state: i === 0 ? "ready" : "upcoming" })),
    } },
  });
  for (const video of [f.tv, f.movie]) {
    expect(video.stats).toMatchObject({ searches: 1, snatches: 1, scans: 1, removals: 0, quiesces: 0, rechecks: 0 });
    const [download] = video.downloads.values();
    const [file] = await video.services.client.files(download!.ref);
    expect(readFileSync(file!.path, "utf8")).toBe("synthetic movie bytes " + (video === f.tv ? "premiere" : "feature"));
  }
  expect(f.tv.sourceAdds).toBe(1);
}

async function checkResults(f: Mixed, r: Requests, withdrawn: boolean) {
  const { db, first, second } = f.app;
  expectClaims(f, r, withdrawn);
  await denyForeign(f, r);
  await checkBook(f, r);
  await checkVideo(f, r, withdrawn);
  const active = db.query(`SELECT p.item_id,t.native_id FROM lifecycle_publications p
    LEFT JOIN lifecycle_version_origins o USING(version_id) LEFT JOIN lifecycle_transfers t ON t.id=o.transfer_id
    WHERE p.status='active' ORDER BY p.item_id`).values();
  const visible = withdrawn ? [opening] : itemIds;
  expect(active).toEqual([
    ...visible.map(id => [id, source.nativeId]),
    ["ebook:" + r.bookId, f.infoHash!],
    ["movie:" + r.movie.targetId, f.film.infoHash!],
    ["tv:" + r.tv.targetId + ":" + r.episodes[0]!.id, f.episode.infoHash!],
  ]);
  const { family } = album;
  const rows = tracks.filter(track => visible.includes(track.id)).map(track => ({
    itemId: track.id, workId, ready: true, files: [1],
  }));
  expect(await first("library.list", { family })).toMatchObject({
    catalog: rows.map(row => ({ ...row, requestedByMe: !withdrawn, requestIds: withdrawn ? [] : [r.disc.requestId] })),
  });
  expect(await second("library.get", { family, workId })).toMatchObject({
    catalog: rows.map(row => ({ ...row, requestedByMe: row.itemId === opening,
      requestIds: row.itemId === opening ? [r.single.requestId] : [] })),
  });
  expect(f.disc.registrations).toEqual(["original"]);
  expect([...f.disc.published.values()]).toEqual([rows.map(({ itemId }) => ({ itemId, files: [f.disc.disc("original")] }))]);
  checkSeed(f);
}

export async function serveMixed() {
  await withMixed(async f => {
    const r = await requestAll(f);
    await denyForeign(f, r);
    await compete(f, false);
    await finishTransfers(f);
    await checkResults(f, r, false);
  });
}

async function interruptPublication(f: Mixed, r: Requests) {
  const { publisher } = f.disc.clients;
  const { publish } = publisher;
  const { db, acquisition } = f.app;
  const run = acquisition(r.disc.acquisitionId).id;
  publisher.publish = async (version, rows) => {
    await publish(version, rows);
    expect(currentEffects()?.runId).toBe(run);
    expect(db.inTransaction).toBe(false);
    // The external write has landed. Fence both the receipt and the dispatcher's retry.
    expect(db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [run]).changes).toBe(1);
    throw Error("Lost publication reply");
  };
  await compete(f, true);
  publisher.publish = publish;
  const saved = acquisition(r.disc.acquisitionId);
  expect(saved).toMatchObject({ status: "running", stage: "run", failures: 0 });
  expect(saved.lease).toBeString();
  await f.restart();
  expect(f.app.acquisition(r.disc.acquisitionId)).toEqual(saved);
  const intent = f.app.db.query<{version:string},[string]>(`
    SELECT effect.value->>'$.action.version' AS version
    FROM lifecycle_engine_events e, json_each(e.decision,'$.effects') effect
    WHERE e.acquisition_id=? AND effect.value->>'$.action.kind'='publish'
    ORDER BY e.turn DESC LIMIT 1`).get(r.disc.acquisitionId);
  if (!intent) throw Error("Missing publication decision after lost reply");
  return intent.version;
}

async function cleanupDuringWithdrawal(f: Mixed, r: Requests) {
  const { repo, tick, first, operation } = f.app;
  const cleanup = queuePeriodicJob(repo.jobs, { type: "retention_cleanup", idempotencyKey: "retention-pressure:1" });
  f.pressure.onFirstRead = async () => {
    expect(currentEffects()?.jobId).toBe(cleanup.id);
    expect(operation(cleanup.id).status).toBe("running");
    await first("requests.withdraw", { requestId: r.movie.id });
  };
  expect(await tick()).toBe(true);
  expect(operation(cleanup.id).status).toBe("done");
  expect(f.pressure.disks).toEqual(expect.arrayContaining([
    join(f.root, "item-content"), join(f.root, "books", ".podible", "content"),
    join(f.root, "movies", "objects"), join(f.root, "tv", "objects"),
  ]));
  expect(repo.retention.removals.forJob(cleanup.id)).toEqual([]);
  expectClaims(f, r, true);
  checkSeed(f);
}

export async function restartMixed() {
  await withMixed(async f => {
    const r = await requestAll(f);
    const version = await interruptPublication(f, r);
    const { first, tick, db, acquisition } = f.app;
    const { publisher } = f.disc.clients;
    const publications = () => db.query("SELECT item_id,status FROM lifecycle_publications WHERE version_id=? ORDER BY item_id").values(version);
    const staged = itemIds.map(id => [id, "staged"]);
    const accepted = [opening, encore].map(itemId => ({ itemId, files: [f.disc.disc("original")] }));
    expect(publications()).toEqual(staged);
    expect(f.disc.published.get(version)).toEqual(accepted);
    checkSeed(f);
    await denyForeign(f, r);
    await first("items.withdraw", { requestId: r.disc.requestId });
    using retract = spyOn(publisher, "retract");
    using verify = spyOn(publisher, "verify");
    const { submitted } = publisher;
    using receipts = spyOn(publisher, "submitted").mockRejectedValueOnce(Error("Publisher unavailable"))
      .mockImplementationOnce(async (id, items) => {
        expect(retract).not.toHaveBeenCalled();
        expect(f.disc.published.get(id)).toEqual(accepted);
        return submitted(id, items);
      });
    await expect(tick()).rejects.toThrow("Publisher unavailable");
    expect(receipts.mock.calls).toEqual([[version, [opening, encore]]]);
    expect(publications()).toEqual(staged);
    expect(await first("library.list", { family: album.family })).toMatchObject({ catalog: [] });
    expect(await first("requests.list", { family: album.family })).toMatchObject({ catalog: [] });
    expect(await f.app.second("requests.list", { family: album.family })).toMatchObject({
      catalog: [{ itemId: opening, requestIds: [r.single.requestId], ready: false, files: [] }],
    });
    expect(retract).not.toHaveBeenCalled();
    const pending = acquisition(r.disc.acquisitionId);
    expect(pending).toMatchObject({ stage: "run", failures: 1 });
    // Keep the retry clock parked until the other families and pressure pass finish.
    db.run("UPDATE operations SET due_ms=? WHERE id=?", [Number.MAX_SAFE_INTEGER, pending.id]);
    await finishTransfers(f);
    await cleanupDuringWithdrawal(f, r);
    expect(publications()).toEqual(staged);
    expect(retract).not.toHaveBeenCalled();
    expect(verify).not.toHaveBeenCalled();
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [pending.id]);
    expect(await tick()).toBe(true);
    expect(acquisition(r.disc.acquisitionId)).toMatchObject({ id: pending.id, status: "done" });
    expect(publications()).toEqual([[opening, "active"]]);
    expect(receipts.mock.calls[1]).toEqual([version, [opening, encore]]);
    expect(retract.mock.calls).toEqual([[version, [encore]]]);
    expect(verify.mock.calls).toEqual([[version, [accepted[0]!]]]);
    expect(await tick()).toBe(false);
    await f.restart();
    await checkResults(f, r, true);
  });
}
