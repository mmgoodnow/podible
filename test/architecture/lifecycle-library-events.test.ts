import { arrival as readArrival } from "../../src/runtime/persistence/engine-intake";
import { expect, setSystemTime, spyOn, test } from "bun:test";
import { readFile, readlink, realpath, unlink, writeFile } from "node:fs/promises";
import { join, relative } from "node:path";
import type { Decision, Event, Facts } from "@podible/engine/values/engine";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { operations } from "../../src/runtime/persistence/operations";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { alternateEncoding, calls, completeTransfer, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";
import { stoppedCopy, worker } from "./lifecycle-probes";

const film = (title: string, file = "video.mkv"): Offering => ({
  media: "movie", title, path: title + ".mkv", file, visible: false,
});
const initial = { ...film("A Fixture Film 2024 WEB 720p", "small.mkv"), visible: true };
const unknown = film("A Related Film 2024 1080p");
const episode: Offering = { ...film("A Work S02E01 1080p"), media: "tv" };
const upgrade = { ...film("A Fixture Film 2024 1080p WEB-DL"), incomplete: true };

type Row = { id: number; acquisition_id: string | null; event_id: string;
  state: string | null; event: string; decision: string };
type Read = { work: string; revision: string; listings: string[] };

test("A movie survives a lost add reply and reaches playback with acquisition jobs forbidden", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  await using f = await fixture();
  const { root, db, settings } = f;
  const app = await scenario(f, "movie-no-job");
  const opened = Date.now() + 1_000;
  const external = (kind: string) => calls(root).filter(row => row.kind === kind);
  const film = { tmdbId: fixtureMovie.tmdbId };

  // The triggers live in the on-disk database and therefore guard every
  // process, including the two workers that take over after the crash.
  db.exec(`
    CREATE TRIGGER no_acquisition_job BEFORE INSERT ON operations
      WHEN NEW.kind IN ('acquire','movie_acquire','tv_acquire','item_lifecycle')
      BEGIN SELECT RAISE(ABORT, 'This movie must be acquired without a job'); END;
    CREATE TRIGGER require_admission BEFORE INSERT ON lifecycle_acquisitions
      WHEN NOT EXISTS (SELECT 1 FROM engine_trace e, json_each(e.decision,'$.changes') c
        WHERE e.event->>'$.kind'='reserve-items' AND c.value->>'$.kind'='admit')
      BEGIN SELECT RAISE(ABORT, 'No committed admission for this acquisition'); END;
  `);
  const emptyJobs = () => {
    expect(app.sql("SELECT name FROM sqlite_schema WHERE name IN ('jobs','job_executions','job_commands')")).toEqual([]);
    expect(app.sql("SELECT id FROM operations WHERE kind IN ('acquire','movie_acquire','tv_acquire','item_lifecycle')")).toEqual([]);
  };
  emptyJobs();
  const { request } = await app.rpc("movies.request", film);
  const available = async () => (await app.rpc("requests.get", { requestId: request.id })).request.available;
  const owners = () => app.sql("SELECT id,status FROM lifecycle_acquisitions");
  expect(owners()).toHaveLength(1);
  const id = String(owners()[0]![0]);
  expect(owners()).toEqual([[id, "open"]]);
  const run = "acquisition:" + id;
  const ops = operations(db);
  expect(ops.get(run)).toMatchObject({ kind: "acquisition", status: "ready" });
  expect(app.sql("SELECT acquisition_id,item_id FROM lifecycle_acquisition_items WHERE reserved=1"))
    .toEqual([[id, expect.stringMatching(/^movie:/)]]);
  const history = () => app.sql(`SELECT acquisition_id,turn,event_id,decision->>'$.effects[0].action.kind'
    FROM engine_trace WHERE acquisition_id IS NOT NULL ORDER BY turn`);
  expect(await available()).toBe(false);
  expect(await worker(root, "crash", opened)).toBe("SIGKILL");
  const accepted = external("accepted");
  expect(accepted).toHaveLength(1);
  const claim = ops.get(run);
  if (!claim?.lease) throw Error("The crashed movie worker did not own an operation");
  const stale = { ...claim, lease: claim.lease };
  const pending = history();
  expect(pending.at(-1)?.[3]).toBe("add");
  expect(pending.every(([owner, turn], index) => owner === id && index === turn)).toBe(true);
  expect(app.active()).toEqual([]);
  expect(await available()).toBe(false);
  emptyJobs();

  // A rival worker cannot settle a still-owned attempt, even after the
  // external service recorded the add. After expiry it must reconcile first.
  await worker(root, "finish", stale.due_ms - 1);
  expect(history()).toEqual(pending);
  expect(external("inspect-client")).toEqual([]);
  expect(app.count("add-request")).toBe(1);
  await worker(root, "finish", stale.due_ms + 1);
  const settled = history();
  expect(settled.slice(0, pending.length)).toEqual(pending);
  expect(settled[pending.length]?.[3]).toBe("reconcile");
  expect(settled.every(([owner, turn], index) => owner === id && index === turn)).toBe(true);
  expect(external("inspect-client").map(c => c.subject)).toEqual([accepted[0]!.subject]);
  expect(external("inspect-client")[0]!.pid).not.toBe(accepted[0]!.pid);
  expect(ops.get(run)).toMatchObject({ kind: "acquisition", status: "done", lease: null });
  let projected = false;
  expect(() => ops.advance(stale, () => { projected = true; return { to: "done" }; })).toThrow(/lease/i);
  expect(projected).toBe(false);
  expect(owners()).toEqual([[id, "finished"]]);
  expect(app.sql("SELECT native_id FROM lifecycle_transfers")).toEqual([[accepted[0]!.subject]]);
  expect(app.sql("SELECT publisher_id FROM lifecycle_publications WHERE status='active'")).toEqual([[id]]);
  expect(await available()).toBe(true);
  expect((await app.rpc("movies.get", film)).availableCopies.map((c: { width: number }) => c.width)).toEqual([1920]);
  const { managedRoot, plexViewPath } = settings.movies;
  const served = external("plex").at(-1)!.subject;
  const link = join(managedRoot, "views/plex/movies", relative(plexViewPath, served));
  expect(await readFile(link)).toEqual(await readFile(join(root, "video.mkv")));
  await worker(root, "finish", stale.due_ms + 10_000);
  expect(history()).toEqual(settled);
  expect(app.count("search")).toBe(1);
  expect(app.count("file-list")).toBe(1);
  expect(app.count("add-request")).toBe(1);
  expect(app.notices()).toBe(1);
  emptyJobs();
  expect(offline).not.toHaveBeenCalled();
  const replay = await app.save({ acquisition: id, accepted, served });
  expect(replay.journals).toMatchObject([{ acquisitionId: id, adds: 1, replayed: settled.length, phase: "satisfied" }]);
}, 30_000);

test("one RSS page records every arrival and acts promptly before a job exists", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  await using f = await fixture();
  const { root, db, settings } = f;
  const app = await scenario(f, "library-events");
  await writeFile(join(root, "trace-readings"), "enabled");
  const start = Date.now() + 1000;
  const at = (ms: number) => setSystemTime(start + ms);
  const client = (kind: string) => calls(root).filter(c => c.kind === kind);
  const accepted = () => client("accepted").map(c => c.subject);
  const keys = (row: Offering, source: string) => releaseOfferFromResult(sourceRow(root, row, source)).key;
  const hash = (row: Offering) => sourceRow(root, row).infoHash!;
  const reads = (): Read[] => client("read-listings").map(c => JSON.parse(c.subject));
  const bookings = () => app.sql("SELECT id,reason,status FROM lifecycle_acquisitions ORDER BY id");
  const active = () => app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id");
  const history = () => db.query<Row, []>(`SELECT id,acquisition_id,event_id,state,event,decision
    FROM engine_trace ORDER BY id`).all().map(row => ({
      ...row, state: row.state ? JSON.parse(row.state) as Facts : null,
      event: JSON.parse(row.event) as Event, decision: JSON.parse(row.decision) as Decision,
    }));
  const run = async (mode = "finish") => {
    const signal = await worker(root, mode, Date.now());
    expect(signal === "SIGKILL").toBe(mode === "crash");
  };
  const movieView = () => {
    const { managedRoot, plexViewPath } = settings.movies;
    const latest = client("plex").filter(c => c.subject.startsWith(plexViewPath + "/")).at(-1)!;
    return join(managedRoot, "views/plex/movies", relative(plexViewPath, latest.subject));
  };
  const movie = async () => (await app.rpc("movies.get", { tmdbId: fixtureMovie.tmdbId })).availableCopies;
  const tie = alternateEncoding(root, film("A Fixture Film 2024 WEB-DL 720p", "small.mkv"));
  const otherTie = film("A Fixture Film 2024 720p WEB-DL", tie.file);
  const neighbor = alternateEncoding(root, film("A Fixture Film 2024 WEB 1080p"));
  const rows = [unknown, tie, episode];
  try {
    at(0);
    await app.present([initial, ...rows, otherTie, upgrade, neighbor]);
    await app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
    await run("baseline");
    const originalLink = movieView();
    const originalBytes = await readFile(join(root, "small.mkv"));
    const original = active()[0]!;
    await app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [2] });
    await run();
    expect(accepted()).toEqual([hash(initial)]);
    expect((await movie())[0].width).toBe(1280);
    const before = bookings();
    const originalSearches = app.count("search");

    // A single source returns one mixed page. A different source is held
    // open, with no advancement of the scheduler clock until acceptance.
    at(1000);
    await presentFeed(root, "tv", rows, "Mixed", true);
    await app.rpc("indexerFeeds.sync", {});
    const listingKeys = rows.map(row => keys(row, "Mixed"));
    let arrivalId: string;
    const pending = run("feed-gate");
    const inbox = () => app.sql("SELECT payload_json->>'$.title' FROM release_inbox ORDER BY id").flat();
    try {
      const deadline = performance.now() + 8_000;
      while ((!app.count("indexer-blocked") || inbox().length < 3) && performance.now() < deadline) await Bun.sleep(10);
      expect(app.count("indexer-blocked")).toBe(1);
      expect(inbox(), "Every inbox row must reach the reducer").toEqual(rows.map(r => r.title));
      expect(bookings()).toEqual(before);
      // Intake has already committed. It survives rollback of the first
      // decision and a restart must use the same input identity.
      const pages = db.query<{ids:string;owner:string|null},[]>(`
        SELECT input_json->'$.releaseIds' AS ids, input_json->>'$.acquisitionId' AS owner
        FROM operations WHERE kind IN ('movie_feed_match','tv_feed_match','book_feed_match')`).all();
      expect(pages, "Every inbox row must reach the reducer").toHaveLength(1);
      const waiting = pages[0]!;
      expect(waiting.owner, "An arrival has no acquisition job").toBeNull();
      const {input}=readArrival(db,JSON.parse(waiting.ids));
      arrivalId=input.id;
      expect(db.query("SELECT 1 FROM lifecycle_engine_receipts WHERE event_id=?").get(arrivalId),
        "Intake cannot authorize an effect before step").toBeNull();
      expect(input.event.page.listings.map(l=>l.id),"Every inbox row must reach the reducer").toEqual(listingKeys);
      const paused = await stoppedCopy(db, root, "stopped-page", Date.now());
      expect(paused.map(c => c.kind), "Intake cannot authorize an effect before step").toEqual(["library-step"]);
      const probe = JSON.parse(paused[0]!.subject);
      expect(probe.kind).toBe("arrived");
      expect(probe.id).toBe(arrivalId);
      expect(probe.premature, "Intake cannot authorize an effect before step").toBe(false);
      expect(probe.owned, "An arrival has no acquisition job").toBe(false);
      await run();
      expect(app.count("indexer-released")).toBe(0);
      expect(app.count("rss-page")).toBe(1);
      expect(accepted()).toEqual([hash(initial), hash(episode)]);
      expect(client("accepted").at(-1)!.clockMs).toBe(start + 1000);
    } finally {
      await writeFile(join(root, "release-indexer"), "release");
      await pending;
    }
    const events = history();
    const arrivals = events.filter(e => e.event.kind === "arrived");
    expect(arrivals, "Every inbox row must reach the reducer").toHaveLength(1);
    const arrival = arrivals[0]!;
    expect(arrival.acquisition_id, "An arrival has no acquisition job").toBeNull();
    expect(arrival.state?.catalog).toBeNull();
    expect(arrival.state?.acquisitions).toEqual([]);
    if (arrival.event.kind !== "arrived") throw Error("Missing source page");
    expect(arrival.event_id).toBe(arrivalId);
    expect(arrival.event.page.listings.map(l => l.id), "Every inbox row must reach the reducer").toEqual(listingKeys);
    expect(arrival.decision.effects.map(e => e.action.kind)).toEqual(["lookup"]);
    const lookup = events.find(e => e.event.kind === "receipt" && e.event.receipt.intent === arrival.decision.effects[0]!.id)!;
    expect(lookup.acquisition_id).toBeNull();
    expect(lookup.decision.reasons.map(r => [r.subject, r.reason]).sort(), "Every inbox row must reach the reducer")
      .toEqual(listingKeys.map((key, i) => [key, i ? "matched" : "unmatched"]).sort());
    expect(events.some(e => e.acquisition_id === null && e.decision.reasons.some(r =>
      r.subject === original[0] && r.reason === "not-better")), "The tie must have an explicit decision").toBe(true);
    expect(app.count("search")).toBe(originalSearches);
    expect(client("file-list").slice(1).map(c => c.subject)).toEqual([listingKeys[2]!]);
    expect(active()).toContainEqual(original);
    expect(bookings()).toHaveLength(before.length);

    // A second source offers a different file of the same quality.
    at(1500);
    await presentFeed(root, "movie", [otherTie], "Equal");
    await app.rpc("indexerFeeds.sync", {});
    await run();
    const replayedTie = history().filter(e => e.id > events.at(-1)!.id);
    expect(replayedTie.some(e => e.decision.reasons.some(r =>
      r.subject === original[0] && r.reason === "not-better")), "The tie must have an explicit decision").toBe(true);
    expect(replayedTie.flatMap(e => e.decision.changes.filter(c => c.kind === "assign"))).toEqual([]);
    expect(bookings()).toHaveLength(before.length);
    expect(active()).toContainEqual(original);
    expect(accepted()).toEqual([hash(initial), hash(episode)]);

    // A new release upgrades exactly one claim. The reader already saw the
    // identical evidence before the worker acquired the transfer.
    at(2000);
    await presentFeed(root, "movie", [upgrade], "Better");
    await app.rpc("indexerFeeds.sync", {});
    await run("crash");
    const best = keys(upgrade, "Better");
    const beforeNeighbor = reads().filter(r => r.listings.includes(best));
    expect(beforeNeighbor, "Unchanged evidence must not be read again at handoff").toHaveLength(1);
    expect(accepted()).toEqual([hash(initial), hash(episode), hash(upgrade)]);
    expect(bookings().filter(r => r[1] === "upgrade")).toHaveLength(1);
    expect(await readFile(originalLink)).toEqual(originalBytes);
    at(4000);
    await run();
    expect(app.turns().filter(r => r[2] === "reconcile")).toHaveLength(1);
    expect(client("receiving").some(c => c.subject === hash(upgrade))).toBe(true);
    at(5000);
    await presentFeed(root, "movie", [neighbor], "Neighbor");
    await app.rpc("indexerFeeds.sync", {});
    await run();
    const changed = reads().filter(r => r.listings.includes(best) && r.listings.includes(keys(neighbor, "Neighbor")));
    expect(changed, "A new neighbor must cause a fresh reading").toHaveLength(1);
    expect(changed[0]!.revision).not.toBe(beforeNeighbor[0]!.revision);
    expect(bookings().filter(r => r[1] === "upgrade")).toHaveLength(1);
    await completeTransfer(root, upgrade);
    at(10_000);
    await run("hold");
    expect(await readFile(originalLink)).toEqual(originalBytes);
    expect(active()).toContainEqual(original);
    expect((await movie())[0].width).toBe(1280);
    at(16_000);
    await run();
    expect((await movie())[0].width).toBe(1920);
    expect(active()).not.toContainEqual(original);
    const link = movieView();
    const target = await readlink(link);
    const source = await realpath(link);
    const bytes = await readFile(join(root, "video.mkv"));
    expect(await readFile(link)).toEqual(bytes);
    expect(app.notices()).toBe(2);

    // No more RSS calls. Requesting another work must consume the retained
    // row even though this source advertises nothing to a title search.
    at(17_000);
    const polls = app.count("rss-page");
    await app.present([...rows, upgrade, { ...initial, visible: false }]);
    await app.rpc("movies.request", { tmdbId: 102 });
    await run();
    expect(app.count("rss-page")).toBe(polls);
    expect(app.count("search")).toBe(originalSearches);
    // Retain same-format neighbors from this page. The other title is
    // context only and must never be inspected for the newly requested film.
    expect(reads().at(-1)!.listings).toEqual(listingKeys.slice(0, 2));
    const late = history().flatMap(({ event }) => event.kind === "receipt" &&
      event.receipt.result.kind === "listings-read" ? [event.receipt.result.value] : []).at(-1)!;
    expect(late.results.filter(r => r.prospects.length).map(r => r.listing)).toEqual([listingKeys[0]!]);
    expect(client("file-list").at(-1)!.subject).toBe(listingKeys[0]!);
    expect(accepted()).toEqual([hash(initial), hash(episode), hash(upgrade), hash(unknown)]);
    expect(app.count("add-request")).toBe(4);
    expect(app.count("file-list")).toBe(4);
    expect((await app.rpc("movies.get", { tmdbId: 102 })).availableCopies[0].width).toBe(1920);
    expect(app.notices()).toBe(3);
    expect(bookings().filter(r => r[2] === "open")).toEqual([]);

    // The exact object remains in storage. Remove only its served symlink.
    // A client which fails even to initialize must not block local repair.
    const prior = { bookings: bookings(), active: active(), accepted: accepted(), searches: app.count("search"),
      adds: app.count("add-request"), lists: app.count("file-list"), notices: app.notices() };
    const last = history().at(-1)!.id;
    await unlink(link);
    expect(await readFile(source)).toEqual(bytes);
    f.repo.jobs.schedule({ type: "movie_reconcile", maxAttempts: 2 });
    const repairPaused = await stoppedCopy(db, root, "stopped-repair", Date.now());
    expect(repairPaused.map(c => c.kind)).toEqual(["library-step"]);
    expect(JSON.parse(repairPaused[0]!.subject).kind).toBe("view-observed");
    expect(await readlink(link).catch(e => e.code)).toBe("ENOENT");
    await run("no-client");
    const repair = history().filter(e => e.id > last);
    const fixes = repair.flatMap(e => e.decision.effects.filter(i => i.action.kind === "repair-view"));
    expect(fixes).toHaveLength(1);
    expect(repair.every(e => e.acquisition_id === null)).toBe(true);
    const missing = repair.find(e => e.event.kind === "view-observed" && e.event.view === "missing")!;
    expect(missing.event).toMatchObject({ mount: "verified", content: "present", wanted: true, blocked: false });
    expect(missing.decision.effects).toEqual(fixes);
    const ack = repair.find(e => e.event.kind === "receipt" && e.event.receipt.intent === fixes[0]!.id);
    expect(ack?.event).toMatchObject({ kind: "receipt", receipt: { result: { ...fixes[0]!.action, kind: "view-repaired" } } });
    expect(await readlink(link)).toBe(target);
    expect(await realpath(link)).toBe(source);
    expect(await readFile(link)).toEqual(bytes);
    expect(app.count("client-open")).toBe(0);
    expect({ bookings: bookings(), active: active(), accepted: accepted(), searches: app.count("search"),
      adds: app.count("add-request"), lists: app.count("file-list"), notices: app.notices() }).toEqual(prior);
    // The worker has no optional assistance adapter. This run exercises
    // the model-off path, with a separate live indexer still outstanding.
    const committed = history();
    const modes = committed.flatMap(({ event }) =>
      event.kind === "receipt" && event.receipt.result.kind === "listings-read"
        ? [event.receipt.result.value.key.assistance.kind] : []);
    expect([...new Set(modes)]).toEqual(["off"]);
    expect(committed.flatMap(e => e.decision.effects.filter(i => i.action.kind === "assist"))).toEqual([]);
    expect(app.count("model")).toBe(0);
    expect(offline).not.toHaveBeenCalled();
    await app.save({ assistance: "disabled", page: listingKeys, reasons: lookup.decision.reasons, prior,
      receiptToAcceptance: client("accepted")[1]!.realMs - client("rss-page")[0]!.realMs,
      repeatedInputs: beforeNeighbor.length, newContexts: changed.length, repair: fixes[0]!.id });
  } catch (error) {
    console.error({ recent: calls(root).slice(-8), turns: app.turns().slice(-10), active: active(), bookings: bookings() });
    throw error;
  } finally {
    setSystemTime();
  }
}, 60_000);

for (const year of [2024, null])
test("Only a distinct movie title permits an add when the other film's year is " + (year ?? "unknown"), async () => {
  await using f = await fixture();
  const app = await scenario(f, "movie-alias-" + year);
  const { movies } = f.repo;
  const policy = f.settings.movies.qualityPolicy;
  const first = movies.request(f.user.id, fixtureMovie, policy);
  const second = movies.request(f.user.id, {
    ...fixtureMovie, tmdbId: 102, title: "A Related Film", originalTitle: "A.Fixture-Film", year,
  }, policy);
  const shared = film("A Fixture Film 2024 1080p");
  await app.present([shared, unknown]);
  await presentFeed(f.root, "movie", [shared]);
  await app.rpc("indexerFeeds.sync", {});
  await app.run();
  const readings = app.sql(`SELECT event->>'$.receipt.result.value.key.input.work',
    json_array_length(event,'$.receipt.result.value.results[0].prospects'),
    event->>'$.receipt.result.value.results[0].unresolved[0].reason'
    FROM engine_trace WHERE acquisition_id IS NULL AND event->>'$.receipt.result.kind'='listings-read'
    ORDER BY 1`);
  expect(readings).toEqual([first, second].map(m => ["movie:" + m.movieId, 0, "missing-evidence"]));
  expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toEqual([]);
  expect(app.count("file-list")).toBe(0);
  expect(app.count("add-request")).toBe(0);

  await presentFeed(f.root, "movie", [unknown], "Distinct");
  await app.rpc("indexerFeeds.sync", {});
  await app.run();
  expect(app.active()).toEqual(["movie:" + second.targetId]);
  expect(app.count("file-list")).toBe(1);
  expect(app.count("add-request")).toBe(1);
  expect(calls(f.root).filter(c => c.kind === "accepted").map(c => c.subject))
    .toEqual([sourceRow(f.root, unknown).infoHash!]);
  await app.save({ year, readings });
}, 30_000);
