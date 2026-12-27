import { expect, setSystemTime, spyOn, test } from "bun:test";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { calls, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";
import { worker } from "./lifecycle-probes";

test("An RSS episode starts between movie effects and the interrupted movie resumes from its saved search", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  await using f = await fixture();
  const { root } = f;
  const app = await scenario(f, "scheduler-interleaving");
  const offer = (media: "tv" | "movie", title: string): Offering =>
    ({ media, title, path: title + ".mkv", file: "video.mkv", visible: media === "movie" });
  const episode = offer("tv", "A Work S02E01 1080p WEB");
  const movie = offer("movie", "A Fixture Film 2024 1080p WEB");
  const hashes = [episode, movie].map(row => sourceRow(root, row).infoHash!);
  const observed = (kind: string) => calls(root).filter(c => c.kind === kind).map(c => c.subject);
  const operations = () => app.sql("SELECT id, status, lease IS NULL, failures FROM operations WHERE kind='acquisition' ORDER BY id");
  const now = Date.now() + 1000;
  const run = async (mode = "one-turn") => expect(await worker(root, mode, now)).toBeNull();
  try {
    setSystemTime(now);
    await app.present([movie, episode]);
    await app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [2] });
    await run("finish");
    expect(observed("search")).toEqual(["tv"]);
    expect(operations().map(row => row[1])).toEqual(["waiting"]);
    const [tv] = operations();
    await app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
    const film = operations().find(row => row[0] !== tv![0])!;
    expect(film[1]).toBe("ready");

    // A separate real worker polls one RSS page while the movie search is in flight.
    // No other worker can match it until the movie's first admission returns.
    const searching = run("movie-search-gate");
    try {
      const limit = performance.now() + 8_000;
      while (!app.count("search-blocked") && performance.now() < limit) await Bun.sleep(10);
      expect(observed("search-blocked")).toEqual(["movie"]);
      await presentFeed(root, "tv", [episode]);
      await app.rpc("indexerFeeds.sync", {});
      await run("feed-gate");
      expect(observed("rss-page")).toEqual(["Fixture"]);
      expect(app.sql("SELECT status FROM operations WHERE kind='tv_feed_match'")).toEqual([["ready"]]);
      expect(operations().find(row => row[0] === film[0])?.[1]).toBe("running");
    } finally {
      await writeFile(join(root, "release-search"), "continue");
      await searching;
    }

    // One committed observation, no timer and no second movie effect yet.
    expect(observed("file-list")).toEqual([]);
    expect(operations()).toContainEqual([film[0], "ready", 1, 0]);
    const pending = app.sql(`SELECT 'acquisition:'||acquisition_id, event->>'$.kind', event->>'$.receipt.result.kind'
      FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL AND decision IS NULL`);
    expect(pending).toEqual([[film[0], "receipt", "discovery"]]);

    // Reopening for each admission rules out a private in-memory handoff.
    await run();
    expect(app.sql("SELECT status FROM operations WHERE kind='tv_feed_match'")).toEqual([["done"]]);
    expect(observed("add-request")).toEqual([]);
    await run();
    expect(observed("accepted")).toEqual(hashes.slice(0, 1));
    expect(observed("file-list")).toHaveLength(1);
    expect(operations()).toContainEqual([film[0], "ready", 1, 0]);
    await run();
    expect(observed("accepted")).toEqual(hashes);
    expect(observed("search")).toEqual(["tv", "movie"]);
    expect(observed("file-list")).toHaveLength(2);
    expect(observed("add-request")).toEqual(hashes);
    expect(app.active()).toHaveLength(2);
    expect(operations().map(row => row.slice(1))).toEqual([["done", 1, 0], ["done", 1, 0]]);
    expect(calls(root).filter(c => ["rss-page", "accepted"].includes(c.kind)).map(c => c.clockMs))
      .toEqual([now, now, now]);
    expect(offline).not.toHaveBeenCalled();
    const replay = await app.save({ pending, hashes });
    expect(replay.journals.map(j => [j.adds, j.phase])).toEqual([[1, "satisfied"], [1, "satisfied"]]);
  } finally {
    setSystemTime();
  }
}, 45_000);
