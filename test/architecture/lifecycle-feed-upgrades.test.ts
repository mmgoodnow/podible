import { expect, setSystemTime, spyOn, test } from "bun:test";
import { copyFile, readFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "./lifecycle-library";
import { calls, completeTransfer, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { stoppedCopy, worker } from "./lifecycle-probes";
import { releaseOfferFromResult } from "../../src/media/release-offer";

type App = Awaited<ReturnType<typeof scenario>>;
function observations(app: App, root: string) {
  const rows = app.sql("SELECT state,input,decision FROM lifecycle_engine_feed_decisions ORDER BY id");
  const serialized = JSON.stringify(rows);
  // Source locators, credentials, real paths and raw titles stay with the host.
  expect(serialized).not.toMatch(/https?:|\.invalid|private-plex-secret|@example\.test|A Fixture Film|A Work/i);
  expect(serialized).not.toContain(root);
  return rows.map(([state, input, decision]) => ({
    state: JSON.parse(String(state)), reading: JSON.parse(String(input)).event.reading,
    changes: JSON.parse(String(decision)).changes,
  }));
}

const requestCopy = (app: App, media: "movie" | "tv") => media === "movie"
  ? app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId })
  : app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [2] });

// Use a second real library with the same request, but no current version.
// Reuse the exact release bytes to keep every listing reference comparable.
async function waitingControl(root: string, media: "movie" | "tv", better: Offering, original: App) {
  await using other = await fixture();
  const waiting = await scenario(other, "rss-missing-" + media);
  await copyFile(join(root, better.file), join(other.root, better.file));
  await waiting.present([{ ...better, incomplete: false }]);
  await requestCopy(waiting, media);
  await worker(other.root, "finish", Date.now());
  const owner = waiting.sql("SELECT id FROM jobs WHERE acquisition_id IS NOT NULL");
  expect(owner).toHaveLength(1);
  expect(waiting.active()).toEqual([]);
  expect(waiting.count("accepted")).toBe(0);
  await presentFeed(other.root, media, [better], "Better");
  await waiting.rpc("indexerFeeds.sync", {});
  await worker(other.root, "finish", Date.now());
  expect(waiting.sql("SELECT id FROM jobs WHERE acquisition_id IS NOT NULL")).toEqual(owner);
  const rows = observations(waiting, other.root);
  expect(rows).toHaveLength(1);
  const available = observations(original, root);
  expect(available.map(r => r.state.items[0].active.quality)).toEqual(
    ["720p", "720p", "720p", "1080p"].map(width => [["resolution", width]]));
  const { state, reading, changes } = rows[0]!;
  expect(reading.results).toEqual(available[1]!.reading.results);
  expect(state.items[0].active).toBeNull();
  expect(changes).toEqual([{ kind: "deliver", job: owner[0]![0], reason: "initial", item: state.items[0].item }]);
  expect(waiting.active()).toEqual(original.active());
  expect(waiting.count("accepted")).toBe(1);
  expect(waiting.count("search")).toBe(1);
  const result = { listing: reading.results[0].listing, changes, accepted: waiting.count("accepted") };
  await waiting.save(result);
  return result;
}

for (const media of ["movie", "tv"] as const) test(
  "RSS " + media + " evidence reaches the engine before any upgrade, preserves playback and skips weaker releases", async () => {
    using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
    await using f = await fixture();
    const { root, db, settings } = f;
    const app = await scenario(f, "rss-upgrade-" + media);
    const origin = Date.now() + 1000;
    const at = (offset: number) => setSystemTime(origin + offset);
    const run = async (mode = "finish") => {
      const signal = await worker(root, mode, Date.now());
      expect(signal === "SIGKILL").toBe(mode === "crash");
    };
    const offer = (suffix: string, file: string): Offering => {
      const title = (media === "movie" ? "A Fixture Film 2024 " : "A Work S02E01 ") + suffix;
      return { title, path: title + ".mkv", media, file, visible: false };
    };
    const first = { ...offer("720p", "small.mkv"), visible: true };
    const equal = offer("WEB 720p", "small.mkv");
    const better = { ...offer("1080p", "video.mkv"), incomplete: true };
    const weaker = offer("BluRay 720p", "small.mkv");
    const accepted = () => calls(root).filter(c => c.kind === "accepted").map(c => c.subject);
    const hashes = [first, better].map(row => sourceRow(root, row).infoHash!);
    const acquisitions = () => app.sql("SELECT id,reason FROM lifecycle_acquisitions ORDER BY id");
    const current = () => app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
    const library = media === "movie" ? "movies" : "tv";
    const { managedRoot, plexViewPath } = settings[library];
    const view = (serverPath: string) => join(managedRoot, "views/plex", library, relative(plexViewPath, serverPath));
    const plex = () => calls(root).filter(c => c.kind === "plex").map(c => view(c.subject));
    const stopped: { provider: string; attempt: { id: string; acquisitions: unknown[][] }; acquired: number; effects: number }[] = [];
    try {
      at(0);
      await app.present([first, equal, better, weaker]);
      const { request } = await requestCopy(app, media);
      await run("baseline");
      const baseline = acquisitions();
      expect(baseline).toHaveLength(1);
      expect(accepted()).toEqual([hashes[0]!]);
      const active = current();
      expect(active).toHaveLength(1);
      const [item, version] = active[0]!.map(String);
      const oldLink = plex()[0]!;
      const playback = async (expected: "720p" | "1080p") => {
        if (media === "movie") {
          const movie = await app.rpc("movies.get", { tmdbId: fixtureMovie.tmdbId });
          expect(movie.availableCopies.map((copy: { width: number }) => copy.width))
            .toEqual([expected === "720p" ? 1280 : 1920]);
        } else {
          const view = await app.rpc("tv.myRequest", { requestId: request.requestId });
          expect(view.request.availableEpisodes).toBe(1);
        }
        if (expected === "720p") expect(current()).toEqual(active);
        else {
          expect(current()).toHaveLength(1);
          expect(current()[0]![0]).toBe(item);
          expect(current()[0]![1]).not.toBe(version);
        }
        const path = expected === "720p" ? oldLink : plex().at(-1)!;
        const bytes = await readFile(join(root, expected === "720p" ? "small.mkv" : "video.mkv"));
        expect((await readFile(path)).equals(bytes)).toBe(true);
        expect(app.notices()).toBe(1);
      };
      await playback("720p");

      // Leave real inbox matching queued. No acquisition may exist for this
      // evidence, including inside the transaction that first calls step.
      const poll = async (row: Offering, provider: string, stop = false) => {
        const previous = acquisitions();
        const pages = app.count("rss-page");
        await presentFeed(root, media, [row], provider);
        await app.rpc("indexerFeeds.sync", {});
        await run("feed-gate");
        expect(app.count("rss-page")).toBe(pages + 1);
        expect(acquisitions()).toEqual(previous);
        if (!stop) return;
        const stoppedCalls = await stoppedCopy(db, root, "stop-" + provider, Date.now());
        expect(stoppedCalls.map(c => c.kind)).toEqual(["consider"]);
        const attempt = JSON.parse(stoppedCalls[0]!.subject);
        expect(attempt.acquisitions).toEqual(previous);
        stopped.push({ provider, attempt, acquired: attempt.acquisitions.length - previous.length,
          effects: stoppedCalls.filter(c => c.kind !== "consider").length });
      };
      const feed = () => app.sql(`SELECT id,input->>'$.id',input->>'$.event.reading.results[0].listing',
          decision->>'$.changes[0].item',decision->>'$.changes[0].kind',decision->>'$.changes[0].reason',
          json_array_length(state,'$.items[0].owners')
        FROM lifecycle_engine_feed_decisions ORDER BY id`);
      const observed = (row: Offering, provider: string, kind: string, reason: string, activeOwners: number) => {
        const latest = feed().at(-1)!;
        expect(latest, "No engine decision for RSS " + provider).toBeDefined();
        const release = releaseOfferFromResult(sourceRow(root, row, provider));
        expect(latest.slice(2)).toEqual([release.key, item, kind, reason, activeOwners]);
        const attempt = calls(root).filter(c => c.kind === "consider").map(c => JSON.parse(c.subject))
          .find(c => c.id === latest[1]);
        expect(attempt).toBeDefined();
        return { id: latest[0], provider, title: row.title, listing: release.key,
          kind, reason, activeOwners, before: attempt.acquisitions };
      };

      at(1000);
      await poll(equal, "Equal");
      await run();
      const tie = observed(equal, "Equal", "ignore", "not-better", 0);
      expect(acquisitions()).toEqual(baseline);
      expect(app.count("file-list")).toBe(1);
      await playback("720p");

      at(2000);
      await poll(better, "Better", true);
      await run("crash");
      const upgrade = observed(better, "Better", "open", "upgrade", 0);
      expect(upgrade.before).toEqual(baseline);
      expect(accepted()).toEqual(hashes);
      expect(acquisitions().map(r => r[1])).toEqual(["initial", "upgrade"]);
      await playback("720p");
      at(4000);
      await run();
      expect(app.count("receiving")).toBeGreaterThan(0);
      expect(app.turns().some(r => r[2] === "reconcile")).toBe(true);

      // Another provider reports the transfer as it is still downloading.
      // The original claimant must survive, with no competing download.
      at(5000);
      await poll(better, "Mirror");
      await run();
      const busy = observed(better, "Mirror", "deliver", "upgrade", 1);
      expect(acquisitions()).toHaveLength(2);
      expect(accepted()).toEqual(hashes);
      await playback("720p");
      await completeTransfer(root, better);
      at(10_000);
      const checks = plex().length;
      await run("hold");
      expect(plex().length).toBeGreaterThan(checks);
      expect(plex().at(-1)).not.toBe(oldLink);
      await playback("720p");
      at(16_000);
      await run();
      await playback("1080p");
      const switched = current();

      at(17_000);
      await poll(weaker, "Weaker", true);
      await run();
      const lower = observed(weaker, "Weaker", "ignore", "not-better", 0);
      expect(current()).toEqual(switched);
      await playback("1080p");
      expect(feed()).toHaveLength(4);
      expect(acquisitions()).toHaveLength(2);
      expect(accepted()).toEqual(hashes);
      expect(app.count("add-request")).toBe(2);
      expect(app.count("file-list")).toBe(2);
      expect(app.count("search")).toBe(1);
      expect(app.count("model")).toBe(0);
      const missing = await waitingControl(root, media, better, app);
      expect(missing.listing).toBe(upgrade.listing);
      expect(offline).not.toHaveBeenCalled();
      const replay = await app.save({ stopped, choices: [tie, upgrade, busy, lower], missing, active, switched,
        held: "720p", final: "1080p", searches: app.count("search"), fileLists: app.count("file-list"),
        adds: app.count("add-request"), polls: app.count("rss-page"), acquisitions: acquisitions() }, true);
      const reversed = (id: unknown) => replay.feed.find(r => r.id === id)!.reversed!.changes;
      expect(reversed(tie.id)).toEqual([{ item, kind: "ignore", reason: "not-better" }]);
      expect(reversed(upgrade.id)).toEqual([{ item, kind: "ignore", reason: "not-better" }]);
      expect(reversed(lower.id)).toEqual([{ item, kind: "open", reason: "upgrade" }]);
    } catch (error) {
      console.error(media, { acquisitions: acquisitions(), active: current(), turns: app.turns().slice(-10),
        recent: calls(root).slice(-6), jobs: app.sql("SELECT j.id,j.type,o.status FROM jobs j JOIN job_executions e ON j.id=e.job_id JOIN operations o ON o.id=e.run_id") });
      throw error;
    } finally {
      setSystemTime();
    }
  }, 40_000);
