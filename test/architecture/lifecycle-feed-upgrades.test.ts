import { expect, setSystemTime, spyOn, test } from "bun:test";
import { copyFile, readFile, realpath } from "node:fs/promises";
import { join, relative } from "node:path";
import type { Terms } from "@podible/engine/values/evidence";
import type { Decision, Event, Facts } from "@podible/engine/values/engine";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "./lifecycle-library";
import { alternateEncoding, calls, completeTransfer, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { stoppedCopy, worker } from "./lifecycle-probes";
import { releaseOfferFromResult } from "../../src/media/release-offer";

type App = Awaited<ReturnType<typeof scenario>>;

function observations(app: App, root: string) {
  const rows = app.sql(`SELECT id,event_id,state,event,decision
    FROM lifecycle_engine_events WHERE acquisition_id IS NULL ORDER BY id`);
  const serialized = JSON.stringify(rows);
  // Source locators, credentials, real paths and raw titles stay with the host.
  expect(serialized).not.toMatch(/https?:|\.invalid|private-plex-secret|@example\.test|A Fixture Film|A Work/i);
  expect(serialized).not.toContain(root);
  return rows.flatMap(([id, eventId, rawState, rawEvent, rawDecision]) => {
    const state: Facts = JSON.parse(String(rawState));
    const event: Event = JSON.parse(String(rawEvent));
    const decision: Decision = JSON.parse(String(rawDecision));
    const reading = event.kind === "batch" ? event.reading :
      event.kind === "receipt" && event.receipt.result.kind === "listings-read" ? event.receipt.result.value : null;
    if (!reading) return [];
    const assignments = decision.changes.filter(c => c.kind === "assign");
    return [{ id, eventId, state, reading, assignments, reasons: decision.reasons }];
  });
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
  const owner = waiting.sql("SELECT id FROM lifecycle_acquisitions");
  expect(owner).toHaveLength(1);
  expect(waiting.active()).toEqual([]);
  expect(waiting.count("accepted")).toBe(0);
  await presentFeed(other.root, media, [better], "Better");
  await waiting.rpc("indexerFeeds.sync", {});
  await worker(other.root, "finish", Date.now());
  expect(waiting.sql("SELECT id FROM lifecycle_acquisitions")).toEqual(owner);
  const rows = observations(waiting, other.root);
  expect(rows).toHaveLength(1);
  const available = observations(original, root);
  expect(available.map(r => r.state.versions.find(v => v.status === "active")?.quality)).toEqual(
    ["720p", "720p", "720p", "1080p"].map((width): Terms => [
      ["resolution", width], ...(width === "720p" ? [["source", "web"], ["source-resolution", "web/720p"]] as const : [["unlabeled-resolution", width]] as const),
      ["probe-resolution", width], ["probe-codec", "h264"], ["probe-language", ""],
    ]));
  const { state, reading, assignments } = rows[0]!;
  expect(reading.results).toEqual(available[1]!.reading.results);
  expect(state.versions).toEqual([]);
  expect(assignments).toEqual([{ kind: "assign", owner: String(owner[0]![0]), reason: "initial",
    item: state.claims![0]!.item, key: reading.key.input }]);
  expect(waiting.active()).toEqual(original.active());
  expect(waiting.count("accepted")).toBe(1);
  expect(waiting.count("search")).toBe(1);
  const result = { listing: reading.results[0].listing, assignments, accepted: waiting.count("accepted") };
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
    const first = { ...offer("WEB 720p", "small.mkv"), visible: true };
    const equal = alternateEncoding(root, offer("WEB-DL 720p", "small.mkv"));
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
      const oldObject = await realpath(oldLink);
      expect(oldObject).toStartWith(join(managedRoot, "objects") + "/");
      const originalBytes = await readFile(oldObject);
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
        expect(stoppedCalls.map(c => c.kind), "Intake cannot authorize an effect before step").toEqual(["library-step"]);
        const attempt = JSON.parse(stoppedCalls[0]!.subject);
        expect(attempt.kind).toBe("arrived");
        expect(attempt.acquisitions).toEqual(previous);
        stopped.push({ provider, attempt, acquired: attempt.acquisitions.length - previous.length,
          effects: stoppedCalls.filter(c => c.kind !== "library-step").length });
      };
      const observed = (row: Offering, provider: string, kind: "ignore" | "open" | "deliver", reason: "upgrade" | "not-better", activeOwners: number) => {
        const release = releaseOfferFromResult(sourceRow(root, row, provider));
        const latest = observations(app, root).reverse().find(o => o.reading.results.some(r => r.listing === release.key));
        expect(latest, "No engine decision for RSS " + provider).toBeDefined();
        const { state, assignments, reasons, reading, id, eventId } = latest!;
        const owners = state.claims!.find(c => c.item === item)!.owners;
        expect(owners).toHaveLength(activeOwners);
        if (reason === "not-better") {
          expect(kind).toBe("ignore");
          expect(assignments).toEqual([]);
          expect(reasons).toContainEqual(expect.objectContaining({ subject: item, reason }));
        } else {
          expect(kind).not.toBe("ignore");
          expect(assignments).toEqual([{ kind: "assign", item, reason, key: reading.key.input,
            ...(kind === "deliver" ? { owner: owners[0]!.owner } : {}) }]);
          if (kind === "deliver") expect(owners[0]!.owner).toBe(String(acquisitions().find(a => a[1] === "upgrade")![0]));
        }
        const attempt = calls(root).filter(c => c.kind === "library-step").map(c => JSON.parse(c.subject))
          .find(c => c.id === eventId);
        expect(attempt).toBeDefined();
        return { id, provider, title: row.title, listing: release.key, kind, reason, activeOwners, before: attempt.acquisitions };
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
      expect(await realpath(plex().at(-1)!)).not.toBe(oldObject);
      expect((await readFile(oldObject)).equals(originalBytes)).toBe(true);

      at(17_000);
      await poll(weaker, "Weaker", true);
      await run();
      const lower = observed(weaker, "Weaker", "ignore", "not-better", 0);
      expect(current()).toEqual(switched);
      await playback("1080p");
      expect(observations(app, root)).toHaveLength(4);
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
      const reversed = (id: unknown) => replay.library.find(r => r.id === id)!.reversed!;
      for (const decision of [reversed(tie.id), reversed(upgrade.id)]) {
        expect(decision.changes.filter(c => c.kind === "assign")).toEqual([]);
        expect(decision.reasons).toContainEqual(expect.objectContaining({ subject: item, reason: "not-better" }));
      }
      expect(reversed(lower.id).changes.filter(c => c.kind === "assign")).toEqual([
        { item, kind: "assign", reason: "upgrade", key: expect.any(Object) },
      ]);
    } catch (error) {
      console.error(media, { acquisitions: acquisitions(), active: current(), turns: app.turns().slice(-10),
        recent: calls(root).slice(-6), jobs: app.sql("SELECT receipt,kind,status FROM operations") });
      throw error;
    } finally {
      setSystemTime();
    }
  }, 40_000);

for (const media of ["movie", "tv"] as const) test(
  "RSS " + media + " upgrades an unknown source once at the same resolution and preserves the cut", async () => {
    using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
    await using f = await fixture();
    const { root } = f;
    const app = await scenario(f, "rss-source-" + media);
    const offer = (suffix: string, visible = false): Offering => {
      const title = (media === "movie" ? "A Fixture Film 2024 " : "A Work S02E01 ") + suffix;
      return { title, path: title + ".mkv", media, file: "video.mkv", visible };
    };
    const baseline = offer("1080p", true);
    const upgrade = offer("WEB 1080p");
    const tie = alternateEncoding(root, offer("1080p WEB-DL"));
    const alternate = offer("Director's Cut BluRay 1080p");
    await app.present([baseline, upgrade, tie, alternate]);
    await requestCopy(app, media);
    await app.run();
    const active = () => app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
    const old = active();
    expect(old).toHaveLength(1);
    const poll = async (row: Offering, provider: string) => {
      await presentFeed(root, media, [row], provider);
      await app.rpc("indexerFeeds.sync", {});
      await app.run();
    };
    await poll(upgrade, "Labeled");
    const selected = active();
    expect(selected).toHaveLength(1);
    expect(selected[0]![0]).toBe(old[0]![0]);
    expect(selected[0]![1]).not.toBe(old[0]![1]);
    await poll(tie, "Equivalent");
    await poll(alternate, "Alternate");
    // TV refuses a new request for a season that is already in Plex.
    if (media === "movie") await requestCopy(app, media);
    await app.run();
    expect(active()).toEqual(selected);
    const reads = observations(app, root);
    expect(reads.map(r => r.assignments.length)).toEqual([1, 0, 0]);
    for (const {state} of reads.slice(1)) {
      const version = state.versions.find(v => v.status === "active")!;
      expect(version.quality).toContainEqual(["source", "web"]);
      expect(version.edition).toContainEqual(["cut", "normal"]);
    }
    expect(calls(root).filter(c => c.kind === "accepted").map(c => c.subject))
      .toEqual([baseline, upgrade].map(row => sourceRow(root, row).infoHash!));
    expect(app.count("file-list")).toBe(2);
    expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toHaveLength(2);
    expect(offline).not.toHaveBeenCalled();
    await app.save({old, selected});
  }, 40_000);

for (const media of ["movie", "tv"] as const) test(
  "RSS " + media + " honors a saved preference for 720p WEB over 1080p Unknown", async () => {
    using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
    await using f = await fixture();
    const app = await scenario(f, "rss-custom-tiers-" + media);
    const settings = await app.rpc("settings.get", {});
    const tiers = settings.movies.qualityPolicy.tiers;
    const from = tiers.findIndex((t: {resolution: number; source: string}) => t.resolution === 1080 && t.source === "unknown");
    const to = tiers.findIndex((t: {resolution: number; source: string}) => t.resolution === 720 && t.source === "web");
    expect(from).toBeGreaterThan(to);
    expect(to).toBeGreaterThanOrEqual(0);
    tiers.splice(to, 0, ...tiers.splice(from, 1));
    await app.rpc("settings.update", { settings });
    expect((await app.rpc("settings.get", {})).movies.qualityPolicy.tiers).toEqual(tiers);
    const offer = (suffix: string, file: string, visible = false): Offering => {
      const title = (media === "movie" ? "A Fixture Film 2024 " : "A Work S02E01 ") + suffix;
      return { title, path: title + ".mkv", media, file, visible };
    };
    const first = offer("1080p", "video.mkv", true);
    const better = offer("WEB 720p", "small.mkv");
    const worse = offer("1080p REPACK", "video.mkv");
    await app.present([first, better, worse]);
    await requestCopy(app, media);
    await app.run();
    const active = () => app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
    const before = active();
    expect(before).toHaveLength(1);
    for (const row of [better, worse]) {
      await presentFeed(f.root, media, [row], row === better ? "Preferred" : "Lower");
      await app.rpc("indexerFeeds.sync", {});
      // The Plex fixture checks the bytes of the preferred 720p file.
      await app.run("baseline");
    }
    const after = active();
    expect(after).toHaveLength(1);
    expect(after[0]![0]).toBe(before[0]![0]);
    expect(after[0]![1]).not.toBe(before[0]![1]);
    expect(calls(f.root).filter(c => c.kind === "accepted").map(c => c.subject))
      .toEqual([first, better].map(row => sourceRow(f.root, row).infoHash!));
    const reads = observations(app, f.root);
    expect(reads.map(row => row.assignments.length)).toEqual([1, 0]);
    expect(reads[1]!.reasons[0]?.reason).toBe("not-better");
    if (media === "movie") {
      const { request } = await requestCopy(app, media);
      expect(request.quality).toMatchObject({ tier: to + 1, tierCount: tiers.length });
    }
    expect(app.count("file-list")).toBe(2);
    expect(offline).not.toHaveBeenCalled();
    await app.save({before, after});
  }, 40_000);
