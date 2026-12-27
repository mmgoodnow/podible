import { expect, test } from "bun:test";
import { readFile, readlink, realpath, unlink, writeFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixture } from "../fixtures/pressure";
import { calls } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";

test("local view repair stops at the shared effect boundary before creating the link and resumes without a download", async () => {
  await using f = await fixture();
  const app = await scenario(f, "shared-view-repair");
  const title = "A Fixture Film 2024 1080p WEB";
  await app.present([{ media: "movie", title, path: title + ".mkv", file: "video.mkv" }]);
  await app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
  await app.run();
  const { managedRoot, plexViewPath } = f.settings.movies;
  const served = calls(f.root).find(c => c.kind === "plex" && c.subject.startsWith(plexViewPath + "/"))!;
  const link = join(managedRoot, "views/plex/movies", relative(plexViewPath, served.subject));
  const content = await realpath(link);
  const snapshot = () => ({
    active: app.sql("SELECT item_id,version_id,publisher_id FROM lifecycle_publications WHERE status='active'"),
    owners: app.sql("SELECT id,reason FROM lifecycle_acquisitions"), notices: app.notices(),
    searches: app.count("search"), adds: app.count("add-request"), inspections: app.count("file-list"),
  });
  const before = snapshot();
  await unlink(link);
  f.repo.jobs.createJob({ type: "movie_reconcile", maxAttempts: 2 });
  await app.run("crash-shared-repair");
  expect(calls(f.root).filter(c => c.kind === "stopped-effect").map(c => c.subject)).toEqual(["repair-view"]);
  expect(await readlink(link).catch(e => e.code)).toBe("ENOENT");
  const grants = () => app.sql(`SELECT decision->>'$.effects[0].id' FROM lifecycle_engine_events
    WHERE acquisition_id IS NULL AND decision->>'$.effects[0].action.kind'='repair-view' ORDER BY id`).flat();
  const receipts = () => app.sql(`SELECT event->>'$.receipt.intent' FROM lifecycle_engine_events
    WHERE acquisition_id IS NULL AND event->>'$.receipt.result.kind'='view-repaired' ORDER BY id`).flat();
  expect(grants()).toHaveLength(1);
  expect(receipts()).toEqual([]);
  await app.run("no-client");
  expect(await realpath(link)).toBe(content);
  expect(grants()).toHaveLength(1);
  expect(receipts()).toEqual(grants());
  expect(snapshot()).toEqual(before);

  // A second stop followed by a foreign replacement invalidates the grant.
  // The old result must be settled without unlinking or overwriting the file.
  await unlink(link);
  f.repo.jobs.createJob({ type: "movie_reconcile", maxAttempts: 2 });
  await app.run("crash-shared-repair");
  expect(grants()).toHaveLength(2);
  await writeFile(link, "external copy", { flag: "wx" });
  await app.run("no-client");
  expect(await readFile(link, "utf8")).toBe("external copy");
  expect(app.sql(`SELECT event->>'$.receipt.intent' FROM lifecycle_engine_events
    WHERE event->>'$.receipt.result.kind'='refused' AND event->>'$.receipt.result.reason'='stale'`).flat())
    .toEqual([grants()[1]]);
  expect(receipts()).toEqual([grants()[0]]);
  expect(snapshot()).toEqual(before);
  await app.save({ content, grants: grants(), receipts: receipts() });
}, 45_000);
