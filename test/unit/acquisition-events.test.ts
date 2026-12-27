import { storedTvAttempt } from "../fixtures/jobs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { queueMovieAcquisition } from "../../src/movies/service";
import { forMovieAdmission } from "../fixtures/inputs";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { createOperationRuntime } from "../../src/worker/operation-runtime";
import { AcquisitionEvents } from "../../src/runtime/acquisition-events";
import { plexPublicationChanged, watchPlexCompletions } from "../../src/runtime/plex-completion";

test("Plex wakes publications after scans and scoped terminal video updates even during media analysis", () => {
  const activity = { type: "library.update.section", Context: { librarySectionID: 16 } };
  expect(plexPublicationChanged({ ActivityNotification: { event: "ended", Activity: activity } })).toEqual({ section: "16" });
  expect(plexPublicationChanged({ ActivityNotification: { event: "updated", Activity: activity } })).toBeNull();
  expect(plexPublicationChanged({ ActivityNotification: { event: "ended", Activity: { type: "butler" } } })).toBeNull();
  expect(plexPublicationChanged({ ActivityNotification: { event: "ended", Activity: { type: "library.update.section" } } })).toEqual({ section: "" });
  const update = { sectionID: "16", itemID: "5", type: 4, state: 5 };
  expect(plexPublicationChanged({ TimelineEntry: update })).toEqual({ section: "16" });
  expect(plexPublicationChanged({ TimelineEntry: { ...update, sectionID: 15, type: 1 } })).toEqual({ section: "15" });
  expect(plexPublicationChanged({ TimelineEntry: { ...update, state: 0, metadataState: "created" } })).toBeNull();
  expect(plexPublicationChanged({ TimelineEntry: { ...update, type: 8 } })).toBeNull();
  expect(plexPublicationChanged({ TimelineEntry: { ...update, type: 1, mediaState: "thumbnailing" } })).toEqual({ section: "16" });
  expect(plexPublicationChanged({ TimelineEntry: { ...update, type: 1, state: 4, mediaState: "thumbnailing" } })).toBeNull();
  expect(plexPublicationChanged({ TimelineEntry: { ...update, type: 1, state: 4, metadataState: "loading", mediaState: "thumbnailing" } }))
    .toEqual({ section: "16", settle: true });
  expect(plexPublicationChanged({ TimelineEntry: { ...update, sectionID: undefined } })).toBeNull();
});

test("a burst of Plex metadata loading events schedules one early wake without waiting for thumbnails or a terminal event", async () => {
  const wake = Promise.withResolvers<void>();
  const calls: string[] = [];
  const event = 'event: timeline\ndata: {"TimelineEntry":{"sectionID":"15","type":1,"state":4,"metadataState":"loading","mediaState":"thumbnailing"}}\n\n';
  const fetcher = (async (_input: URL, init: RequestInit) => new Response(new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(event.repeat(5)));
      init.signal!.addEventListener("abort", () => controller.close(), { once: true });
    },
  }), { headers: { "Content-Type": "text/event-stream" } })) as typeof fetch;
  const watcher = watchPlexCompletions(async (source, prefix) => {
    calls.push(source);
    if (!prefix) wake.resolve();
  }, () => {}, fetcher);
  const timer = setTimeout(() => wake.reject(new Error("No early metadata wake")), 1500);
  try {
    watcher.configure({ url: "http://plex", token: "test" });
    await wake.promise;
    expect(calls).toEqual(["plex:", "plex:15"]);
  } finally {
    clearTimeout(timer);
    await watcher.stop();
  }
});

test("browser gets an invalidation on every connection and after an update during backpressure", async () => {
  const events = new AcquisitionEvents();
  const abort = new AbortController();
  const reader = events.changes(abort.signal);
  expect((await reader.next()).value).toEqual({ type: "change" });
  events.notify();
  events.notify();
  expect((await reader.next()).value).toEqual({ type: "change" });
  const idle = reader.next();
  abort.abort();
  expect((await idle).done).toBe(true);
  const reconnect = events.changes(new AbortController().signal);
  expect((await reconnect.next()).value).toEqual({ type: "change" });
  const disconnected = reconnect.next();
  events.close();
  await expect(disconnected).rejects.toMatchObject({ code: "SERVICE_UNAVAILABLE" });
});

test("native publications share one stream; reconnect wakes all but a timeline update wakes only its section", async () => {
  let streams = 0;
  const events = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode('data: {"TimelineEntry":{"sectionID":"16","type":4,"state":5}}\n\n'));
      controller.close();
    },
  });
  const closed = Promise.withResolvers<void>();
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.movies.plexUrl = "http://plex";
  settings.movies.plexToken = "fixture";
  const ops = repo.operations;
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "1", username: "viewer", isAdmin: false });
  const movie = repo.movies.request(user.id, fixtureMovie, policy);
  const entry = fixtureTvEntry();
  for (const episode of entry.episodes) episode.airDate = "2020-01-01";
  const tv = repo.tv.request(user.id, entry, policy, entry.episodes.slice(1).map(ep => ep.key));
  const [stale, episode, ...pack] = tv.episodeIds;
  const admit = (items: number[]) => storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial", episodes: items }).primary!).acquisition;
  const runs: string[] = [];
  for (const acquisition of [
    admit([stale!]), queueMovieAcquisition(forMovieAdmission(repo), movie.targetId, "initial").acquisition,
    admit([episode!]), admit(pack),
  ]) {
    const job = repo.jobs.getJob(acquisition.job_id!)!;
    const id = repo.jobs.getJobExecution(job.id)!.run_id!;
    runs.push(id);
    const source = job.type === "movie_acquire" ? "plex:15" : "plex:16";
    const claim = ops.claim(job.type, {id, concurrency:1, leaseMs:30_000})!;
    ops.advance(claim, () => ({to:"waiting", stage:"verify-publication", deadline:Date.now()+60_000, state:{source}}));
    if (id === runs[0]) repo.jobs.markJobCancelled(job.id);
  }
  const runtime = createOperationRuntime({db: repo.db, getSettings:() => settings, onLog:() => closed.resolve()}, undefined,
    (async (_url: URL) => {
      streams++;
      return new Response(events, { headers: { "Content-Type": "text/event-stream" } });
    }) as typeof fetch);
  try {
    await closed.promise;
    expect(streams).toBe(1);
    expect(runs.map(id => ops.get(id)!.wake_seq)).toEqual([0,1,2,2]);
  } finally { await runtime.stop(); }
});
