import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { AcquisitionEvents } from "../../src/runtime/acquisition-events";
import { plexPublicationChanged, publicationSignals, watchPlexCompletions } from "../../src/runtime/plex-completion";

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
  const signals = publicationSignals(() => ({ url: "http://plex", token: "fixture" }), () => closed.resolve(),
    (async (_url: URL) => {
      streams++;
      return new Response(events, { headers: { "Content-Type": "text/event-stream" } });
    }) as typeof fetch);
  const seen: string[] = [];
  try {
    signals.subscribe("16", () => seen.push("stale"))();
    signals.subscribe("15", () => seen.push("movie"));
    signals.subscribe("16", () => seen.push("tv"));
    signals.subscribe("16", () => seen.push("pack"));
    await closed.promise;
    expect(streams).toBe(1);
    expect(seen).toEqual(["movie", "tv", "pack", "tv", "pack"]);
  } finally { await signals.stop(); }
});
