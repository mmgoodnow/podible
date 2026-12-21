import { forRecordPublicationLatency, forStateRead, forStateTransaction } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { acquisitionLatencyPrometheus, measurePublicationPhase, publicationPhasePrometheus,
  recordPublicationLatency, recordPublicationPhase, recordViewLatency, savedCompletionTime } from "../../src/media/acquisition-latency";

test("publication diagnostics time failed calls without swallowing the error", async () => {
  const count = (labels: string) => Number(publicationPhasePrometheus()
    .match(new RegExp(`podible_plex_publication_phase_seconds_count\\{${labels}\\} (\\d+)`))?.[1]);
  const scan = 'media="movie",phase="scan_request"';
  const before = count(scan);
  const failure = new Error("Plex unavailable");
  await expect(measurePublicationPhase("movie", "scan_request", async () => { throw failure; })).rejects.toBe(failure);
  recordPublicationPhase("movie", "scan_request", Number.NaN);
  expect(count(scan)).toBe(before + 1);
});

test("publication latency is persisted once and reused torrents do not count as new downloads", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const readyAt = "2026-11-10T03:02:00.000Z";
  // The workflow reads its existing durable available event when replaying.
  const event = "tv-published:1:2";
  const time = repo.acquisitionLatency.readAcquisitionEventTime;
  repo.acquisitionLatency.readAcquisitionEventTime = (media, key, stage) => media === "tv"
    ? stage === "available" && key === event ? readyAt : stage === "publishing" && key === "publish" ? "2026-11-10T03:01:50.000Z" : null
    : time(media, key, stage);
  const input = {
    media: "tv" as const, acquisitionId: 1, queuedAt: "2026-11-10T03:00:00.000Z",
    completeAt: "2026-11-10T03:01:00.000Z", publishingEvent: "publish",
    publicationEvent: event,
  };
  recordPublicationLatency(forRecordPublicationLatency(repo), input);
  recordPublicationLatency(forRecordPublicationLatency(repo), input);
  recordPublicationLatency(forRecordPublicationLatency(repo), { ...input, acquisitionId: 2, completeAt: "2026-11-09T03:01:00.000Z" });
  recordViewLatency(forStateTransaction(repo), "tv", 24);
  const exposition = acquisitionLatencyPrometheus(forStateRead(testStores(db)));
  const metric = "podible_acquisition_latency_seconds";
  expect(exposition).toContain(`${metric}_count{media="tv",phase="complete_to_ready"} 1\n`);
  expect(exposition).toContain(`${metric}_sum{media="tv",phase="complete_to_publish"} 50\n`);
  expect(exposition).toContain(`${metric}_sum{media="tv",phase="publish_to_ready"} 20\n`);
  expect(exposition).toContain(`${metric}_count{media="tv",phase="queued_to_ready"} 2\n`);
  expect(exposition).toContain(`${metric}_bucket{media="tv",phase="view_reconcile",le="0.025"} 1\n`);
  expect(exposition).toContain(`${metric}_count{media="movie",phase="complete_to_ready"} 0\n`);
  expect(savedCompletionTime(JSON.stringify({ complete: false, completedAt: readyAt }))).toBeNull();
  expect(savedCompletionTime(JSON.stringify({ complete: true, completedAt: readyAt }))).toBe(readyAt);
});
