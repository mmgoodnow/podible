import { expect, test } from "bun:test";
import { advanceDownloadProgress, downloadComplete, downloadRemainingBytes } from "../../src/media/download-lifecycle";
import type { TorrentSnapshot } from "../../src/media/torrent-client";

const snapshot = (patch: Partial<TorrentSnapshot> = {}): TorrentSnapshot => ({
  ref: { clientId: "fixture", nativeId: "a".repeat(40) }, location: { rootId: "books", relativePath: "a".repeat(40) },
  state: "downloading", complete: false, bytesDone: 10, sizeBytes: 100,
  downloadBytesPerSecond: 1, message: null, observedAt: "2026-11-06T00:01:00Z", ...patch,
});
test("client completion is not publication readiness while a check is active", () => {
  expect(downloadComplete(snapshot({ complete: true, state: "checking" }))).toBe(false);
  expect(downloadComplete(snapshot({ complete: true, state: "seeding" }))).toBe(true);
});
test("missing byte counts stay unknown and excess progress never produces a negative remainder", () => {
  expect(downloadRemainingBytes(snapshot({ bytesDone: null }))).toBeNull();
  expect(downloadRemainingBytes(snapshot({ sizeBytes:null }))).toBeNull();
  expect(downloadRemainingBytes(snapshot())).toBe(90);
  expect(downloadRemainingBytes(snapshot({ bytesDone:101 }))).toBe(0);
});
test("the progress clock protects active transfers, rechecking and unknown telemetry from false stalls", () => {
  const previous = { lastBytes: 10, startedAt: 1, progressedAt: 2 };
  expect(advanceDownloadProgress(snapshot({ downloadBytesPerSecond: 0 }), previous).progressedAt).toBe(2);
  for (const patch of [{}, { bytesDone: null }, { bytesDone: 5 }, { state: "checking" }] as Partial<TorrentSnapshot>[])
    expect(advanceDownloadProgress(snapshot(patch), previous).progressedAt).toBe(Date.parse(snapshot().observedAt));
  expect(() => advanceDownloadProgress(snapshot({ observedAt: "invalid" }), previous)).toThrow("observation time");
});
