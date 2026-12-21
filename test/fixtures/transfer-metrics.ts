import type { TestStores } from "./stores";
import type { MetricRecord } from "../../src/media/transfer-metrics";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

/** Synthetic persisted observations for UI acceptance, not a claim of daemon verification. */
export function seedTransferMetricsFixture(repo: TestStores, feed: { book: number; first: number; second: number }, downloadBookId: number) {
  const bookId = feed.book;
  const content = path.join(repo.settings.ensureSettings().libraryRoot, ".podible", "content");
  fs.mkdirSync(content, { recursive: true });
  for (const [kind, size, extension, mime] of [["ebook", 1024, "epub", "application/epub+zip"], ["audio", 2048, "m4b", "audio/mp4"]] as const) {
    const file = path.join(content, `inventory-fixture.${extension}`);
    fs.writeFileSync(file, Buffer.alloc(size));
    const manifestation = repo.assets.addManifestation({ bookId, kind });
    repo.assets.addAsset({ bookId, manifestationId: manifestation.id, kind: "single", mime, totalSize: size,
      files: [{ path: file, size, start: 0, end: size, durationMs: kind === "audio" ? 1000 : 0 }] });
  }
  const inventory = repo.transferMetrics.inventory(0, 4);
  assert.equal(inventory.length, 3, "Expected the active download and two feed registrations");
  const download = inventory.find(row => row.book_id === downloadBookId);
  assert.ok(download, "Expected the active book download");
  const rows = inventory.filter(row => row.client_id === "transmission:release-feed");
  assert.deepEqual(rows.map(row => row.offer_key), [`feed:${feed.first}`, `feed:${feed.second}`]);
  repo.transferMetrics.inferTracker("books.tracker.example", "Book tracker", new Date().toISOString());
  repo.transferMetrics.inferTracker("screen.tracker.example", "Screen tracker", new Date().toISOString());
  const now = Date.now();
  for (let minute = 30; minute >= 0; minute--) {
    const at = new Date(now - minute * 60_000).toISOString();
    // Aggregate history requires a complete sample, including non-seeding registrations.
    repo.transferMetrics.writeRecord(download, {
      id: download.id, observedAt: at, verified: true, state: "download-queued", complete: false, crossSeed: false,
      sizeBytes: null, bytesDone: 0, uploadedEver: 0, downloadedEver: 0, uploadedBytes: 0, downloadedBytes: 0,
      uploadBytesPerSecond: 0, downloadBytesPerSecond: 0, seedSeconds: 0, seedSecondsRaw: 0, resets: 0,
      attributionStable: true, contents: [], trackers: [],
    });
    for (const [index, row] of rows.entries()) {
      const metric: MetricRecord = { id: row.id, observedAt: at, verified: true, state: "seeding", complete: true, crossSeed: index === 1,
        sizeBytes: (index ? 100 - 2 * minute : 100 - minute) * 1024 ** 3, bytesDone: (index ? 100 - 2 * minute : 100 - minute) * 1024 ** 3, uploadedEver: (31 - minute) * 1024 ** 3,
        downloadedEver: 10 * 1024 ** 3, uploadedBytes: (31 - minute) * 1024 ** 3, downloadedBytes: 10 * 1024 ** 3,
        uploadBytesPerSecond: Math.round((1 + Math.sin(minute * .4 + index)) * 1024 ** 2), downloadBytesPerSecond: 0,
        seedSeconds: (31 - minute) * 60, seedSecondsRaw: (31 - minute) * 60, resets: 0, attributionStable: true,
        contents: [{ media: "audio", targetId: bookId, title: "Picked Fixture Book", href: `/book/${bookId}` }],
        trackers: [{ host: index ? "screen.tracker.example" : "books.tracker.example", state: "healthy" }] };
      repo.transferMetrics.writeRecord(row, metric);
    }
    repo.transferMetrics.finishCollection(at, null);
  }
}
