import { randomUUID } from "node:crypto";
import type { TestStores } from "./stores";
import { crossSeedCommandHash, crossSeedCommandSchema } from "../../src/media/cross-seed-state";

export const stamp = "2026-11-14T20:00:00.000Z";
export const audioReleases = [
  "First cross-seed release", "Older skipped audiobook", "Newer skipped audiobook", "Second cross-seed release",
  "Pending cross-seed release", "Picked audiobook release", "Ignored audiobook release",
].map((title, i) => ({ title, mediaType: "audio" as const, provider: "Fixture Indexer", guid: String(i), infoHash: null,
  seeders: 10, leechers: 1, sizeBytes: null, raw: {}, url: "https://provider.invalid/torrent" }));

// Old inbox pages can still reference dispatch receipts from before engine decisions.
export function archivedFeedReview({db}: TestStores, release: number, kind: string,
  target: number, revision: string, receipt: number, note: string) {
  db.run(`INSERT INTO release_considerations
    (release_id,target_kind,target_id,target_revision,job_id,source_job_id,decision_note,created_at)
    VALUES(?,?,?,?,?,?,?,?)`,[release,kind,target,revision,receipt,receipt,note,new Date().toISOString()]);
}

export function seedReceipt(book: number, releaseId: number) {
  const command = crossSeedCommandSchema.parse({ operationId: randomUUID(), releaseId, scope: { media: "audio", targetId: book } });
  return { command, commandHash: crossSeedCommandHash(command), jobId: 1, createdAt: stamp };
}

export function makeReleaseFeedFixture(repo: TestStores) {
  const book = repo.catalog.createBook({ title: "Picked Fixture Book", author: "Fixture Author" }).id;
  const feedId = "autobrr:release-feed-ordinals";
  repo.releaseInbox.ensureFeed(feedId, "Fixture Indexer", "audio", stamp);
  const [first, , , second, pending, picked, ignored] = repo.releaseInbox.ingest(feedId, audioReleases, stamp);
  repo.releaseInbox.recordPick(picked, "audio", book, "initial");
  const recordSeed = (releaseId: number, sourceIds: string[], at?: string) => {
    const receipt = seedReceipt(book, releaseId);
    const { operationId, scope } = receipt.command;
    repo.crossSeed.saveReceipt(receipt);
    if (at) {
      const ref = { clientId: "transmission:release-feed", nativeId: releaseId.toString(16).padStart(40, "0") };
      const location = { rootId: "books", relativePath: ref.nativeId };
      const torrent = repo.reuse.reserveReuseTorrent(ref, location, "feed:" + releaseId, scope, operationId);
      repo.crossSeed.recordOutcome(receipt, { kind: "seeding", reason: "Fixture seed", at, torrentId: torrent.id }, sourceIds);
    }
    return receipt;
  };
  return { first, second, pending, picked, ignored, recordSeed, book };
}
