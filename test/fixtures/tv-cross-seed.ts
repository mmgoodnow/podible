import { forRememberSelectedCopies } from "./inputs";
import { createHash, randomUUID } from "node:crypto";
import { crossSeedCommandSchema, crossSeedCommandHash } from "../../src/media/cross-seed-state";
import { planContentReuse } from "../../src/media/reuse-plan";
import { rememberSelectedCopies } from "../../src/media/selected-copies";
import type { TestStores } from "./stores";

export function seedTvCrossSeed(repo: TestStores, targetId: number, title: string, fileIds: string[], options?: { legacy: boolean }) {
  const operationId = randomUUID();
  const infoHash = createHash("sha1").update(operationId).digest("hex");
  const scope = { media: "tv", targetId } as const;
  const primary = { key: operationId, title, provider: "Primary", url: "https://private.invalid/primary",
    infoHash, sizeBytes: 42, seeders: 1, attributes: {} };
  const selectionCopyId = rememberSelectedCopies(forRememberSelectedCopies(repo), scope, targetId, primary, [{
    ...primary, key: randomUUID(), title: title + " https://tracker.invalid/private-token",
    provider: "Fixture Indexer", url: "https://private.invalid/download",
  }]).copies[0]!.id;
  const command = crossSeedCommandSchema.parse({ operationId, selectionCopyId, scope });
  const job = repo.jobs.createJob({ type: "torrent_reuse" });
  const ref = { clientId: "transmission:fixture", nativeId: infoHash };
  const location = { rootId: "tv", relativePath: "private-path" };
  const receipt = { command, commandHash: crossSeedCommandHash(command), jobId: job.id, createdAt: job.created_at };
  repo.crossSeed.saveReceipt(receipt);
  const record = repo.reuse.reserveReuseTorrent(ref, location, "selected-copy", scope, operationId);
  let planId: string | undefined;
  if (!options?.legacy) {
    const plan = planContentReuse({
      candidate: { identity: { v1: infoHash }, files: fileIds.map((_, i) => ({ path: `episode-${i}.mkv`, size: 10 })) },
      sources: fileIds.map((id, i) => ({
        id, path: `/fixture/episode-${i}.mkv`, size: 10,
        root: { path: "/fixture", device: "1", inode: "1",
          marker: { name: "marker", ownerId: "fixture", sha256: "0".repeat(64), device: "1", inode: "2" } },
        identity: { device: "1", inode: String(i + 3), size: 10, mtimeNs: "0", ctimeNs: "0" },
      })),
      policy: { version: 1, minReuseRatio: 1, maxExtraDownloadBytes: 0 },
    });
    repo.crossSeed.recordOptimistic(operationId, { planId: plan.id, ref, location, plan });
    planId = plan.id;
  }
  repo.crossSeed.recordOutcome(receipt, {
    kind: "seeding", at: job.created_at, torrentId: record.id, reusedBytes: 42, infoHash, planId, reason: "private diagnostic",
  }, fileIds);
  return { operationId, infoHash, torrentId: record.id, transferId: record.transfer_id };
}
