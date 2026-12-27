import { expect, test } from "bun:test";
import { mkdtempDisposableSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { openDatabase } from "../../src/db";
import { crossSeedCommandSchema, seedCommandHash } from "../../src/media/cross-seed-state";
import { acquisitionQueue } from "../../src/runtime/persistence/acquisition-queue";
import { enqueueReuse } from "../../src/runtime/persistence/engine-reuse";
import { operations } from "../../src/runtime/persistence/jobs";
import { testStores } from "../fixtures/stores";
import { fixtureMovie } from "../fixtures/movie-services";

test("acquisition and reuse claims exclude each other on the same target across connections in either order", () => {
  for (const first of ["acquisition", "reuse"] as const) {
    using root = mkdtempDisposableSync(join(tmpdir(), "lifecycle-claims-"));
    const filename = join(root.path, "library.db");
    using db = openDatabase(filename);
    using other = openDatabase(filename);
    const repo = testStores(db);
    const viewer = repo.identity.upsertUser({ provider: "local", providerUserId: "1", username: "viewer" });
    const { targetId, requestId } = repo.movies.request(viewer.id, fixtureMovie, defaultVideoQualityPolicy);
    const acquire = () => repo.jobs.admit({ kind: "movie", targetId, requestId, reason: "initial" });
    const reuse = () => {
      const command = crossSeedCommandSchema.parse({ operationId: crypto.randomUUID(), scope: { media: "movie", targetId }, releaseId: 1 });
      enqueueReuse(db, { command, commandHash: seedCommandHash(command), createdAt: new Date().toISOString(), offerKey: "offer" });
    };
    const a = acquisitionQueue(db, repo.jobs.familyIdentities, new Set());
    const b = acquisitionQueue(other, repo.jobs.familyIdentities, new Set());
    if (first === "acquisition") acquire();
    reuse();
    const owner = a.claim()!;
    expect(owner.work.kind).toBe(first);
    if (first === "reuse") acquire();
    expect(b.claim()).toBeNull();
    operations(db).advance(owner.claim, () => ({ to: "done" }));
    owner.release();
    const next = b.claim()!;
    expect(next.work.kind).toBe(first === "acquisition" ? "reuse" : "acquisition");
    next.release();
    expect(db.query("SELECT id FROM jobs").values()).toEqual([]);
  }
});
