import { expect, test } from "bun:test";
import { mkdtempDisposableSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { openDatabase } from "../../src/db";
import { crossSeedCommandSchema, seedCommandHash } from "../../src/media/cross-seed-state";
import { metricsId } from "../../src/db/operations";
import { metricsWork } from "../../src/db/service-operations";
import { claimObservation, createWorkerAdmission } from "../../src/worker/operation-admission";
import { enqueueReuse } from "../../src/runtime/persistence/engine-reuse";
import { operations } from "../../src/runtime/persistence/operations";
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
    const a = createWorkerAdmission(db, repo.jobs.familyIdentities, new Set());
    const b = createWorkerAdmission(other, repo.jobs.familyIdentities, new Set());
    if (first === "acquisition") acquire();
    reuse();
    const owner = a()!;
    if (!("work" in owner)) throw Error("Missing lifecycle grant");
    expect(owner.work.kind).toBe(first);
    if (first === "reuse") acquire();
    expect(b()).toBeNull();
    operations(db).advance(owner.claim, () => ({ to: "done" }));
    owner.release();
    const next = b()!;
    if (!("work" in next)) throw Error("Missing lifecycle grant");
    expect(next.work.kind).toBe(first === "acquisition" ? "reuse" : "acquisition");
    next.release();
    expect(db.query("SELECT name FROM sqlite_schema WHERE name IN ('jobs','job_executions','job_commands')").values()).toEqual([]);
  }
});

test("exclusive background and lifecycle work exclude one another across connections", () => {
  for (const first of ["exclusive", "lifecycle"] as const) {
    using root = mkdtempDisposableSync(join(tmpdir(), "lifecycle-claims-"));
    using db = openDatabase(join(root.path, "library.db"));
    using other = openDatabase(db.filename);
    const repo = testStores(db);
    const viewer = repo.identity.upsertUser({ provider: "local", providerUserId: "1", username: "viewer" });
    const { targetId, requestId } = repo.movies.request(viewer.id, fixtureMovie, defaultVideoQualityPolicy);
    const enqueue = {
      lifecycle: () => repo.jobs.admit({ kind: "movie", targetId, requestId, reason: "initial" }),
      exclusive: () => repo.jobs.schedule({ type: "tv_reconcile" }),
    };
    const a = createWorkerAdmission(db, repo.jobs.familyIdentities, new Set());
    const b = createWorkerAdmission(other, repo.jobs.familyIdentities, new Set());
    enqueue[first]();
    const owner = a()!;
    expect("work" in owner).toBe(first === "lifecycle");
    enqueue[first === "lifecycle" ? "exclusive" : "lifecycle"]();
    expect(b()).toBeNull();
    operations(db).advance(owner.claim, () => ({ to: "done" }));
    owner.release();
    const next = b()!;
    expect("work" in next).toBe(first === "exclusive");
    next.release();
  }
});

test("an exclusive worker prevents a second connection claiming the observation timer", () => {
  using root = mkdtempDisposableSync(join(tmpdir(), "lifecycle-claims-"));
  using db = openDatabase(join(root.path, "library.db"));
  using other = openDatabase(db.filename);
  const repo = testStores(db);
  repo.jobs.schedule({ type: "tv_reconcile" });
  const owner = createWorkerAdmission(db, repo.jobs.familyIdentities, new Set())()!;
  expect("receipt" in owner && owner.exclusive).toBe(true);
  operations(other).enqueue(metricsId, metricsWork.kind, "observe", { v: 1 });
  const locks = new Set<string>();
  expect(claimObservation(other, locks)).toBeNull();
  expect(operations(other).get(metricsId)?.status).toBe("ready");
  operations(db).advance(owner.claim, () => ({ to: "done" }));
  owner.release();
  const timer = claimObservation(other, locks)!;
  expect(timer.claim.id).toBe(metricsId);
  expect(locks.size).toBe(1);
  timer.release();
  expect(locks.size).toBe(0);
});

test("an idle poll needs no SQLite writer lock", () => {
  using root = mkdtempDisposableSync(join(tmpdir(), "lifecycle-claims-"));
  using db = openDatabase(join(root.path, "library.db"));
  using other = openDatabase(db.filename);
  const repo = testStores(db);
  const poll = createWorkerAdmission(other, repo.jobs.familyIdentities, new Set());
  repo.jobs.schedule({ type: "tv_reconcile", nextRunAt: new Date(Date.now() + 60_000).toISOString() });
  other.exec("PRAGMA busy_timeout=0");
  db.transaction(() => expect(poll()).toBeNull()).immediate();
});
