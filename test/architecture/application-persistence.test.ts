import type { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { LibraryStore } from "../../src/db/library-store";
import { identity as openIdentity } from "../../src/runtime/persistence/accounts";
import { itemJobs, openLibraryStore } from "../../src/runtime/persistence/operations";
import { OperationStore } from "../../src/db/operations";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { seerrInstance } from "../../src/movies/seerr";
import { LostLease } from "../../src/runtime/lease";
import { workerInvoker } from "../../src/worker/invoker";
import { syncSeerrRequests } from "../../src/movies/dual-write";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";
import { fixtureMovie } from "../fixtures/movie-services";
import { createFixtureSeerrSource, seerrRequest } from "../fixtures/seerr";

test("A3.1 commit admission transfer and promotion atomically and roll back interrupted writes", async () => {
  const { commitAtomically } = await import("./application-atomicity");
  await commitAtomically();
});

test("A3.1 preserve independent settings and metadata edits across delayed work", async () => {
  const { preserveEdits } = await import("./application-atomicity");
  await preserveEdits();
});

const url = "https://seerr.invalid";
const instance = seerrInstance(url);
const baseline = seerrRequest(1);
const through = seerrRequest(2).updatedAt;

function observeSync() {
  const invocation = spyOn(workerInvoker, "invoke");
  return {
    [Symbol.dispose]() { invocation.mockRestore(); },
    commands() {
      expect(invocation.mock.calls).toHaveLength(1);
      const [kind, operation, dependencies] = invocation.mock.calls[0]!;
      expect(kind).toBe("movie_dual_write_sync");
      expect(Object.is(operation, syncSeerrRequests)).toBe(true);
      const sync = dependencies as Parameters<typeof syncSeerrRequests>[0];
      if (!("advance" in sync)) throw Error("Expected an incremental sync");
      return sync;
    },
  };
}

// Keep savepoints in their parent transaction, but never credit a check in
// a transaction that ended before the write (including an autocommit write).
function traceCursorWrites(db: Database, peer: Database) {
  const writes: string[][] = [];
  const transaction = db.transaction.bind(db);
  let reads: string[] | undefined;
  db.transaction = <A extends unknown[], T>(fn: (...args: A) => T) => transaction((...args: A) => {
    if (reads) return fn(...args);
    reads = [];
    try { return fn(...args); } finally { reads = undefined; }
  });
  const query = db.query.bind(db);
  db.query = ((sql: string) => {
    const statement = sql.toLowerCase().replaceAll('"', "");
    if (db.inTransaction && statement.startsWith("select")) reads?.push(statement);
    if (/^(insert .*into|update) movie_request_feeds\b/.test(statement)) {
      writes.push(db.inTransaction && reads ? [...reads] : []);
      expect(() => peer.transaction(() => {}).immediate()).toThrow("locked");
    }
    return query(sql);
  }) as typeof db.query;
  return writes;
}

async function whileWaiting(dispatch: (pause: () => Promise<void>) => Promise<boolean>, inspect: () => void) {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const pending = dispatch(() => {
    entered.resolve();
    return release.promise;
  });
  try {
    await Promise.race([entered.promise, pending.then(() => { throw Error("Worker never reached IO"); })]);
    inspect();
  } finally {
    release.resolve();
    await pending.catch(() => {});
  }
  return pending;
}

test("A3.2 let another writer commit while the worker waits outside its transaction", async () => {
  const f = await movieLibrary();
  try {
    const { db, repo } = f;
    const settings = repo.settings.ensureSettings();
    using peer = openDatabase(db.filename);
    peer.exec("PRAGMA busy_timeout=0");
    const writer = openLibraryStore(peer);
    settings.movies.seerr.url = url;
    settings.retention.minimumFreeBytes = Number.MAX_SAFE_INTEGER;
    repo.settings.updateSettings(settings);
    const writes = traceCursorWrites(db, peer);
    function compete(jobId: number, phase: string) {
      expect(db.inTransaction).toBe(false);
      expect(writer.getJobStatus(jobId)).toBe("running");
      const job = writer.schedule({ type: "metadata_hydration", idempotencyKey: phase,
        nextRunAt: new Date(Date.now() + 60_000).toISOString() });
      expect(repo.jobs.getJobStatus(job.id)).toBe("queued");
    }

    const movie = f.enqueue("initial").job_id!;
    const disks: string[] = [];
    expect(await whileWaiting(pause => operationDispatcher(f.context, {
      async observeDisk(root) {
        expect(db.inTransaction).toBe(false);
        const disk = observeRetentionDisk(root);
        await pause();
        const result = await disk;
        disks.push(result.state);
        return result;
      },
    })(), () => compete(movie, "disk"))).toBe(true);
    expect(disks).toEqual(["known"]);
    expect(repo.operations.get(repo.jobs.getJobExecution(movie)!.run_id)).toMatchObject({ status: "waiting", lease: null });
    expect(f.fixture.stats.searches).toBe(0);

    const sync = repo.jobs.schedule({ type: "movie_dual_write_sync" });
    const { source, calls } = createFixtureSeerrSource([baseline]);
    db.exec("PRAGMA busy_timeout=0");
    using invocation = observeSync();
    using scope = spyOn(LibraryStore.prototype, "guarded");
    expect(await whileWaiting(pause => operationDispatcher({ ...f.context, seerrSource: {
      ...source, async changes(since) {
        expect(db.inTransaction).toBe(false);
        const page = await source.changes(since);
        await pause();
        return { ...page, through };
      },
    } })(), () => {
      compete(sync.id, "provider");
      expect(scope.mock.results).toHaveLength(1);
      const reader = scope.mock.results[0]!.value;
      if (!(reader instanceof LibraryStore)) throw Error("Missing live worker scope");
      const identity = openIdentity(db, reader.writeFence(db));
      const commands = invocation.commands();
      peer.transaction(() => {
        expect(identity.getUserById(f.user.id)?.id).toBe(f.user.id);
        expect(reader.jobExecutionGeneration(sync.id)).toBe(0);
        expect(commands.feed()?.cursor).toBe(baseline.createdAt);
      }).immediate();
    })).toBe(true);
    expect(calls.changes).toEqual([baseline.createdAt]);
    expect(writer.getJobStatus(sync.id)).toBe("succeeded");
    expect(peer.query("SELECT cursor FROM movie_request_feeds WHERE instance=?").get(instance)).toEqual({ cursor: through });
    expect(writes).toHaveLength(2);
    for (const transaction of writes) {
      const reads = transaction.join("\n");
      expect(reads).toContain("from operations");
      expect(reads).toContain("job_executions");
      expect(reads).toContain("execution_generation");
    }
  } finally {
    await f.close();
  }
});

test("A3.2 fence stale write handles after takeover or cancellation during IO", async () => {
  for (const fault of ["takeover", "cancel", "generation"]) {
    const f = await movieLibrary();
    try {
      const { db, repo } = f;
      const settings = repo.settings.ensureSettings();
      using peer = openDatabase(db.filename);
      peer.exec("PRAGMA busy_timeout=0");
      const writer = openLibraryStore(peer);
      const operations = new OperationStore(peer, () => {});
      settings.movies.seerr.url = url;
      repo.settings.updateSettings(settings);
      const job = repo.jobs.schedule({ type: "movie_dual_write_sync" });
      const id = repo.jobs.getJobExecution(job.id)!.run_id;
      const { source, calls } = createFixtureSeerrSource([baseline]);
      using invocation = observeSync();
      using scope = spyOn(LibraryStore.prototype, "guarded");
      const run = whileWaiting(pause => operationDispatcher({ ...f.context, seerrSource: {
        ...source, async changes(since) {
          const page = await source.changes(since);
          await pause();
          return { ...page, through };
        },
      } })(), () => {
        expect(db.inTransaction).toBe(false);
        const sync = invocation.commands();
        // Identity and item writers do not belong to sync. Scope independent
        // handles with the very same live lease and generation check.
        expect(scope.mock.calls).toHaveLength(1);
        const scoped = scope.mock.results[0]!.value;
        if (!(scoped instanceof LibraryStore)) throw Error("Missing live worker scope");
        const saved = scoped.transaction.bind(scoped);
        const identity = openIdentity(db, scoped.writeFence(db));
        const items = itemJobs(db, scoped).store;
        const approved = seerrRequest(2);
        const handles = [
          sync.advance.bind(sync, through),
          identity.upsertUser.bind(identity, { provider: "local", providerUserId: `seerr:${instance}:${approved.requestedBy.id}`, username: "stale" }),
          sync.admitApproved.bind(sync, approved, fixtureMovie),
          items.request.bind(items, { id: "stale", userId: f.user.id, family: "example", workId: "example:stale",
            items: [{ id: "stale:item", format: "track", policyKey: "default" }] }),
        ];
        const current = operations.get(id)!;
        if (!current.lease) throw Error("Expected a running lease");
        const claim = { ...current, lease: current.lease };
        expect(repo.movieSeerr.feed(instance)?.cursor).toBe(baseline.createdAt);
        expect(handles).toHaveLength(4);
        // Prove these are live commands, not missing capabilities or invalid
        // inputs. Roll them back to replay the identical calls after revocation.
        expect(() => saved(() => {
          for (const write of handles) write();
          expect(repo.movieSeerr.feed(instance)?.cursor).toBe(through);
          expect(sync.imported(approved.id)).toBe(true);
          expect(repo.jobs.listJobsByType("movie_acquire")).toHaveLength(1);
          expect(repo.itemJobs.store.item("stale:item").claims).toBe(1);
          expect(repo.identity.listUsers()).toHaveLength(2);
          throw Error("rollback live handles");
        })).toThrow("rollback live handles");
        if (fault === "takeover") {
          peer.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
          const winner = operations.claim(job.type, { id, leaseMs: 90_000, concurrency: 1 })!;
          expect(winner.lease).not.toBe(claim.lease);
          operations.checkpoint(winner, { winner: true });
        } else if (fault === "cancel") {
          expect(writer.cancel(job.id).status).toBe("cancelled");
        } else {
          // The claim is still valid at entry. Invalidate just the generation
          // after writing the result: the final UPDATE must roll back both.
          const bump = "UPDATE jobs SET execution_generation=execution_generation+1 WHERE id=?";
          expect(() => repo.operations.advance(claim, () => {
            repo.movieSeerr.advance(instance, through);
            db.run(bump, [job.id]);
            return { to: "done" };
          })).toThrow(LostLease);
          expect(writer.jobExecutionGeneration(job.id)).toBe(0);
          expect(repo.movieSeerr.feed(instance)?.cursor).toBe(baseline.createdAt);
          peer.run(bump, [job.id]);
          expect(writer.jobExecutionGeneration(job.id)).toBe(1);
          expect(operations.get(id)).toEqual(claim);
        }
        for (const write of handles) expect(write).toThrow(LostLease);
        repo.jobs.transaction(() => {
          for (const write of handles) expect(write).toThrow(LostLease);
          repo.settings.setJsonState("peer", fault);
        });
        expect(repo.settings.getJsonState<string>("peer")).toBe(fault);
        expect(() => saved(() => { throw Error("Stale transaction body ran"); })).toThrow(LostLease);
        expect(() => repo.operations.checkpoint(claim, { stale: true })).toThrow(LostLease);
        expect(repo.operations.renew(claim, 90_000)).toBe(false);
        expect(() => repo.operations.advance(claim, () => {
          repo.movieSeerr.advance(instance, through);
          return { to: "done" };
        })).toThrow(LostLease);
      });
      await expect(run).rejects.toBeInstanceOf(LostLease);
      expect(calls.changes).toEqual([baseline.createdAt]);
      expect(repo.identity.listUsers().map(user => user.id)).toEqual([f.user.id]);
      expect(writer.listJobsByType("movie_acquire")).toHaveLength(0);
      expect(repo.movieSeerr.origin(instance, 2)).toBeNull();
      expect(peer.query("SELECT id FROM lifecycle_works WHERE id='example:stale'").get()).toBeNull();
      expect(operations.get(id)).toMatchObject({
        status: fault === "cancel" ? "cancelled" : "running", failures: 0,
        state_json: fault === "takeover" ? '{"winner":true}' : null,
      });
      if (fault === "generation") {
        peer.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
        expect(() => operations.claim(job.type, { id, leaseMs: 90_000, concurrency: 1 })).toThrow(LostLease);
      }
      expect(peer.query("SELECT cursor FROM movie_request_feeds WHERE instance=?").get(instance)).toEqual({ cursor: baseline.createdAt });
    } finally {
      await f.close();
    }
  }
});

test("A3.3 restart after lost replies and reconcile each effect before new policy", async () => {
  const { restartAfterLostReplies } = await import("./application-unknown");
  await restartAfterLostReplies();
});

test("A3.3 hold ambiguous effects across changed demand without replay or replacement", async () => {
  const { holdAmbiguousEffects } = await import("./application-unknown");
  await holdAmbiguousEffects();
});
