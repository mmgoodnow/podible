import { finishFixtureVideo } from "../fixtures/pressure";
import { historicalSeed, historicalMatches } from "../fixtures/historical-reuse";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import {
  forCrossSeedOffer, forMovieAdmission, forQueueCrossSeed, forQueueSelectedCrossSeeds,
  forRememberSelectedCopies,
} from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { test, expect } from "bun:test";
import { promises as fs } from "node:fs";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { openDatabase } from "../../src/db";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { testStores } from "../fixtures/stores";
import { fixtureFacts } from "../fixtures/movie-services";
import { queueSelectedCrossSeeds } from "../fixtures/selected-cross-seeds";
import { rememberSelectedCopies } from "../../src/media/selected-copies";
import { fixture, execute } from "../fixtures/cross-seed";

test("restart reconciles a lost seed add before rejecting a newly confirmed bad release", async () => {
  const f = await fixture(undefined, undefined, "", true);
  try {
    await fs.utimes(f.canonical, 1, 1);
    const client = f.adapters.client!(f.command.scope);
    const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    const { jobId } = historicalSeed(forQueueCrossSeed(f.repo), f.command);
    const tick = operationDispatcher(f.ctx);
    expect(await tick()).toBe(true);
    f.db.exec(`CREATE TEMP TRIGGER lose_checkpoint BEFORE INSERT ON lifecycle_reuse_plans
      BEGIN SELECT RAISE(ABORT, 'lost checkpoint'); END`);
    await expect(tick()).rejects.toThrow("lost checkpoint");
    const ref = { clientId: client.id, nativeId: f.metadata.infoHash };
    const db = openDatabase(path.join(f.root, "app.sqlite"));
    try {
      const repo = testStores(db);
      // Binding rolled back. Another client can report this exact release
      // before the interrupted worker has recovered its own torrent ID.
      expect(repo.reuse.reuseTorrent(ref)).toBeNull();
      const pending = repo.crossSeed.pendingAdd(f.command.operationId)!;
      expect(pending.ref).toEqual(ref);
      const source = repo.transfers.reserve({...ref,clientId:"transmission:"+randomUUID()},
        pending.location, crossSeedOffer(forCrossSeedOffer(repo),f.command).key, {ownership_tag:"Podible Movies"});
      repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: source.id, reason: "Bad copy" }, admin.id);
      f.adapters.fetchMetainfo = async () => { throw new Error("Should not fetch again"); };
      db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(repo.jobs.getJobExecution(jobId)!.run_id);
      await expect(operationDispatcher({ ...f.ctx, db: repo.db })()).rejects.toThrow("no longer eligible");
      const recovered = repo.reuse.reuseTorrent(ref)!;
      expect(recovered.id).not.toBe(source.id);
      expect(repo.crossSeed.optimisticRegistration(f.command.operationId)).toMatchObject({ ref, torrentId: recovered.id });
      expect(repo.crossSeed.pendingAdd(f.command.operationId)).toBeNull();
      expect(f.counts()).toEqual({ adds: 1, resumes: 0, stops: 1 });
      expect((await client.inspect(ref)).state).toBe("inactive");
      expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
    } finally { db.close(); }
  } finally { await f.cleanup(); }
});

test("saved search, RSS and rescan share one live add in either order", async () => {
  for (const reverse of [false,true]) {
    const f = await fixture(undefined, undefined, "", true);
    try {
      await fs.utimes(f.canonical, 1, 1);
      const { scope, releaseId } = f.command;
      const copy = {...crossSeedOffer(forCrossSeedOffer(f.repo), f.command), key:"search-alias", url:"https://fixture.invalid/rotated"};
      const primary = { ...copy, key: "primary", provider: "Primary", infoHash: null };
      rememberSelectedCopies(forRememberSelectedCopies(f.repo), scope, 1, primary, [copy]);
      const routes = [
        () => queueSelectedCrossSeeds(forQueueSelectedCrossSeeds(f.repo), scope, 1, primary.key)[0]!,
        () => historicalMatches(forQueueCrossSeed(f.repo), scope, [{ releaseId: releaseId!, origin: "rss" }])[0]!.receipt,
        () => historicalMatches(forQueueCrossSeed(f.repo), scope, [{ releaseId: releaseId!, origin: "backfill-search", backfillId: randomUUID() }])[0]!.receipt,
      ];
      const [first,...rest] = reverse ? routes.reverse() : routes;
      const receipt = first!();
      const client = f.adapters.client!(scope), add = client.ensureAdded.bind(client);
      const jobs: number[] = [];
      client.ensureAdded = async input => {
        const responses = await Promise.all(rest.map(action => Promise.resolve().then(action)));
        jobs.push(...responses.map(r => r.jobId));
        return add(input);
      };
      f.command = receipt.command;
      expect((await execute(f, receipt)).outcome?.kind).toBe("seeding");
      expect(jobs).toEqual([receipt.jobId, receipt.jobId]);
      const saved = testStores(f.db).crossSeed.receipt(receipt.command.operationId)!;
      expect(saved.origins?.sort()).toEqual(["acquisition-search","backfill-search","rss"]);
      expect(saved.origin).toBe(reverse ? "backfill-search" : "acquisition-search");
      expect(saved.command).toEqual(receipt.command);
      expect(f.counts().adds).toBe(1);
      expect(f.repo.movies.target(scope.targetId)!.active_version_id).toBe(f.version);
    } finally { await f.cleanup(); }
  }
});

test("a changed torrent behind a discovery link never replaces the selected offer", async () => {
  const f = await fixture(undefined, undefined, "", true);
  const impostor = await fixture("abcdefgh", "abcdefgX", "", true);
  try {
    const receipt = historicalSeed(forQueueCrossSeed(f.repo), f.command);
    f.adapters.fetchMetainfo = async () => impostor.metainfo;
    await expect(operationDispatcher(f.ctx)()).rejects.toThrow("does not match its advertised identity");
    expect(f.repo.crossSeed.receipt(receipt.command.operationId)?.command).toEqual(f.command);
    expect(f.counts().adds).toBe(0);
    expect(f.repo.movies.target(f.command.scope.targetId)?.active_version_id).toBe(f.version);
  } finally { await f.cleanup(); await impostor.cleanup(); }
});

test("ambiguous renamed files are skipped with a reason instead of reading both", async () => {
  const f = await fixture(undefined, undefined, "", true);
  try {
    const a = queueMovieAcquisition(forMovieAdmission(f.repo), f.command.scope.targetId, "upgrade").acquisition;
    const id = randomUUID(), relativePath = `files/${id.slice(0,2)}/${id}.mkv`;
    const filename = path.join(f.root, "objects", relativePath);
    await fs.mkdir(path.dirname(filename), {recursive:true});
    await fs.writeFile(filename,"12345678");
    f.repo.movies.recordVersion(a.id, fixtureFacts(), [{id, relativePath,sizeBytes:8,probe:{}}]);
    finishFixtureVideo(f.repo, "movie", a.id, "cancelled");
    const result = await execute(f);
    expect(result.outcome?.kind).toBe("skipped");
    expect(result.outcome?.reason).toContain("same size");
    expect(f.counts().adds).toBe(0);
  } finally { await f.cleanup(); }
});

test("a client mismatch removes one of two seeds without disturbing the other", async () => {
  const f = await fixture(undefined, undefined, "", true);
  const second = await fixture("abcdefgh","abcdefgX","",true);
  try {
    await fs.utimes(f.canonical,1,1);
    const first = await execute(f);
    expect(first.outcome?.kind).toBe("seeding");
    const firstClient = f.adapters.client!(f.command.scope);
    const firstRef = {clientId:firstClient.id, nativeId:f.metadata.infoHash};
    const client = second.adapters.client!(f.command.scope);
    Object.assign(client,{id:firstClient.id});
    const entry = f.repo.releaseInbox.entries([f.command.releaseId!])[0]!;
    const feed = f.repo.releaseInbox.ensureFeed("second", "Second", "movie", new Date().toISOString());
    const [releaseId] = f.repo.releaseInbox.ingest(feed.id,[{...entry.result,provider:"Second",guid:"second",infoHash:second.metadata.infoHash}],new Date().toISOString());
    f.command = {...f.command, operationId:randomUUID(),releaseId};
    f.adapters.client = () => client;
    f.adapters.fetchMetainfo = async () => second.metainfo;
    const inspect = client.inspect.bind(client);
    let shared = false;
    client.inspect = async ref => {
      const seen = await inspect(ref);
      if (!second.counts().resumes) return seen;
      shared = f.db.query("SELECT * FROM lifecycle_transfer_files").all().length === 2;
      return {...seen,integrityError:"piece-mismatch"};
    };
    expect((await execute(f)).outcome?.kind).toBe("incompatible");
    expect(shared).toBe(true);
    expect(f.db.query("SELECT * FROM lifecycle_transfer_files").all()).toHaveLength(1);
    expect(f.repo.crossSeed.hasRegistration(first)).toBe(true);
    expect((await firstClient.inspect(firstRef)).state).toBe("seeding");
    expect(await fs.readFile((await firstClient.files(firstRef))[0]!.path,"utf8")).toBe("abcdefgh");
    expect(f.counts().stops).toBe(0);
  } finally { await f.cleanup(); await second.cleanup(); }
});
