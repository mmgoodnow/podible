import * as discovery from "../../src/worker/provider-step";
import { expect, spyOn, test } from "bun:test";
import bencode from "bencode";
import { createHash } from "node:crypto";
import { queueCrossSeed } from "../../src/media/cross-seed";
import { processOptimisticCrossSeeds } from "../../src/media/cross-seed-monitor";
import { storagePaths } from "../../src/media/managed-storage";
import { formatJobs } from "../../src/media/formats";
import { TorrentNotFoundError, type DownloadLocation, type TorrentClient } from "../../src/media/torrent-client";
import { AsyncLocalStorage } from "node:async_hooks";
import * as library from "../../src/library/service";
import * as selection from "../../src/worker/selection";
import * as plans from "../../src/worker/download-plan";
import * as transfers from "../../src/media/transfer-manager";
import * as reusePlanning from "../../src/media/reuse-plan";
import * as seedExecution from "../../src/media/seed-execution";
import { basename, join, resolve } from "node:path";
import { readFileSync, statSync } from "node:fs";
import { LostLease } from "../../src/runtime/lease";
import type { WorkerContext } from "../../src/worker/context";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { itemsRouter } from "../../src/rpc/items-router";
import { releaseOfferFromResult } from "../../src/media/offers";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { TV_SEASON_PACK_PROMOTION_PILOT } from "../../src/tv/season-promotion-pilot";
import { fixtureServices, fixturePieceBytes, catalog } from "../fixtures/tv-services";
import { bookTorrentMetainfo, FakeBookTorrentClient } from "../mocks/book-torrent";
import { model } from "../fixtures/model";
import * as acquisition from "@podible/engine/acquisition";
import * as demand from "@podible/engine/demand";
import * as activation from "@podible/engine/activation";
import * as observation from "@podible/engine/observation";
import * as downloads from "../../src/media/download-observation";
import * as parts from "@podible/engine/parts";
import { queueAudioEditionRequest } from "../../src/library/audio-editions";
import { movieRequestsRouter, moviesRouter } from "../../src/rpc/movies-router";
import { executeMethod } from "../../src/rpc/framework";
import { hashSessionToken } from "../../src/auth";
import { currentEffects } from "../../src/runtime/execution-effects";
import { queueTvAcquisition, queueTvSeasons } from "../../src/tv/acquisition-input";
import { album, albumClients, itemIds, offer, tracks, workId } from "../fixtures/album";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import * as pressure from "../fixtures/pressure";
import { albumJourney, bookJourney, journeyClient, movieJourney, recoveryOffers, testBookJourney, tvJourney } from "../fixtures/journeys";
import { maintenanceJourney } from "../fixtures/journey-retirement";
import { MINIMUM_SEED_SECONDS as minimum } from "../../src/media/torrent-stewardship-types";
import * as controls from "../../src/media/transfer-controls";

const journeys = [
  { family:"book", run:bookJourney },
  { family:"movie", run:movieJourney },
  { family:"TV pack", run:tvJourney },
  { family:"synthetic album", run:albumJourney },
] as const;

type Host = Awaited<ReturnType<typeof pressure.fixture>>;

function interruptPublication(f:Host, capture?:(bindings:readonly activation.PublicationBinding[])=>void) {
  const prove = activation.destinationResult;
  let interrupted = false;
  return spyOn(activation,"destinationResult").mockImplementation((bindings,evidence) => {
    const result = prove(bindings,evidence);
    if (!interrupted && result.status === "ready") {
      interrupted = true;
      capture?.(result.bindings);
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [currentEffects()!.runId]);
    }
    return result;
  });
}

for (const {family} of journeys) test(family + ": protect seeding obligations and retire only the eligible torrent record", async () => {
  await using f = await pressure.fixture();
  using destination = interruptPublication(f);
  const albumRun = family === "synthetic album" ? await albumJourney(f) : undefined;
  const acquired = albumRun ?? (family === "book" ? await testBookJourney(f,pressure.clientId)
    : family === "movie" ? await movieJourney(f,pressure.clientId)
    : await tvJourney(f,pressure.clientId));
  const {client,nativeId,items} = acquired;
  const ref = {clientId:client.id,nativeId};
  const {repo,db} = f;
  expect(inventory(f).transfers).toEqual([[nativeId]]);
  expect(db.query(`SELECT p.item_id,t.client_id,t.native_id FROM lifecycle_publications p
    JOIN lifecycle_version_origins v USING(version_id)
    JOIN lifecycle_transfers t ON t.id=v.transfer_id WHERE p.status='active' ORDER BY p.item_id`).values())
    .toEqual([...items].sort().map(item => [item,client.id,nativeId]));
  expect(inventory(f).files.map(([item])=>item)).toEqual([...items].sort());
  const members = await client.files(ref);
  expect(members).toHaveLength(family === "TV pack" ? 2 : 1);
  const files = () => members.map(({path}) => ({inode:statSync(path).ino,bytes:readFileSync(path)}));
  const before = files();
  expect(before.every(file=>file.bytes.length>0)).toBe(true);
  using retire = spyOn(controls,"retireDaemonRecord");
  if (albumRun) {
    const {disc,requestId} = albumRun;
    const token = hashSessionToken(crypto.randomUUID());
    repo.identity.createSession(f.user.id,token,null,"browser");
    const services = {itemServices:disc.services};
    const {jobId} = await executeMethod(itemsRouter.routes.withdraw,{...services,repo,
      request:new Request("http://localhost/rpc"),startTime:Date.now(),session:repo.identity.getSessionByTokenHash(token)},{requestId});
    expect(jobId).toBeNumber();
    const expired = new Date(Date.now()-(minimum+86400)*1000).toISOString();
    expect(db.run("UPDATE lifecycle_requests SET withdrawn_at=? WHERE withdrawn_at IS NOT NULL",[expired]).changes).toBe(1);
    disc.state.seedSeconds = minimum-1;
    const tick = operationDispatcher({...f.context,...services});
    repo.operations.signalTransfers();
    db.run("UPDATE operations SET due_ms=0 WHERE id=?",[repo.getJobExecution(jobId!)!.run_id]);
    expect(await tick()).toBe(true);
    expect(disc.rpc.reads).toEqual([nativeId]);
    expect(disc.rpc.sends).toEqual([]);
    expect(retire).toHaveBeenCalledTimes(1);
    expect(retire.mock.calls[0]![1]).toMatchObject({clientId:client.id,hash:nativeId});
    expect(disc.records.size).toBe(1);
    expect(files()).toEqual(before);
    retire.mockClear();
    disc.state.seedSeconds = minimum;
    await dispatchUntil(f,services,()=>repo.getJobStatus(jobId!)==="succeeded");
    expect(retire.mock.calls[0]![0]).toBe(disc.services.retirement);
    expect(disc.removals).toEqual(["original"]);
    expect(disc.records.size).toBe(0);
    expect(disc.rpc.sends).toHaveLength(1);
    expect(db.query("SELECT item_id FROM lifecycle_events WHERE event='retired' ORDER BY item_id").values().flat())
      .toEqual([...items].sort());
  } else {
    const media = family === "book" ? "books" : family === "movie" ? "movies" : "tv";
    const {state,pass,daemon} = await maintenanceJourney(f,client,nativeId,media);
    await pass();
    expect(state.reads).toEqual([minimum-1]);
    expect(state.removed).toEqual([]);
    expect(retire).not.toHaveBeenCalled();
    expect(repo.testRequests.pending().map(test=>test.phase)).toEqual(["released"]);
    expect(inventory(f).files.map(([item])=>item)).toEqual([...items].sort());
    expect(files()).toEqual(before);
    state.seconds = minimum;
    await pass();
    expect(repo.testRequests.pending().map(test=>test.phase)).toEqual(["withdrawn"]);
    expect(state.removed).toEqual([]);
    await pass();
    expect(state.removed).toEqual([nativeId]);
    expect(retire.mock.calls[0]![0]).toBe(daemon);
    expect(state.absent).toBe(1);
    expect(repo.registrations.review({clientId:client.id,infoHash:nativeId}).status).toBe("retired");
    await pass();
    expect(repo.testRequests.pending()).toEqual([]);
  }
  expect(retire).toHaveBeenCalledTimes(1);
  const result = retire.mock.results[0]!;
  if (result.type !== "return") throw Error("Shared removal did not return");
  expect(await result.value).toMatchObject({status:"retired"});
  const [[daemon,binding]] = retire.mock.calls;
  expect(daemon.clientId).toBe(client.id);
  expect(binding).toMatchObject({clientId:client.id,hash:nativeId});
  expect(members.every(({path})=>path.startsWith(binding.directory+"/"))).toBe(true);
  expect(files()).toEqual(before);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

function expectBookWriter(f:Host, writer:number, hashes:string[]) {
  expect(f.db.query("SELECT id FROM jobs WHERE type IN ('download','import')").all()).toEqual([]);
  const job = f.repo.getJob(writer)!;
  expect(job.type).toBe("acquire");
  for (const [part,hash] of hashes.entries()) {
    const release = f.repo.bookReleases.byInfoHash(hash)!;
    const grant = f.repo.acquisitionParts.source(job,release.id)!;
    expect(grant).toMatchObject({part,infoHash:hash,sequenceInManifestation:0});
    expect(f.repo.acquisitionParts.get("book:"+grant.manifestationId)).toBeNull();
    const output = f.repo.assets.findAssetByProducer(writer,part);
    if (part === hashes.length-1)
      expect(output).toMatchObject({source_release_id:release.id,manifestation_id:grant.manifestationId});
    else expect(output).toBeNull();
  }
}

// Restart during the first download, then again after the client accepts the alternate.

for (const { family } of journeys) for (const late of [false,true]) test(family + (late
  ? ": discover a new replacement after a stall and recover its lost reply"
  : ": recover a stalled offer and reconcile the alternate after restart"), async () => {
  await using f = await pressure.fixture();
  using searches = spyOn(discovery, 'discoverReleases');
  let deferred = false;
  const probing = new AsyncLocalStorage<boolean>();
  const probe = selection.probeReplacement;
  using probes = spyOn(selection,"probeReplacement").mockImplementation(input =>
    probing.run(true,() => probe(input)));
  const outage = () => {
    expect(probing.getStore()).toBe(true);
    deferred = true;
  };
  const { services:ports, failed, alternate, items, root, bytes, listings } = await recoveryOffers(f, family, late ? outage : undefined);
  using search = listings ? spyOn(library,"runSearchBatch").mockImplementation(async () => {
    if (late && !deferred) {
      outage();
      return {results:[],failures:[{kind:"unavailable",provider:"Fixture",retryAt:Date.now()+1000,status:503,message:"Offline"}]};
    }
    return {results:listings,failures:[]};
  }) : undefined;
  const services: Partial<WorkerContext> = ports;
  const writer = family === "book" ? f.repo.listJobsByType("acquire")[0]!.id : null;
  const client = journeyClient(services);
  // A checkpoint constructed only for restoration is not evidence of selection.
  // Attribute only rows actually written by save, across both database reopens.
  const choices = () => f.db.query<{ sequence:number; item_id:string }, []>(
    "SELECT sequence,item_id FROM lifecycle_events WHERE event='candidate-selected' ORDER BY sequence").all();
  const saved = new Set<number>();
  const checkpoint = selection.selectionCheckpoint;
  using selections = spyOn(selection,"selectionCheckpoint").mockImplementation((...args) => {
    const result = checkpoint(...args);
    const save = result.save;
    result.save = (...params) => {
      const previous = choices().length;
      save(...params);
      for (const row of choices().slice(previous)) saved.add(row.sequence);
    };
    return result;
  });
  // Follow the async call into the external client, not just a call to the
  // low-level registration primitive that can skip admission and layout.
  const registering = new AsyncLocalStorage<string>();
  const register = transfers.registerLibraryDownload;
  using downloads = spyOn(transfers,"registerLibraryDownload").mockImplementation((store,input) =>
    registering.run(input.metadata.infoHash, () => register(store,input)));
  const sends: { registration:string | undefined; selection:(string | null)[] }[] = [];
  let priorChoices = 0;
  const promoted: string[][] = [];
  const activate = activation.activateVerified;
  using publications = spyOn(activation,"activateVerified").mockImplementation(input =>
    activate({
      ...input,
      promote(verified) {
        expect(f.db.inTransaction).toBe(true);
        const result = input.promote(verified);
        promoted.push([...verified].sort());
        return result;
      },
    }));
  const adds: string[] = [];
  function accepted(id:string) {
    adds.push(id);
    if (id === alternate) throw Error("Lost alternate reply");
  }
  let at = Date.now();
  function stall<T extends observation.TransferObservation>(row:T) {
    at += 11 * 60_000;
    return { ...row, complete:false, state:"downloading" as const, bytesDone:0,
      downloadBytesPerSecond:0, observedAt:new Date(at).toISOString() };
  }
  const video = services.movieServices?.client ?? services.tvServices?.client;
  // Video fixtures already advance their own stall clocks.
  if (!video) {
    const inspect = client.inspect.bind(client);
    client.inspect = async (ref, files) => {
      const row = await inspect(ref, files);
      return ref.nativeId === failed && row.state !== "inactive" ? stall(row) : row;
    };
  }
  const add = client.ensureAdded.bind(client);
  client.ensureAdded = async input => {
    const rows = choices();
    sends.push({
      registration:registering.getStore(),
      selection:[...new Set(rows.slice(priorChoices).map(row => saved.has(row.sequence) ? row.item_id : null))].sort(),
    });
    priorChoices = rows.length;
    const ref = await add(input);
    accepted(ref.nativeId);
    return ref;
  };
  using removal = spyOn((services.bookTorrentClient ?? video ?? services.itemServices!.client),"removeRecord");
  using retirement = services.itemServices && spyOn(services.itemServices.retirement,"removeRecord");
  using pause = video ? spyOn(video,"quiesce") : undefined;
  const waiting = () => f.db.query(`SELECT state_json FROM operations
    WHERE status='waiting' AND stage='observe-transfer'
      AND json_extract(state_json,'$.members[0].nativeId')=?`).values(failed);
  await dispatchUntil(f,services,() => waiting().length === 1);
  expect(searches).toHaveBeenCalled();
  const first = waiting();
  expect(adds).toEqual([failed]);
  expect(inventory(f).files).toEqual([]);
  await f.reopen();
  expect(waiting()).toEqual(first);
  if (late) {
    await dispatchUntil(f,services,() => deferred);
    expect(waiting()).toHaveLength(1);
    expect(adds).toEqual([failed]);
    expect(f.db.query("SELECT sequence FROM lifecycle_events WHERE event='candidate-rejected'").values()).toEqual([]);
    if (pause) expect(pause).not.toHaveBeenCalled();
    await f.reopen();
  }

  const run = () => dispatchUntil(f,services,() => inventory(f).files.length === items.length);
  await expect(run()).rejects.toThrow("Lost alternate reply");
  expect(adds).toEqual([failed,alternate]);
  const holds = () => f.repo.registrations.state({clientId:client.id,infoHash:alternate}).users;
  const revision = () => f.repo.registrations.state({clientId:client.id,infoHash:alternate}).useRevision;
  const pendingRevision = revision();
  const pendingHold = holds();
  expect(pendingHold).toHaveLength(1);
  const pending = inventory(f);
  expect(pending.files).toEqual([]);
  const rejected = () => f.db.query(`SELECT item_id, reference ->> '$.reason', reference ->> '$.action'
    FROM lifecycle_events WHERE event='candidate-rejected' ORDER BY item_id`).values();
  const decisions = [...items].sort().map(id => [id,"stalled","next"]);
  expect(rejected()).toEqual(decisions);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
  await f.reopen();
  expect(inventory(f)).toEqual(pending);
  expect(holds()).toEqual(pendingHold);
  await run();
  await f.reopen();
  if (search) expect(search).toHaveBeenCalledTimes(late ? 2 : 0);
  expect(holds()).toEqual([]);
  expect(revision()).toBe(pendingRevision + 1);
  expect(adds).toEqual([failed,alternate]);
  expect(removal).not.toHaveBeenCalled();
  if (retirement) expect(retirement).not.toHaveBeenCalled();
  if (pause) expect(pause.mock.calls.map(([ref]) => ref.nativeId)).toEqual([failed]);
  expect(rejected()).toEqual(decisions);
  expect(f.db.query("SELECT native_id FROM lifecycle_transfers ORDER BY native_id").values().flat())
    .toEqual([failed,alternate].sort());
  expect(f.db.query("SELECT DISTINCT version_id FROM lifecycle_publications").values()).toHaveLength(1);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
  expect(f.db.query(`SELECT p.item_id,t.native_id FROM lifecycle_publications p
    JOIN lifecycle_version_origins v USING(version_id)
    JOIN lifecycle_transfers t ON t.id=v.transfer_id WHERE p.status='active' ORDER BY p.item_id`).values())
    .toEqual([...items].sort().map(id => [id,alternate]));
  const after = inventory(f);
  if (writer !== null) expectBookWriter(f,writer,[failed,alternate]);
  expect(after.files.map(row => row[0])).toEqual([...items].sort());
  for (const [item,,file] of after.files) {
    const row = f.db.query<{path:string}, [string]>("SELECT path FROM lifecycle_files WHERE id=?").get(String(file))!;
    expect(readFileSync(resolve(root,row.path))).toEqual(bytes[items.indexOf(String(item))]!);
  }
  // The lost reply rejects, so only reconciliation can return the alternate.
  const registrations = await Promise.allSettled(downloads.mock.results.flatMap(r => r.type === "return" ? [r.value] : []));
  const confirmed = registrations.flatMap(r =>
    r.status === "fulfilled" && "ref" in r.value ? [r.value.ref.nativeId] : []);
  expect({ sends, confirmed, promoted }).toEqual({
    sends:[failed,alternate].map(registration => ({ registration, selection:[...items].sort() })),
    confirmed:[failed,alternate],
    promoted:[[...items].sort()],
  });
}, 15000);

// Submit known catalog identities. The public TV selector rejects whole
// available seasons, so exercise admission below that catalog check.
async function requestAgain(f: Host, family: typeof journeys[number]["family"], userId: number, items: string[]) {
  const { repo } = f;
  switch (family) {
    case "book": {
      const bookId = Number(items[0]!.split(":")[1]);
      expect(queueAudioEditionRequest(repo, bookId, "narrated", userId).status).toBe("ready");
      break;
    }
    case "movie": {
      const token = hashSessionToken(crypto.randomUUID());
      repo.identity.createSession(userId, token, null, "browser");
      const { request } = await executeMethod(moviesRouter.routes.request, {
        repo, request:new Request("http://localhost/rpc"), startTime:Date.now(),
        session:repo.identity.getSessionByTokenHash(token),
      }, { tmdbId:fixtureMovie.tmdbId });
      expect(request.available).toBe(true);
      break;
    }
    case "TV pack": {
      const entry = repo.tv.entries()[0]!;
      const request = repo.tv.requestSeasons(userId, entry, repo.getSettings().movies.qualityPolicy, [1]);
      expect(repo.tv.missingEpisodes(request.requestId)).toEqual([]);
      expect(queueTvSeasons(repo, request.requestId)).toEqual([]);
      break;
    }
    case "synthetic album":
      expect(repo.itemJobs.request(userId, album.family, { workId, items:tracks }).jobId).toBeNull();
  }
}

function inventory(f: Host) {
  return {
    jobs:f.db.query("SELECT id FROM jobs ORDER BY id").values(),
    attempts:f.db.query("SELECT id FROM lifecycle_acquisitions ORDER BY id").values(),
    transfers:f.db.query("SELECT native_id FROM lifecycle_transfers ORDER BY id").values(),
    files:f.db.query(`SELECT item_id,version_id,file_id FROM lifecycle_publications
      JOIN lifecycle_version_files USING(item_id,version_id) WHERE status='active' ORDER BY item_id,file_id`).values(),
  };
}

function claims(f: Host, userId: number) {
  return f.db.query<{id:string; item_id:string}, [number]>(`SELECT d.id,d.item_id FROM lifecycle_demands d
    JOIN lifecycle_publications p USING(item_id) WHERE d.user_id=? AND d.withdrawn_at IS NULL
    AND p.status='active' ORDER BY d.item_id`).all(userId);
}

for (const { family, run } of journeys) test(family + ": recover a lost add and interrupted publication, verify every requested item and reuse it for shared demand", async () => {
  using dispatch = spyOn(demand,"dispatchAdmission");
  // Observe the production generator, including resumed turns, without driving
  // it ourselves or replacing any of the ports that perform the work.
  const stages = new Set<string>();
  const drive = acquisition.drive;
  using program = spyOn(acquisition, "drive").mockImplementation((work, observe) =>
    drive(work, stage => {
      stages.add(stage);
      observe?.(stage);
    }));
  using registration = spyOn(parts, "ensureRegistration");
  using groups = spyOn(plans,"registerGroup");
  using submitted = spyOn(transfers,"submitDownloads");
  const observing = new AsyncLocalStorage<boolean>();
  const watch = downloads.watchDownloads;
  using watches = spyOn(downloads,"watchDownloads").mockImplementation(input =>
    observing.run(true,() => watch(input)));
  const sealed = new Set<unknown>();
  const seal = downloads.sealObservedDownload;
  using seals = spyOn(downloads,"sealObservedDownload").mockImplementation(async (...args) => {
    const receipt = await seal(...args);
    if (observing.getStore()) sealed.add(args[3]);
    return receipt;
  });
  using download = spyOn(observation, "observeTransfers");
  await using f = await pressure.fixture();
  // Expire the real claim after destination proof, before promotion. Let the
  // production lease fence stop the writer and the dispatcher reclaim it.
  let interrupted: readonly activation.PublicationBinding[] | undefined;
  using destination = interruptPublication(f,bindings => { interrupted = bindings; });
  const { nativeId, items } = await run(f);
  expect(dispatch.mock.results.some(result=>result.type==="return" && result.value.primary?.shared===false)).toBe(true);
  for (const stage of ["observe", "inspect", "claim", "publish"]) expect(stages).toContain(stage);

  // Entry into a shared program isn't enough: the shared effects must have
  // reconciled the actual transfer and verified the exact published coverage.
  const registrations = await Promise.allSettled(registration.mock.results.flatMap(r => r.type === "return" ? [r.value] : []));
  expect(groups.mock.calls.length).toBeGreaterThanOrEqual(2);
  expect(submitted.mock.calls.length).toBe(groups.mock.calls.length);
  for (const [i,[repo,group]] of submitted.mock.calls.entries()) {
    expect(repo).toBe(groups.mock.calls[i]![0]);
    expect(group).toBe(groups.mock.calls[i]![1]);
  }
  const lost = registrations.findIndex(r => r.status === "rejected" && r.reason.message === "Lost register response");
  expect(lost).toBeGreaterThanOrEqual(0);
  const { identity } = registration.mock.calls[lost]![0];
  expect(identity.nativeId).toBe(nativeId);
  const recovered = registrations.flatMap(r => r.status === "fulfilled" && r.value.existing ? [r.value.ref] : []);
  expect(recovered).toContainEqual(identity);
  const binding = f.repo.reuseTorrent(identity);
  expect(binding?.id).toBeGreaterThan(0);
  expect(JSON.parse(binding!.location_json)).toMatchObject({rootId:expect.any(String),relativePath:expect.any(String)});
  const snapshots = await Promise.allSettled(download.mock.results.flatMap(r => r.type === "return" ? [r.value] : []));
  expect(watches.mock.calls.length).toBeGreaterThan(0);
  expect(download.mock.calls.length).toBe(watches.mock.calls.length);
  for (const [i,[input]] of download.mock.calls.entries()) {
    const watch = watches.mock.calls[i]![0];
    expect(input.parts).toBe(watch.parts);
    expect(input.wait).toBe(watch.wait);
  }
  const completed = snapshots.flatMap(r => {
    if (r.status !== "fulfilled" || !r.value || typeof r.value !== "object" ||
        !("kind" in r.value) || r.value.kind !== "complete" || !("rows" in r.value) || !Array.isArray(r.value.rows)) return [];
    return r.value.rows.filter(row => row.complete).map(row => {
      if (!("ref" in row)) throw Error("Completed transfer lacks client identity");
      expect(sealed.has(row)).toBe(true);
      return row.ref;
    });
  });
  expect(completed).toContainEqual(expect.objectContaining({ clientId:identity.clientId, nativeId }));
  const proofs = destination.mock.results.flatMap(result =>
    result.type === "return" && result.value.status === "ready" ? [result.value.bindings] : []);
  if (!interrupted) throw Error("Publication never reached the interruption point");
  expect(proofs[0]).toBe(interrupted);
  expect(proofs[1]).toEqual(interrupted);
  const verified = proofs.slice(1).flatMap(bindings => bindings.map(b => b.itemId));
  expect([...new Set(verified)].sort()).toEqual([...items].sort());

  const before = inventory(f);
  if (family === "book") {
    const jobs = f.repo.listJobsByType("acquire");
    expect(jobs).toHaveLength(1);
    expectBookWriter(f,jobs[0]!.id,[nativeId]);
  }
  expect(before.transfers).toEqual([[nativeId]]);
  expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toHaveLength(1);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
  expect([...new Set(before.files.map(row => row[0]))]).toEqual([...items].sort());
  const original = claims(f, f.user.id);
  expect(original.map(row => row.item_id)).toEqual([...items].sort());
  const other = f.repo.identity.upsertUser({ provider:"local", providerUserId:"second", username:"second", isAdmin:false });
  const adds = registration.mock.calls.length;
  const polls = download.mock.calls.length;
  using network = spyOn(globalThis, "fetch");
  await requestAgain(f, family, f.user.id, items);
  expect(claims(f, f.user.id)).toEqual(original);
  expect(claims(f, other.id)).toEqual([]);
  expect(inventory(f)).toEqual(before);
  await requestAgain(f, family, other.id, items);
  await f.reopen();
  expect(claims(f, f.user.id)).toEqual(original);
  const shared = claims(f, other.id);
  expect(shared.map(row => row.item_id)).toEqual([...items].sort());
  expect(new Set([...original, ...shared].map(row => row.id)).size).toBe(2);
  expect(inventory(f)).toEqual(before);
  expect(network).not.toHaveBeenCalled();
  expect(registration).toHaveBeenCalledTimes(adds);
  expect(download).toHaveBeenCalledTimes(polls);
}, 15000);

async function dispatchUntil(f: Host, services: Partial<WorkerContext>, done: () => boolean) {
  const tick = operationDispatcher({ ...f.context, ...services, downloadNetworkAvailable:async () => true });
  for (let turn = 0; turn < 40; turn++) {
    if (done()) return;
    f.repo.operations.signalTransfers();
    f.db.run("UPDATE operations SET due_ms=0 WHERE status IN ('ready','waiting')");
    if (!await tick()) break;
  }
  if (!done()) throw Error(JSON.stringify(f.db.query("SELECT * FROM jobs").all()));
}

async function prepareUpgrade(f: Host, family: typeof journeys[number]["family"], interruptPublication = true) {
  const { repo, settings } = f;
  const token = hashSessionToken(crypto.randomUUID());
  repo.identity.createSession(f.user.id, token, null, "browser");
  const caller = { repo, request:new Request("http://localhost/rpc"), startTime:Date.now(),
    session:repo.identity.getSessionByTokenHash(token) };
  const finish = (services: Partial<WorkerContext>, job: number) =>
    dispatchUntil(f, services, () => repo.getJobStatus(job) === "succeeded");
  switch (family) {
    case "synthetic album": {
      const disc = albumClients(f.root);
      const services = { itemServices:disc.services };
      const ctx = { ...caller, ...services };
      const request = await executeMethod(itemsRouter.routes.request, ctx, album);
      await finish(services, request.jobId!);
      const upgrade = await executeMethod(itemsRouter.routes.upgrade, ctx, { requestId:request.requestId });
      return { services, records:disc.records, requestId:request.requestId, job:upgrade.jobId!, items:itemIds, nativeId:offer("remaster").transfer.nativeId, root:f.root,
        replacement:itemIds.map(() => Buffer.alloc(disc.disc("remaster").sizeBytes,"remaster")) };
    }
    case "movie": {
      const movie = createFixtureMovieServices(settings.movies.managedRoot);
      const services = { movieServices:movie.services };
      const ctx = { ...caller, ...services };
      movie.addOffer("original", 1280);
      const { request } = await executeMethod(moviesRouter.routes.request, ctx, { tmdbId:fixtureMovie.tmdbId });
      await finish(services, request.job!.id);
      const nativeId = movie.addOffer("replacement", 1920).infoHash!;
      const upgrade = await executeMethod(movieRequestsRouter.routes.checkUpgrade, ctx, { requestId:request.id });
      return { services, job:upgrade.request.job!.id, items:["movie:" + request.targetId], nativeId, root:f.contentRoot,
        replacement:[Buffer.from("synthetic movie bytes replacement")] };
    }
    case "TV pack": {
      const root = settings.tv.managedRoot = join(f.root, "tv");
      settings.tv.plexViewPath = "/fixture/tv";
      repo.updateSettings(settings);
      const entry = { ...catalog(), key:"tvdb:307375", tmdbId:4294 };
      entry.episodes = entry.episodes.slice(0, 2).map((ep,i) => ({ ...ep, airDate:"2019-01-01",
        numbering:[{ scheme:"tvdb:aired", season:2, episode:i+1, absolute:i+13, source:"explicit-fixture" }] }));
      const request = repo.tv.requestSeasons(f.user.id, entry, settings.movies.qualityPolicy, [2]);
      const tv = fixtureServices(root);
      const services: Partial<WorkerContext> = { tvServices:tv.services,
        tvFeedMatcher:async () => [{ targetId:request.targetId, releaseIndexes:[0], reason:"Whole season" }] };
      const bytes = [Buffer.alloc(2 * fixturePieceBytes, 49), Buffer.alloc(fixturePieceBytes, 50)];
      for (const [i,ep] of entry.episodes.entries()) {
        tv.clearOffers();
        tv.addPack("single-" + i, [ep.key], { bytes:[bytes[i]!] });
        const work = queueTvAcquisition(repo, request.requestId, "initial", [request.episodeIds[i]!]);
        await finish(services, work.acquisition.job_id!);
      }
      repo.setJsonState(TV_SEASON_PACK_PROMOTION_PILOT, [request.targetId]);
      tv.services.seasonCatalog = { resolve:async () => structuredClone(entry) };
      Object.assign(tv.services.client.capabilities, { canonicalDownloads:true, recheck:true });
      const replacement = [bytes[0]!, Buffer.alloc(fixturePieceBytes, 66)];
      const pack = tv.addPack("replacement", entry.episodes.map(ep => ep.key), { bytes:replacement, reuse:true });
      const probe = tv.services.probe;
      tv.services.probe = async file => {
        const result = await probe(file);
        for (const stream of result.streams)
          if (stream.codec_type === "video" && file.endsWith("episode-2.mkv"))
            Object.assign(stream, { width:1920, height:1080 });
        return result;
      };
      const offer = { mediaType:"tv" as const, provider:pack.provider, guid:"replacement",
        title:"Anime Work Two S02 WEB", url:pack.url, infoHash:pack.infoHash, sizeBytes:pack.sizeBytes,
        seeders:3, leechers:null, raw:{} };
      Object.assign(pack, releaseOfferFromResult(offer));
      const now = new Date().toISOString();
      repo.releaseInbox.ensureFeed("season", pack.provider, "tv", now);
      const releaseIds = repo.releaseInbox.ingest("season", [offer], now);
      await finish(services, repo.createJob({ type:"tv_feed_match", payload:{ releaseIds } }).id);
      const upgrade = repo.tv.acquisitions(request.targetId).find(a => a.reason === "upgrade")!;
      return { services, job:upgrade.job_id!, items:request.episodeIds.map(id => "tv:" + request.targetId + ":" + id),
        nativeId:pack.infoHash!, root:join(root,"objects"), replacement };
    }
    case "book": {
      settings.libraryRoot = join(f.root,"books");
      settings.agents.apiKey = "fixture";
      repo.updateSettings(settings);
      const bookId = repo.catalog.createBook({ title:"Piranesi", author:"Susanna Clarke", addedByUserId:f.user.id }).id;
      const contents: Record<string, Record<string, Buffer>> = {};
      const now = new Date().toISOString();
      repo.releaseInbox.ensureFeed("books","Fixture","ebook",now);
      const releases = ["original","illustrated"].map(guid => {
        const name = guid + ".pdf";
        const bytes = Buffer.from("%PDF-1.4\nPiranesi " + guid);
        const torrentBytes = bookTorrentMetainfo(name, bytes);
        const infoHash = infoHashFromTorrentBytes(torrentBytes);
        contents[infoHash] = { [name]:bytes };
        const source = { provider:"Fixture", providerGuid:guid, url:"https://fixture.invalid/" + guid, infoHash };
        repo.registrationCache.put({ ...source, key:torrentCacheKeyFor(source), torrentBytes });
        const offer = { ...source, guid, title:"Piranesi Susanna Clarke English " + guid + " PDF",
          mediaType:"ebook" as const, sizeBytes:bytes.length, seeders:5, leechers:0, raw:{} };
        return { infoHash, bytes, ids:repo.releaseInbox.ingest("books",[offer],now) };
      });
      const selection = { selections:[{ parts:[0] }], confidence:1, reason:"Complete English edition" };
      const inspect = { selectedIndices:[0], confidence:1, reason:"Complete PDF" };
      const better = { requirements:{ work:"compatible", language:"compatible", translation:"compatible",
        narration:"compatible", abridgement:"compatible", edition:"compatible" },
        improvement:"better", reason:"Same text with illustrations" };
      const services = { bookTorrentClient:new FakeBookTorrentClient(settings.libraryRoot,{ contents, completeAfterPolls:1 }),
        modelProvider:model([selection,inspect,selection,better,inspect,...(interruptPublication ? [inspect] : []),better]).provider };
      const enqueue = (index:number) => repo.createJob({ type:"acquire", bookId, payload:{ bookId,
        media:["ebook"], feedCandidateIds:releases[index]!.ids, considerUpgrade:index === 1 } }).id;
      const first = enqueue(0);
      await dispatchUntil(f, services, () => repo.getJobStatus(first) === "succeeded" && !!repo.assets.editions(bookId).ebook);
      return { services, job:enqueue(1), items:["ebook:" + bookId], nativeId:releases[1]!.infoHash,
        root:settings.libraryRoot, replacement:[releases[1]!.bytes] };
    }
  }
}

async function mirror(f: Host, media: "movie" | "tv" | "ebook", targetId: number, bytes: Buffer[], files:string[]) {
  const { downloadRoot } = await storagePaths(f.settings, formatJobs[media].rootId);
  // Retained episodes can have identical lengths. Supply unambiguous names.
  const names = files.map(file => basename(file));
  const data = Buffer.concat(bytes);
  const metainfo = bencode.encode({ info:{ name:"Mirror", "piece length":2 ** Math.ceil(Math.log2(Math.max(16384,data.length))),
    pieces:createHash("sha1").update(data).digest(),
    files:bytes.map((file,i) => ({ length:file.length, path:[names[i]!] })) } });
  const infoHash = infoHashFromTorrentBytes(metainfo);
  const now = new Date().toISOString();
  f.repo.releaseInbox.ensureFeed("mirror","Mirror",media,now);
  const [releaseId] = f.repo.releaseInbox.ingest("mirror",[{ mediaType:media, provider:"Mirror", guid:"copy",
    title:"Mirror", url:"https://fixture.invalid/copy", infoHash, sizeBytes:data.length, seeders:1, leechers:0, raw:{} }],now);
  const operationId = crypto.randomUUID();
  const { jobId } = queueCrossSeed(f.repo,{ operationId, scope:{ media,targetId }, releaseId });
  let location: DownloadLocation | undefined, running = false, damaged = false;
  const paths = () => names.map(name => join(downloadRoot,location!.relativePath,"Mirror",name));
  const forbidden = async () => { throw Error("Unexpected repair or removal"); };
  const client: TorrentClient = {
    id:"transmission:" + crypto.randomUUID(),
    capabilities:{ pausedAdd:true, recheck:true, derivedLayouts:true, metainfoVersions:[1],
      readOnlySeeding:true, optimisticSeeding:true },
    async ensureAdded(input) {
      expect(input.seedOnly).toBe(true);
      expect(infoHashFromTorrentBytes(input.metainfo)).toBe(infoHash);
      location = input.location;
      paths().forEach((path,i) => expect(readFileSync(path).equals(bytes[i]!)).toBe(true));
      return { clientId:this.id, nativeId:infoHash };
    },
    async inspect(ref,expected) {
      if (!location) throw new TorrentNotFoundError();
      expect(ref.nativeId).toBe(infoHash);
      expect(expected?.map(({path,size}) => ({path,size}))).toEqual(
        names.map((name,i) => ({path:"Mirror/"+name,size:bytes[i]!.length})));
      return { ref, location, state:running ? "seeding" : "inactive", seedOnly:true, complete:true,
        ...(damaged && {integrityError:"piece-mismatch" as const}),
        bytesDone:data.length, sizeBytes:data.length, downloadedEver:0, downloadBytesPerSecond:0,
        observedAt:new Date().toISOString(), message:null };
    },
    async files() { return paths().map((path,index) => ({ path,index })); },
    async resumeSeedOnly() { running = true; },
    async quiesce() { running = false; },
    resume:forbidden, recheck:forbidden,
    async removeRecord(ref) {
      expect(ref.nativeId).toBe(infoHash);
      expect(damaged).toBe(true);
      expect(running).toBe(false);
      location = undefined;
    },
  };
  return { client, jobId, operationId, infoHash, size:data.length, damage() { damaged = true; },
    services:{ crossSeedAdapters:{ client:() => client, fetchMetainfo:async () => metainfo } } };
}

for (const { family } of journeys) test(family + ": cross-seed exact published files after a lost seed-only reply", async () => {
  await using f = await pressure.fixture();
  const upgraded = await prepareUpgrade(f,family,false);
  const { services, job, items, replacement } = upgraded;
  const published = () => items.map(item => {
    const row = f.db.query<{path:string},[string]>(`SELECT path FROM lifecycle_publications
      JOIN lifecycle_version_files USING(item_id,version_id) JOIN lifecycle_files ON id=file_id
      WHERE status='active' AND item_id=?`).get(item)!;
    return resolve(upgraded.root,row.path);
  });
  await dispatchUntil(f,services,() => f.repo.getJobStatus(job) === "succeeded" &&
    published().every((path,i) => readFileSync(path).equals(replacement[i]!)));
  const files = published();
  const before = inventory(f);
  expect(before.files.map(row => row[0])).toEqual([...items].sort());
  const seed = await (async () => {
    if (family !== "synthetic album") return mirror(f,family === "book" ? "ebook" : family === "movie" ? "movie" : "tv",
      Number(items[0]!.split(":")[1]),replacement,files);
    const token = hashSessionToken(crypto.randomUUID());
    f.repo.identity.createSession(f.user.id,token,null,"browser");
    const request = await executeMethod(itemsRouter.routes.reuse,{ ...services, repo:f.repo,
      request:new Request("http://localhost/rpc"), startTime:Date.now(), session:f.repo.identity.getSessionByTokenHash(token) },
      { requestId:upgraded.requestId! });
    const {transfer} = offer("mirror-a");
    return { services, jobId:request.jobId!, client:journeyClient(services), infoHash:transfer.nativeId,
      damage() { upgraded.records!.get(transfer.id)!.integrityError = "piece-mismatch"; } };
  })();
  const client: Pick<TorrentClient,"ensureAdded"> = seed.client;
  expect(f.repo.getJob(seed.jobId)!.type).toBe("torrent_reuse");
  const executing = new AsyncLocalStorage<string>();
  const execute = seedExecution.executeSeed;
  using program = spyOn(seedExecution,"executeSeed").mockImplementation(input =>
    executing.run(String(input.receipt.jobId),() => execute(input)));
  const plan = reusePlanning.planContentReuse;
  using planning = spyOn(reusePlanning,"planContentReuse").mockImplementation(input => {
    expect(executing.getStore()).toBe(String(seed.jobId));
    return plan(input);
  });
  const expectedFiles = [...new Set(before.files.map(row => row[2]))].sort();
  const seedLinks = () => f.db.query(`SELECT s.file_id,s.seeded_at IS NOT NULL FROM lifecycle_seed_files s
    JOIN lifecycle_transfers t ON t.id=s.transfer_id WHERE t.native_id=? ORDER BY s.file_id`).values(seed.infoHash);
  const admit = observation.admitSeed;
  using admission = spyOn(observation,"admitSeed").mockImplementation(input => {
    expect(executing.getStore()).toBe(String(seed.jobId));
    expect(seedLinks()).toEqual(expectedFiles.map(id => [id,0]));
    return admit(input);
  });
  const add = client.ensureAdded.bind(client);
  const calls: boolean[] = [];
  client.ensureAdded = async input => {
    expect(executing.getStore()).toBe(String(seed.jobId));
    calls.push(input.seedOnly === true);
    const ref = await add(input);
    expect(ref.nativeId).toBe(seed.infoHash);
    throw Error("Lost seed reply");
  };
  const run = () => dispatchUntil(f,seed.services,() => f.repo.getJobStatus(seed.jobId) === "succeeded");
  // Transmission fast-add requires source mtimes older than the registration second.
  const latest = Math.max(...files.map(path => statSync(path).mtimeMs));
  await Bun.sleep(Math.max(0,Math.ceil(latest / 1000) * 1000 + 1000 - Date.now()));
  await expect(run()).rejects.toThrow("Lost seed reply");
  const journal = () => f.repo.registrations.state({clientId:seed.client.id,infoHash:seed.infoHash});
  const held = journal();
  expect(held.users).toHaveLength(1);
  const intent = f.db.query(`SELECT p.operation_id,p.value_json->>'$.ref.nativeId',p.value_json->>'$.planId'
    FROM lifecycle_reuse_pending p JOIN lifecycle_reuse_operations o USING(operation_id)
    WHERE o.job_id=?`).values(seed.jobId);
  expect(intent).toEqual([[expect.any(String),seed.infoHash,expect.any(String)]]);
  await f.reopen();
  let refetches = 0;
  const offline = async ():Promise<never> => {
    refetches++;
    throw Error("Metadata provider offline after seed registration");
  };
  if ("crossSeedAdapters" in seed.services && seed.services.crossSeedAdapters)
    seed.services.crossSeedAdapters.fetchMetainfo = offline;
  else if ("itemServices" in seed.services && seed.services.itemServices)
    seed.services.itemServices.metainfo = offline;
  else throw Error("Missing fixture metadata provider");
  await run();
  expect(refetches).toBe(0);
  expect(journal()).toMatchObject({users:[],useRevision:held.useRevision + 1});
  expect(f.db.query(`SELECT p.operation_id,t.native_id,p.value_json->>'$.planId'
    FROM lifecycle_reuse_plans p JOIN lifecycle_reuse_operations o USING(operation_id)
    JOIN lifecycle_transfers t ON t.registration_id=o.value_json->>'$.outcome.torrentId'
    WHERE o.job_id=? AND o.outcome_kind='seeding' AND o.value_json->>'$.outcome.downloadedBytes'=0
    AND NOT EXISTS(SELECT 1 FROM lifecycle_reuse_pending WHERE operation_id=p.operation_id)`).values(seed.jobId)).toEqual(intent);
  expect(calls).toEqual([true]);
  const final = admission.mock.results.at(-1);
  expect(final?.type === "return" && await final.value).toMatchObject({ kind:"seeding" });
  expect(inventory(f).files).toEqual(before.files);
  files.forEach((path,i) => expect(readFileSync(path).equals(replacement[i]!)).toBe(true));
  expect(seedLinks()).toEqual(expectedFiles.map(id => [id,1]));
  expect(planning).toHaveBeenCalled();
  const operationId = String(intent[0]![0]);
  if ("operationId" in seed) expect(operationId).toBe(seed.operationId);
  const size = "size" in seed ? seed.size : [...new Set(files)].reduce((sum,file)=>sum+statSync(file).size,0);
  expect(f.repo.crossSeed.seedReceipt(operationId)).toMatchObject({
    jobId:seed.jobId, commandHash:expect.any(String),
    outcome:{kind:"seeding",infoHash:seed.infoHash,downloadedBytes:0,reusedBytes:size},
  });
  // A mismatch can arrive after the job and its lease have gone away.
  await f.reopen();
  const maintenance = f.repo.createJob({type:"torrent_stewardship_collect",maxAttempts:1});
  const context = {...pressure.claimMaintenance(f.repo,maintenance.id)(), ...seed.services};
  const monitor = () => processOptimisticCrossSeeds(context,
    "operationId" in seed ? {client:()=>seed.client} : {});
  const status = () => f.repo.crossSeed.optimisticRegistration(String(intent[0]![0]))?.status;
  await monitor();
  expect(status()).toBe("monitoring");
  seed.damage();
  await monitor();
  expect(status()).toBe("removed");
  expect(calls).toEqual([true]);
  expect(inventory(f).files).toEqual(before.files);
  files.forEach((path,i) => expect(readFileSync(path).equals(replacement[i]!)).toBe(true));
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

for (const { family } of journeys) test(family + ": resume a partial upgrade across restarts without replacing the transfer", async () => {
  await using f = await pressure.fixture();
  const upgrade = await prepareUpgrade(f, family, false);
  const { job, nativeId, items, root, replacement } = upgrade;
  const services: Partial<WorkerContext> = upgrade.services;
  const before = inventory(f);
  const notices = () => f.db.query("SELECT key FROM app_state WHERE key GLOB 'notifications:delivery:v1:event:*' ORDER BY key").values();
  const initialNotices = notices();
  expect(initialNotices.length).toBeGreaterThan(0);
  let bytes = 7;
  const partial = (row: observation.TransferObservation) => ({
    state:"downloading" as const, complete:false, downloadBytesPerSecond:1, bytesDone:bytes,
    observedAt:new Date(Date.parse(row.observedAt) + bytes).toISOString(),
  });
  // Change only the external client's report. Registration, parking and
  // resumption all run through the dispatcher, including after database reopen.
  const client = journeyClient(services);
  const inspect = client.inspect.bind(client);
  client.inspect = async (ref, files) => {
    const row = await inspect(ref, files);
    return bytes && ref.nativeId === nativeId && row.complete ? { ...row, ...partial(row) } : row;
  };
  using add = spyOn(client,"ensureAdded");
  using observe = spyOn(observation,"observeTransfers");
  const progress = () => f.db.query<{ started:number; done:number }, [string]>(`
    SELECT json_extract(m.value,'$.saved.progress.startedAt') started,
           json_extract(m.value,'$.saved.progress.lastBytes') done
    FROM operations o, json_each(o.state_json,'$.members') m
    WHERE o.status='waiting' AND o.stage='observe-transfer' AND json_extract(m.value,'$.nativeId')=?`).get(nativeId);
  const advance = () => dispatchUntil(f,services,() => progress()?.done === bytes);
  await advance();
  const first = progress()!;
  expect(first.started).toBeInteger();
  const pending = inventory(f);
  expect(pending.files).toEqual(before.files);
  expect(pending.transfers).toEqual([...before.transfers,[nativeId]]);
  await f.reopen();
  expect(progress()).toEqual(first);
  observe.mockClear();
  bytes = 14;
  await advance();
  expect(observe).toHaveBeenCalled();
  await f.reopen();
  expect(progress()).toEqual({ started:first.started, done:bytes });
  expect(inventory(f)).toEqual(pending);
  observe.mockClear();
  bytes = 0;
  await dispatchUntil(f,services,() => f.repo.getJobStatus(job) === "succeeded" &&
    inventory(f).files.every(row => !before.files.some(old => old[1] === row[1])));
  await f.reopen();
  expect(progress()).toBeNull();
  expect(notices()).toEqual(initialNotices);
  expect(observe).toHaveBeenCalled();
  expect(add.mock.calls).toHaveLength(1);
  if (family === "book") expectBookWriter(f,job,[nativeId]);
  const after = inventory(f);
  expect(after.attempts).toEqual(pending.attempts);
  expect(after.transfers).toEqual(pending.transfers);
  expect(after.files.map(row => row[0])).toEqual([...items].sort());
  for (const [item,,file] of after.files) {
    const row = f.db.query<{path:string}, [string]>("SELECT path FROM lifecycle_files WHERE id=?").get(String(file))!;
    expect(readFileSync(resolve(root,row.path))).toEqual(replacement[items.indexOf(String(item))]!);
  }
}, 15000);

for (const { family } of journeys) test(family + ": keep the original through interrupted upgrade verification and promote only verified coverage", async () => {
  await using f = await pressure.fixture();
  const { services, job, items, nativeId, root, replacement } = await prepareUpgrade(f, family);
  const expected = [...items].sort();
  const before = inventory(f);
  expect(before.files.map(row => row[0])).toEqual(expected);
  const paths = (files: typeof before.files) => files.map(row => {
    const file = f.db.query<{path:string}, [string]>("SELECT path FROM lifecycle_files WHERE id=?").get(String(row[2]))!;
    return resolve(root,file.path);
  });
  const original = paths(before.files);
  const bytes = original.map(path => readFileSync(path));
  const prove = activation.destinationResult;
  const proofs: (readonly activation.PublicationBinding[])[] = [];
  using registration = spyOn(parts,"ensureRegistration");
  using destination = spyOn(activation,"destinationResult").mockImplementation((bindings,evidence) => {
    const result = prove(bindings,evidence);
    if (result.status === "ready") {
      expect(inventory(f).files).toEqual(before.files);
      proofs.push(result.bindings);
      if (proofs.length === 1)
        f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [currentEffects()!.runId]);
    }
    return result;
  });
  const run = () => dispatchUntil(f,services,() => {
    const { files } = inventory(f);
    return f.repo.getJobStatus(job) === "succeeded" && files.length === items.length &&
      files.every(row => !before.files.some(old => old[1] === row[1]));
  });
  await expect(run()).rejects.toBeInstanceOf(LostLease);
  expect(proofs[0]!.map(b => b.itemId).sort()).toEqual(expected);
  const pending = inventory(f);
  expect(pending.files).toEqual(before.files);
  expect(pending.transfers).toEqual([...before.transfers,[nativeId]]);
  await f.reopen();
  expect(inventory(f)).toEqual(pending);
  expect(original.map(path => readFileSync(path))).toEqual(bytes);
  await run();
  expect(proofs[1]).toEqual(proofs[0]);
  expect(registration.mock.calls.map(([input]) => input.identity.nativeId)).toEqual([nativeId]);
  await f.reopen();
  if (family === "book") expectBookWriter(f,job,[nativeId]);
  const after = inventory(f);
  expect(after.transfers).toEqual(pending.transfers);
  expect(after.attempts).toEqual(pending.attempts);
  expect(after.files.map(row => row[0])).toEqual(expected);
  expect(new Set(after.files.map(row => row[1])).size).toBe(1);
  expect(before.files.some(row => row[1] === after.files[0]![1])).toBe(false);
  expect(original.map(path => readFileSync(path))).toEqual(bytes);
  expect(paths(after.files).map(path => readFileSync(path))).toEqual(expected.map(id => replacement[items.indexOf(id)]!));
  expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toHaveLength(new Set(before.files.map(row => row[1])).size + 1);
  expect(f.db.query(`SELECT a.status FROM lifecycle_acquisitions a
    WHERE a.reason='upgrade' OR EXISTS (SELECT 1 FROM lifecycle_release_sources s
      WHERE s.acquisition_id=a.id AND s.reason='upgrade')`).values()).toEqual([["finished"]]);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
}, 15000);
