import { forBookAdmission, forMovieAdmission, forTvAdmission } from "../fixtures/inputs";
import { admitBookFormats } from "../../src/library/service";
// Entry prerequisites only. History joins these with completed journeys and
// downstream traces; never report a plan interception as execution evidence.
import { spyOn } from "bun:test";
import assert from "node:assert/strict";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores } from "../fixtures/stores";
import { queueMovieAcquisition } from "../../src/movies/service";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { bookJobs, formatJobs } from "@podible/application/formats";
import * as acquisition from "@podible/engine/acquisition";
import { ProviderFailure } from "@podible/application/providers";
import { indexerGateway } from "../../src/media/indexer-gateway";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { observeJobs } from "../fixtures/worker-observer";
import { model } from "../fixtures/model";
import { album, albumClients, itemIds } from "../fixtures/album";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixtureServices } from "../fixtures/tv-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

const routes = [
  ["EX01", "Synthetic album publishes through the item workflow", "item_lifecycle"],
  ["EX02", "Books enter the shared generator", bookJobs.acquire],
  ["EX03", "Movies enter the shared generator", formatJobs.movie.acquire],
  ["EX04", "TV enters the shared generator", formatJobs.tv.acquire],
] as const;
type Kind = typeof routes[number][2];

async function probe(kind: Kind, root: string) {
  using db = openDatabase(join(root, kind + ".sqlite"));
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"probe",username:"probe",isAdmin:false});
  const { services, published } = albumClients(root);
  const cooldown = async (): Promise<never> => { throw new ProviderFailure("Fixture cooldown", 60_000, true); };
  settings.libraryRoot = root;
  settings.movies.managedRoot = root;
  settings.movies.plexViewPath = "/data/views/plex/movies";
  settings.tv.managedRoot = root;
  settings.tv.plexViewPath = "/data/views/plex/tv";
  settings.torznab = [{ name: "fixture", baseUrl: "https://fixture.invalid/api" }];
  repo.settings.updateSettings(settings);
  using search = spyOn(indexerGateway, "search").mockImplementation(cooldown);
  const tick = operationDispatcher({
    db: repo.db, getSettings: () => settings, itemServices: services,
    movieServices: { ...createFixtureMovieServices(root).services, search: cooldown },
    tvServices: { ...fixtureServices(root).services, search: cooldown },
    modelProvider: model(() => ({primaryQuery: "Probe Fixture", alternateQuery: null})).provider,
    onLog() {},
  });
  let requested: number | undefined;
  const bookJobsToCheck = new Set<number>();
  if (kind === "item_lifecycle") {
    repo.identity.createSession(user.id, hashSessionToken("probe"), null, "browser");
    const fetch = createPodibleFetchHandler(repo.db, Date.now(), null, {itemServices:services});
    const response = await fetch(new Request("http://localhost/rpc", {
      method:"POST", headers:{cookie:"podible_session=probe","Content-Type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method:"items.request",params:album}),
    }));
    const body = await response.json() as {result?:{jobId:number}};
    requested = body.result?.jobId;
    assert(requested, "No album job returned");
  } else if (kind === bookJobs.acquire) {
    const book = repo.catalog.createBook({title:"Probe",author:"Fixture"});
    const request = admitBookFormats(forBookAdmission(repo),book.id,["audio","ebook"]);
    requested = request.jobId;
    for (const id of request.jobIds) bookJobsToCheck.add(id);
    assert.equal(bookJobsToCheck.size,2,"Missing a requested book format");
  } else if (kind === formatJobs.movie.acquire) {
    const request = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
    requested = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition.job_id ?? undefined;
  } else {
    const request = repo.tv.requestSeasons(user.id, fixtureTvEntry(), settings.movies.qualityPolicy, [1]);
    requested = queueTvAcquisition(forTvAdmission(repo), request.requestId).acquisition.job_id ?? undefined;
  }
  assert(requested, "Missing queued job");

  const programs = new Set<object>();
  using jobs = observeJobs();
  using drive = spyOn(acquisition, "drive");
  const requestedJobs = kind === bookJobs.acquire ? new Set(bookJobsToCheck) : new Set([requested]);
  for (let i = 0; i < 30; i++) {
    assert(await tick(), "Missing admission for " + kind);
    assert.equal(drive.mock.calls.length, i + 1, "Expected one program per admission");
    assert.equal(jobs.started.length, i + 1, "Missing task invocation");
    const job = jobs.started[i]!;
    assert.equal(job.kind, kind);
    assert(requestedJobs.has(job.id), "Unexpected job");
    const [program] = drive.mock.calls[i]!;
    // Async generator functions own distinct prototypes even if wrapped by a
    // different dispatcher on each pass. Observe the actual program driven.
    const prototype = Object.getPrototypeOf(program);
    assert(prototype && !Object.hasOwn(prototype, "constructor") &&
      Object.getPrototypeOf(prototype) === Object.getPrototypeOf((async function* () {}).prototype),
      "Expected an identifiable async generator program");
    programs.add(prototype);
    const id = repo.jobs.getJobExecution(job.id)!.run_id;
    if (kind !== "item_lifecycle") {
      const state = repo.operations.get(id)!;
      assert.equal(state.status, "waiting", "Expected provider cooldown");
      assert.equal(state.stage, "wait-provider");
      if (kind === bookJobs.acquire) assert(bookJobsToCheck.delete(job.id), "Repeated book writer");
      if (!bookJobsToCheck.size) break;
    } else {
      if (repo.jobs.getJobStatus(requested) === "succeeded") break;
      db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(id);
    }
  }
  if (kind === "item_lifecycle") {
    assert.equal(repo.jobs.getJobStatus(requested), "succeeded", "Album did not finish");
    assert.deepEqual([...published.values()].flat().map(row => row.itemId).sort(), itemIds);
  }
  assert.equal(bookJobsToCheck.size, 0, "Unobserved book writer");
  assert.equal(programs.size, 1, "Expected one observed workflow");
  return {program:[...programs][0]!, calls: drive.mock.calls.length};
}

let reference: object | undefined;
const results = [];
for (const [id,label,kind] of routes) {
  try {
    const root = mkdtempSync(join(realpathSync(tmpdir()),"execution-"));
    try {
      const {program,calls} = await probe(kind,root);
      if (kind === "item_lifecycle") reference = program;
      assert(reference, "Missing successful album reference");
      const pass = reference === program;
      const evidence = kind === "item_lifecycle" ? "published both tracks"
        : pass ? "same generator at entry; parked at fixture provider" : "different program from album";
      results.push({id,label,pass,detail:kind + ": plan calls=" + calls + "; " + evidence});
    } finally {
      rmSync(root,{recursive:true,force:true});
    }
  } catch (error) {
    results.push({id,label,pass:false,detail:kind + ": " + String(error)});
  }
}
console.log(JSON.stringify(results.map(({id,pass,detail})=>({id,entry:pass,detail}))));
