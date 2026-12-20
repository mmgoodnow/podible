import { admitBookFormats } from "../../src/library/service";
// Entry prerequisites only. History joins these with completed journeys and
// downstream traces; never report a plan interception as execution evidence.
import { spyOn } from "bun:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { BooksRepo } from "../../src/repo";
import { queueMovieAcquisition } from "../../src/movies/service";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { bookJobs, formatJobs } from "@podible/application/formats";
import * as acquisition from "../../src/worker/acquisition-operation";
import { claimJob } from "../../src/worker/operation-admission";
import { machineHandlers } from "../../src/worker/operation-dispatcher";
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
const advance = acquisition.advanceAcquisition;

async function probe(kind: Kind, root: string) {
  using db = openDatabase(join(root, kind + ".sqlite"));
  const repo = new BooksRepo(db);
  const settings = repo.ensureSettings();
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"probe",username:"probe",isAdmin:false});
  const { services, published } = albumClients(root);
  const handlers = machineHandlers({
    repo, getSettings: () => settings, itemServices: services,
    movieServices: createFixtureMovieServices(root).services,
    tvServices: fixtureServices(root).services,
  });
  let requested: number | undefined;
  const bookJobsToCheck = new Set<number>();
  if (kind === "item_lifecycle") {
    repo.identity.createSession(user.id, hashSessionToken("probe"), null, "browser");
    const fetch = createPodibleFetchHandler(repo, Date.now(), null, {itemServices:services});
    const response = await fetch(new Request("http://localhost/rpc", {
      method:"POST", headers:{cookie:"podible_session=probe","Content-Type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method:"items.request",params:album}),
    }));
    const body = await response.json() as {result?:{jobId:number}};
    requested = body.result?.jobId;
    assert(requested, "No album job returned");
  } else if (kind === bookJobs.acquire) {
    const book = repo.catalog.createBook({title:"Probe",author:"Fixture"});
    const request = admitBookFormats(repo,book.id,["audio","ebook"]);
    requested = request.jobId;
    for (const id of request.jobIds) bookJobsToCheck.add(id);
    assert.equal(bookJobsToCheck.size,2,"Missing a requested book format");
  } else if (kind === formatJobs.movie.acquire) {
    const request = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
    requested = queueMovieAcquisition(repo, request.targetId, "initial").acquisition.job_id ?? undefined;
  } else {
    const request = repo.tv.requestSeasons(user.id, fixtureTvEntry(), settings.movies.qualityPolicy, [1]);
    requested = queueTvAcquisition(repo, request.requestId).acquisition.job_id ?? undefined;
  }
  assert(requested, "Missing queued job");

  const stop = new Error("Stop before external effects");
  const programs = new Set<object>();
  let calls = 0;
  const spy = spyOn(acquisition, "advanceAcquisition").mockImplementation((ctx, claim, route, adapter) =>
    advance(ctx, claim, route, {
      ...adapter,
      plan(scope, waits) {
        assert.equal(route, kind);
        if (route === bookJobs.acquire) assert(bookJobsToCheck.delete(scope.job.id),"Unexpected book writer");
        else assert.equal(scope.job.id, requested);
        const program = adapter.plan(scope, waits);
        // Each async generator function owns a distinct prototype, even when
        // the dispatcher wraps it in a different adapter on each invocation.
        const prototype = Object.getPrototypeOf(program);
        assert(prototype && Object.hasOwn(prototype, "constructor") === false &&
          Object.getPrototypeOf(prototype) === Object.getPrototypeOf((async function* () {}).prototype),
          "Expected an identifiable async generator program");
        programs.add(prototype);
        calls++;
        if (kind !== "item_lifecycle") throw stop;
        return program;
      },
    }));
  try {
    for (let i = 0; i < 30; i++) {
      const claim = claimJob(repo, kind);
      assert(claim, "Missing claim for " + kind);
      try {
        await handlers[kind](claim);
      } catch (error) {
        if (error !== stop) throw error;
        if (bookJobsToCheck.size) continue;
        break;
      }
      assert(kind === "item_lifecycle" && requested, "Program interception missed");
      if (repo.getJobStatus(requested) === "succeeded") break;
      db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(claim.id);
    }
    if (kind === "item_lifecycle") {
      assert(requested && repo.getJobStatus(requested) === "succeeded", "Album did not finish");
      assert.deepEqual([...published.values()].flat().map(row => row.itemId).sort(), itemIds);
    }
    assert.equal(bookJobsToCheck.size,0,"Unobserved book writer");
    assert.equal(programs.size, 1, "Expected one observed workflow");
    return {program:[...programs][0]!, calls};
  } finally {
    spy.mockRestore();
  }
}

let reference: object | undefined;
const results = [];
for (const [id,label,kind] of routes) {
  try {
    const root = mkdtempSync(join(tmpdir(),"execution-"));
    try {
      const {program,calls} = await probe(kind,root);
      if (kind === "item_lifecycle") reference = program;
      assert(reference, "Missing successful album reference");
      const pass = reference === program;
      const evidence = kind === "item_lifecycle" ? "published both tracks"
        : pass ? "same generator at entry; stops before execution" : "different program from album";
      results.push({id,label,pass,detail:kind + ": plan calls=" + calls + "; " + evidence});
    } finally {
      rmSync(root,{recursive:true,force:true});
    }
  } catch (error) {
    results.push({id,label,pass:false,detail:kind + ": " + String(error)});
  }
}
console.log(JSON.stringify(results.map(({id,pass,detail})=>({id,entry:pass,detail}))));
