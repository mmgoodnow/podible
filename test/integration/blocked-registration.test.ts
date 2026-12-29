import { expect, test } from "bun:test";
import { InventoryStore } from "@podible/lifecycle/store";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { probeVideo } from "../../src/media/probe-video";
import { fixture } from "../fixtures/pressure";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { videoClock } from "../fixtures/video-providers";
import { scenario } from "../architecture/lifecycle-library";
import { worker } from "../architecture/lifecycle-probes";
import { external, sourceRow } from "../architecture/lifecycle-client";

for (const media of ["movie","tv"] as const) test(media+" cannot publish a source blocked between registration and activation",async()=>{
  await using f = await fixture();
  const app = await scenario(f,"blocked-"+media);
  const title = (media === "movie" ? "A Fixture Film 2024" : "A Work S02E01") + " 1080p WEB";
  const candidate = {media,title,path:title+".mkv",file:"video.mkv"};
  await app.present([candidate]);
  if (media === "movie") await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  else await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[2]});
  await app.run("crash-before-activation");
  expect(app.count("interrupted-activation")).toBe(1);
  expect(app.active()).toEqual([]);
  const hash = sourceRow(f.root,candidate).infoHash!;
  const row = f.db.query<{registration_id:number},[string]>(
    "SELECT registration_id FROM lifecycle_transfers WHERE native_id=?").get(hash);
  expect(row?.registration_id).toBeGreaterThan(0);
  f.repo.releaseHealth.recordConfirmedNuke({
    reportId:crypto.randomUUID(),sourceTorrentId:row!.registration_id,reason:"Wrong content",
  },f.user.id);
  await expect(worker(f.root,"finish")).rejects.toThrow("Source is a confirmed defective release");
  expect(app.notices()).toBe(0);
  expect(app.count("add-request")).toBe(1);
  expect(app.active()).toEqual([]);
},20_000);

test("a transfer reassigned while Plex verifies cannot authorize publication",async()=>{
  await using f = await fixture();
  const app = await scenario(f,"custody-at-verification");
  const {services} = createFixtureMovieServices(f.settings.movies.managedRoot);
  services.probe = probeVideo;
  using client = external(f.root,"finish");
  using clock = videoClock(f.db);
  using other = openDatabase(join(f.root,"app.sqlite"));
  let verified = 0;
  services.library.verify = async () => {
    expect(app.active()).toEqual([]);
    const owners = other.query<{transfer_id:string;work_id:string},[]>(
      "SELECT transfer_id,work_id FROM lifecycle_transfer_custody").all();
    expect(owners).toHaveLength(1);
    const {transfer_id,work_id} = owners[0]!;
    other.transaction(()=>new InventoryStore(other).claimCustody(transfer_id,"movie:other",work_id))();
    verified++;
    return true;
  };
  await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  const tick = operationDispatcher({...f.context,movieServices:services});
  await expect((async()=>{
    for (let turn=0;turn<20 && !verified;turn++) {
      clock.advance();
      expect(await tick()).toBe(true);
    }
  })()).rejects.toThrow("Transfer custody changed");
  expect(verified).toBe(1);
  expect(app.sql("SELECT work_id FROM lifecycle_transfer_custody")).toEqual([["movie:other"]]);
  expect(app.active()).toEqual([]);
  expect(app.notices()).toBe(0);
  expect(app.count("accepted")).toBe(1);
},20_000);
