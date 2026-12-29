import { expect, test } from "bun:test";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";
import { worker } from "../architecture/lifecycle-probes";
import { sourceRow } from "../architecture/lifecycle-client";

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
