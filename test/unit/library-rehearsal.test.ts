import { forRehearsal, forStateRead } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { link, lstat, mkdir, mkdtemp, readFile, realpath, rename, rm, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { advanceRehearsal, prepareRehearsal, rehearsalStatus } from "../../src/media/library-rehearsal";

async function fixture(mode: "radarr" | "sonarr" = "radarr", amount = 1) {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(),"podible-rehearsal-")));
  const legacy = path.join(root,"legacy"), title = path.join(legacy,"Title"), destination = path.join(root,"managed");
  await mkdir(title,{recursive:true});
  await mkdir(destination);
  const db = new Database(path.join(root,"app.sqlite"));
  initializeApplication(db);
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.storageRoot = destination;
  settings.movies.shadow.radarrUrl = "https://migration.invalid/radarr";
  settings.movies.shadow.radarrApiKey = "fixture-private";
  settings.tv.sonarrUrl = "https://migration.invalid/sonarr";
  settings.tv.sonarrApiKey = "fixture-private";
  repo.settings.updateSettings(settings);
  const files = Array.from({length:amount},(_, i) => ({
    id:i+1, movieId:11, seriesId:11, relativePath:`${i+1}.mkv`, size:3,
  }));
  await Promise.all(files.map(file=>writeFile(path.join(title,file.relativePath),"abc")));
  const calls: string[] = [];
  const fetcher = Object.assign(async (url: URL, request?: RequestInit) => {
    expect(request?.method).toBe("GET");
    expect(request?.redirect).toBe("manual");
    calls.push(url.pathname+url.search);
    if (/\/(?:movie|series)\/11$/.test(url.pathname)) return Response.json({id:11,title:"Fixture",path:title,tmdbId:12,tvdbId:12});
    if (url.pathname.endsWith("/episode")) return Response.json(files.map(file => ({
      id:file.id, seriesId:11, episodeFileId:file.id, seasonNumber:1, episodeNumber:file.id,
    })));
    return Response.json(files);
  }, {preconnect:fetch.preconnect}) as typeof fetch;
  return { repo, settings, title, destination, legacy, root, calls, files, db,
    plan: (overrides: Partial<{sourceRoot: string; catalogId: number}> = {}) => prepareRehearsal(forRehearsal(repo),settings,
      {source:mode,sourceId:11,catalogId:12,sourceRoot:legacy,...overrides}, {fetcher}),
    async [Symbol.asyncDispose]() { db.close(); await rm(root,{recursive:true,force:true}); },
  };
}

test("staging and rollback preserve the original and an existing cross-seed hardlink", async () => {
  await using f = await fixture();
  const original = path.join(f.title,"1.mkv"), crossSeed = path.join(f.root,"external-cross-seed.mkv");
  await link(original,crossSeed);
  const plan = (await f.plan()).rehearsal!;
  expect(plan).toMatchObject({phase:"planned",total:1,processed:0,bytes:3,issue:null});
  expect(f.calls.sort()).toEqual(["/radarr/api/v3/movie/11","/radarr/api/v3/moviefile?movieId=11"]);
  expect(JSON.stringify(plan)).not.toContain(f.root);
  const folder = path.join(f.destination,".podible-migration",plan.id), staged = path.join(folder,"1.mkv");
  await expect(lstat(folder)).rejects.toMatchObject({code:"ENOENT"});
  const stage = () => advanceRehearsal(forRehearsal(f.repo),{id:plan.id,action:"stage"});
  expect(stage().rehearsal).toMatchObject({phase:"staged",processed:1,issue:null});
  expect(stage().rehearsal?.phase).toBe("staged");
  const expected = await lstat(original);
  expect((await lstat(staged)).ino).toBe(expected.ino);
  const backup = path.join(folder,"retained","1.mkv");
  // Simulate the Arr path disappearing before rollback. The original torrent link still exists.
  await rename(original,path.join(f.title,"old.mkv"));
  expect(advanceRehearsal(forRehearsal(f.repo),{id:plan.id,action:"roll-back"}).rehearsal?.phase).toBe("rolled-back");
  await expect(lstat(staged)).rejects.toMatchObject({code:"ENOENT"});
  expect((await lstat(backup)).ino).toBe(expected.ino);
  expect(await readFile(crossSeed,"utf8")).toBe("abc");
  expect(f.repo.jobs.listRecentJobs(10)).toEqual([]);
});

test("TV rehearsal resumes a partial manifest from a reopened DB and stops on a replaced source", async () => {
  await using f = await fixture("sonarr",9);
  const id = (await f.plan()).rehearsal!.id;
  const first = advanceRehearsal(forRehearsal(f.repo),{id,action:"stage"}).rehearsal;
  expect(first).toMatchObject({phase:"staging",processed:8,issue:null});
  await rename(path.join(f.title,"9.mkv"),path.join(f.title,"original-9.mkv"));
  await writeFile(path.join(f.title,"9.mkv"),"xyz");
  using reopened = new Database(f.db.filename);
  const restarted = testStores(reopened);
  expect(rehearsalStatus(forStateRead(restarted)).rehearsal?.processed).toBe(8);
  const changed = advanceRehearsal(forRehearsal(restarted),{id,action:"stage"}).rehearsal;
  expect(changed).toMatchObject({phase:"staging",processed:8});
  expect(changed?.issue).toContain("changed since");
  expect(advanceRehearsal(forRehearsal(restarted),{id,action:"roll-back"}).rehearsal?.phase).toBe("rolling-back");
  expect(advanceRehearsal(forRehearsal(restarted),{id,action:"roll-back"}).rehearsal?.phase).toBe("rolled-back");
  expect(await readFile(path.join(f.title,"9.mkv"),"utf8")).toBe("xyz");
});

test("rejects catalog mismatch, overlapping roots and source symlinks without saving a rehearsal", async () => {
  await using f = await fixture();
  await expect(f.plan({catalogId:13})).rejects.toThrow("identity");
  await expect(f.plan({sourceRoot:f.root})).rejects.toThrow("separate");
  const original = path.join(f.title,"1.mkv");
  await rename(original,path.join(f.title,"real.mkv"));
  await symlink(path.join(f.title,"real.mkv"),original);
  await expect(f.plan()).rejects.toThrow("regular file");
  expect(rehearsalStatus(forStateRead(f.repo))).toEqual({rehearsal:null});
});
