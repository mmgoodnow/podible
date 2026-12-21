import { Database } from "bun:sqlite";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { initializeApplication } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores } from "./stores";

const root = await realpath(await mkdtemp(path.join(os.tmpdir(),"podible-migration-browser-")));
const legacy = path.join(root,"legacy"), movie = path.join(legacy,"Movie"), managed = path.join(root,"managed");
await mkdir(movie,{recursive:true});
await mkdir(managed);
await writeFile(path.join(movie,"film.mkv"),"movie bytes");
const db = new Database(":memory:");
initializeApplication(db);
const repo = testStores(db), settings = repo.settings.ensureSettings();
settings.storageRoot = managed;
settings.movies.shadow.radarrUrl = "https://arr.fixture.invalid/radarr";
settings.movies.shadow.radarrApiKey = "fixture-only-secret";
repo.settings.updateSettings(settings);
const admin = repo.identity.upsertUser({provider:"local",providerUserId:"migration-admin",username:"admin",displayName:"Admin",isAdmin:true});
repo.identity.createSession(admin.id,hashSessionToken("migration-browser-fixture"),null,"browser");
const realFetch = globalThis.fetch;
globalThis.fetch = Object.assign(async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
  const url = new URL(input instanceof Request ? input.url : String(input));
  if (url.hostname !== "arr.fixture.invalid" || init?.method !== "GET") throw new Error("Unexpected external fixture request");
  const entry = {id:123,tmdbId:345,title:"Rehearsal Film",path:movie,hasFile:true,monitored:true};
  if (url.pathname === "/radarr/api/v3/movie") return Response.json([entry]);
  if (url.pathname === "/radarr/api/v3/movie/123") return Response.json(entry);
  if (url.pathname === "/radarr/api/v3/moviefile" && url.searchParams.get("movieId") === "123")
    return Response.json([{id:234,movieId:123,size:11,relativePath:"film.mkv"}]);
  return new Response(null,{status:404});
}, {preconnect:realFetch.preconnect});
const handler = createPodibleFetchHandler(repo.db,Date.now());
const server = Bun.serve({hostname:"127.0.0.1",port:0,fetch:handler});
console.log(`REHEARSAL_FIXTURE=${JSON.stringify({url:server.url.origin,legacy,managed})}`);
process.on("SIGTERM",async () => { server.stop(true); db.close(); await rm(root,{recursive:true,force:true}); process.exit(0); });
