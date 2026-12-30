import assert from "node:assert/strict";
import { acquireLabSource, reuseLabSource } from "../fixtures/lab-reuse";
import { seedOnlyIntentDirectory } from "../../src/media/seed-only-state";
/** Real local daemon with host-mounted storage. All media and trackers are synthetic. */
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { createHash, randomUUID } from "node:crypto";
import bencode from "bencode";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { prepareTransmission } from "../../src/media/managed-transmission";
import { TransmissionAdapter, TransmissionRpc } from "../../src/media/transmission-client";
import { inspectMetainfo } from "../../src/media/metainfo";

const base = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "podible-crossseed-lab-")));
const name = `podible-crossseed-${randomUUID().slice(0, 8)}`;
const original = Buffer.alloc(2 * 1024 ** 2 + 213, 42), desired = Buffer.from(original);
desired[desired.length - 1] = 43;
const files = [{ path: "Pack/renamed.mkv", bytes: desired }, { path: "Pack/tracker.nfo", bytes: Buffer.from("candidate tracker sidecar") }];
const root = path.join(base, "media"), engine = path.join(base, "engine");
await fs.mkdir(root);
const identity = prepareTransmission(engine);
const configPath = path.join(engine, "settings.json");
const settingsFile = JSON.parse(await fs.readFile(configPath, "utf8"));
Object.assign(settingsFile, { "rpc-bind-address": "0.0.0.0", "rpc-whitelist-enabled": false, "rpc-host-whitelist-enabled": false });
await fs.writeFile(configPath, JSON.stringify(settingsFile), { mode: 0o600 });
const server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch(request) {
  const url = new URL(request.url);
  if (url.pathname === "/announce") return new Response(bencode.encode({ interval: 60, peers: Buffer.alloc(0), complete: 1, incomplete: 0 }));
  if (url.pathname === "/unavailable") return new Response(bencode.encode({ "failure reason": "Temporary tracker outage" }));
  const file = files.find(file => url.pathname === `/seed/${file.path}`);
  if (!file) return new Response(null, { status: 404 });
  const range = /bytes=(\d+)-(\d*)/.exec(request.headers.get("range") ?? "");
  if (!range) return new Response(file.bytes);
  const from = Number(range[1]), to = Math.min(file.bytes.length - 1, range[2] ? Number(range[2]) : file.bytes.length - 1);
  return new Response(file.bytes.subarray(from, to + 1), { status: 206, headers: { "content-range": `bytes ${from}-${to}/${file.bytes.length}` } });
} });
const endpoint = `http://host.docker.internal:${server.port}`;
function meta(name: string, entries: { path: string; bytes: Buffer }[]) {
  const data = Buffer.concat(entries.map(file => file.bytes)), hashes: Buffer[] = [];
  for (let i = 0; i < data.length; i += 16384) hashes.push(createHash("sha1").update(data.subarray(i, i + 16384)).digest());
  return new Uint8Array(bencode.encode({ announce: `${endpoint}/announce`,
    "announce-list": [[`${endpoint}/announce`], [`${endpoint}/unavailable`]], "url-list": [`${endpoint}/seed/`],
    info: { name, "piece length": 16384, pieces: Buffer.concat(hashes),
      files: entries.map(file => ({ path: [path.basename(file.path)], length: file.bytes.length })) } }));
}
async function docker(...args: string[]) {
  const child = Bun.spawn(["docker", ...args], { stdout: "pipe", stderr: "pipe" });
  const text = await new Response(child.stdout).text(), errors = await new Response(child.stderr).text();
  if (await child.exited) throw new Error(`Local daemon lab failed: ${errors}`);
  return text.trim();
}
const db = new Database(path.join(base, "app.sqlite")); initializeApplication(db);
const repo = testStores(db), settings = repo.settings.ensureSettings();
settings.movies.managedRoot = root;
settings.movies.plexViewPath="/fixture/plex/movies";
settings.retention.minimumFreeBytes=1024**2;
repo.settings.updateSettings(settings);
try {
  const owner=await fs.stat(base);
  await docker("run", "--rm", "--detach", "--name", name, "--user",owner.uid+":"+owner.gid,"--publish", "127.0.0.1::9091", "--volume", `${base}:${base}`,
    "--entrypoint", "transmission-daemon", process.env.PODIBLE_LAB_IMAGE ?? "podible-ci-lab:verify", "--foreground", "--config-dir", engine);
  const published = await docker("port", name, "9091/tcp"), port = published.split(":").at(-1);
  const rpc = new TransmissionRpc({ url: `http://127.0.0.1:${port}/transmission/rpc`, username: identity.username, password: identity.password });
  for (let attempt = 0;; attempt++) {
    try { await rpc.call("session-get"); break; }
    catch { if (attempt >= 100) throw new Error("Local daemon was not ready"); await Bun.sleep(100); }
  }
  const client = new TransmissionAdapter({ clientId: `transmission:${identity.id}`, roots: { movies: path.join(root, "downloads") },
    ownershipTag: "Podible Movies", rpc, seedOnlyIntentDirectory:seedOnlyIntentDirectory(engine) });
  const source=await acquireLabSource(repo,"movie",original);
  const {canonical}=source;
  const viewRoot=path.join(root,"views","plex","movies");
  const views=(await fs.readdir(viewRoot,{recursive:true})).filter(v=>v.endsWith(".mkv"));
  assert.equal(views.length,1);
  const viewPath=path.join(viewRoot,views[0]!);
  assert.equal(await fs.realpath(viewPath),canonical);
  const oldLocation = { rootId: "movies", relativePath: "stalled" }, oldPath = path.join(root, "downloads/stalled/Original/old.mkv");
  await fs.mkdir(path.dirname(oldPath), { recursive: true });
  await fs.writeFile(oldPath, original.subarray(0, original.length - 16384));
  const old = await client.ensureAdded({ metainfo: meta("Original", [{ path: "old.mkv", bytes: original }]), location: oldLocation });
  const discovery=process.env.PODIBLE_LAB_DISCOVERY ?? "rss";
  if (discovery!=="selection" && discovery!=="rss") throw Error("Unknown lab discovery mode");
  // A partial pack includes a changed piece and an absent sidecar. The
  // worker cannot grant a read-only registration that could require writes.
  const partial=meta("Pack",files);
  const rejected=await reuseLabSource(repo,source,client,partial,discovery);
  assert.equal(rejected?.kind,"skipped",JSON.stringify(rejected));
  assert.equal(rejected?.reason,"protected");
  assert.deepEqual((await rpc.call("torrent-get",{ids:[inspectMetainfo(partial).infoHash],fields:["id"]})).torrents,[]);
  const exact=meta("Mirror",[{path:"Mirror/renamed.mkv",bytes:original}]);
  const metadata=inspectMetainfo(exact);
  const outcome=await reuseLabSource(repo,source,client,exact,discovery);
  assert.equal(outcome?.kind,"seeding",JSON.stringify(outcome));
  const ref={clientId:client.id,nativeId:metadata.infoHash};
  const link=(await client.files(ref))[0]!.path;
  assert.ok((await fs.lstat(link)).isSymbolicLink());
  assert.equal(await fs.readlink(link),canonical);
  assert.equal((await client.inspect(ref)).seedOnly,true);
  assert.ok((await fs.readFile(canonical)).equals(original));
  assert.equal(await fs.realpath(viewPath),canonical);
  assert.equal((await client.inspect(old)).complete,false);
  assert.ok((await fs.readFile(oldPath)).equals(original.subarray(0,original.length-16384)));
  const fields = await rpc.call("torrent-get", { ids: [metadata.infoHash], fields: ["downloadedEver", "totalSize", "trackerStats"] });
  const tracker = (fields.torrents as { trackerStats: { lastAnnounceSucceeded: boolean }[]; downloadedEver: number; totalSize: number }[])[0]!;
  assert.equal(tracker.downloadedEver,0);
  console.log(JSON.stringify({ result: "passed", discovery, outcome, partial: rejected, downloadedEver: tracker.downloadedEver,
    canonicalUnchanged: true, plexSelectionUnchanged: true, oldStalledRecordRetained: true, layout:"symlink",
    trackerAnnouncements: tracker.trackerStats.map(t => t.lastAnnounceSucceeded) }, null, 2));
} finally {
  server.stop(true);
  await docker("rm", "--force", name).catch(() => {});
  db.close(); await fs.rm(base, { recursive: true, force: true });
}
