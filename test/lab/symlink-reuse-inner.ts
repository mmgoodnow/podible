import { acquireLabSource, reuseLabSource } from "../fixtures/lab-reuse";
import { silentMp3 } from "../mocks/book-torrent";
import { paperback } from "../fixtures/paperback";
/** Real application reuse execution on a non-CoW Linux filesystem; no external services. */
import assert from "node:assert/strict";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import { constants } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import bencode from "bencode";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { prepareTransmission, managedTransmission, managedBookTransmission } from "../../src/media/managed-transmission";
import { TransmissionRpc } from "../../src/media/transmission-client";
import { inspectMetainfo } from "../../src/media/metainfo";

assert.equal(process.platform, "linux", "Run inside the isolated Linux lab with /tmp on tmpfs");
const base = await fs.mkdtemp("/tmp/podible-symlink-reuse-"), root = path.join(base, "media"), engine = path.join(base, "engine");
const db = new Database(path.join(base, "app.sqlite")); initializeApplication(db);
const repo = testStores(db), settings = repo.settings.ensureSettings();
const bookMedia = process.argv.includes("--audio") ? "audio" : process.argv.includes("--ebook") ? "ebook" : null;
settings.retention.minimumFreeBytes = 1024 ** 2; // Isolated 128 MiB tmpfs.
settings.movies.managedRoot = root; settings.libraryRoot = root; repo.settings.updateSettings(settings);
settings.movies.plexViewPath="/fixture/plex/movies";
repo.settings.updateSettings(settings);
const data = bookMedia==="audio" ? Buffer.concat(Array(630).fill(silentMp3())) :
  bookMedia==="ebook" ? Buffer.concat([paperback(),Buffer.alloc(2 * 1024 ** 2,32)]) :
  Buffer.alloc(2 * 1024 ** 2 + 217, 43), pieceLength = 16384, pieces: Buffer[] = [];
for (let offset = 0; offset < data.length; offset += pieceLength)
  pieces.push(createHash("sha1").update(data.subarray(offset, offset + pieceLength)).digest());
let requests = 0, scrapes = 0;
const requestedPaths: string[] = [];
const server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch(request) {
  const pathname = new URL(request.url).pathname;
  requestedPaths.push(pathname);
  if (pathname === "/announce") return new Response(bencode.encode({ interval: 60, peers: Buffer.alloc(0), complete: 1, incomplete: 0 }));
  if (pathname === "/scrape") { scrapes++; return new Response(bencode.encode({ files: {} })); }
  if (pathname !== "/data") return new Response(null, { status: 404 });
  requests++; return new Response(data);
} });
const endpoint = `http://127.0.0.1:${server.port}`;
const bytes = bencode.encode({ announce: endpoint + "/announce", "url-list": [endpoint + "/data"],
  info: { name: `renamed.${bookMedia === "ebook" ? "pdf" : bookMedia === "audio" ? "mp3" : "mkv"}`, length: data.length, "piece length": pieceLength, pieces: Buffer.concat(pieces) } });
const metadata = inspectMetainfo(bytes);
let daemon: ReturnType<typeof Bun.spawn> | undefined;
async function until(predicate: () => Promise<boolean>, message: string) {
  const deadline = Date.now() + 45_000;
  while (!await predicate()) { if (Date.now() > deadline) throw new Error(message); await Bun.sleep(100); }
}
try {
  await fs.mkdir(root);
  const identity = prepareTransmission(engine);
  const rpc = new TransmissionRpc({ url: "http://127.0.0.1:9091/transmission/rpc", username: identity.username, password: identity.password });
  const start = async () => {
    prepareTransmission(engine);
    daemon = Bun.spawn(["transmission-daemon", "--foreground", "--config-dir", engine], { stdout: "ignore", stderr: "ignore" });
    await until(async () => { try { await rpc.call("session-get"); return true; } catch { return false; } }, "Daemon did not start");
  };
  const stop = async () => { daemon?.kill("SIGTERM"); await daemon?.exited; daemon = undefined; };
  await start();
  const client = bookMedia ? managedBookTransmission(path.join(root, ".podible", "downloads"), engine) : managedTransmission(root, engine);
  const source=await acquireLabSource(repo,bookMedia ?? "movie",data);
  const {canonical,scope,assertSelection}=source;
  await assert.rejects(fs.copyFile(canonical, path.join(base, "clone-probe"), constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE_FORCE));
  const outcome=await reuseLabSource(repo,source,client,bytes,"selection");
  assert.equal(outcome?.kind,"seeding",JSON.stringify(outcome));
  const ref = { clientId: client.id, nativeId: metadata.infoHash };
  const linked = (await client.files(ref))[0]!.path;
  assert.equal((await fs.lstat(linked)).isSymbolicLink(), true);
  assert.equal(await fs.readlink(linked), canonical);
  assert.deepEqual(await fs.readFile(canonical), data);
  assertSelection();
  await stop(); await start();
  await client.resumeSeedOnly(ref);
  await until(async () => (await client.inspect(ref)).state === "seeding", "Seed-only registration did not resume");
  assert.equal((await client.inspect(ref)).seedOnly, true);
  assert.equal(requests, 0, `Unexpected payload requests: ${JSON.stringify(requestedPaths)}`);
  assert.ok(requestedPaths.every(value => ["/announce", "/scrape"].includes(value)), `Unexpected HTTP path: ${JSON.stringify(requestedPaths)}`);
  console.log(JSON.stringify({ result: "passed", media: scope.media, cow: "unavailable", layout: "symlink", downloadedBytes: 0,
    restartedSeedOnly: true, canonicalUnchanged: true, selectedVersionUnchanged: true, trackerScrapes: scrapes }));
} finally {
  daemon?.kill("SIGTERM"); await daemon?.exited;
  server.stop(true); db.close(); await fs.rm(base, { recursive: true, force: true });
}
