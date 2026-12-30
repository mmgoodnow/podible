import { registerVideo, requestFixtureSeasons } from "./video-state";
import { forMovieAdmission, forTorrentStewardship } from "./inputs";
import { storedTvAttempt, admittedJob } from "./jobs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { initializeApplication } from "../../src/db";
import { testStores } from "./stores";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { prepareTransmission } from "../../src/media/managed-transmission";
import { TorrentStewardship, type StewardshipConnection } from "../../src/media/torrent-stewardship";
import { fixtureMovie } from "./movie-services";
import { fixtureTvEntry } from "./tv-catalog";
import { backfillStewardshipStatusIndex } from "../../src/media/stewardship-status-index";

if (!process.env.CONFIG_DIR) throw new Error("Fixture needs an isolated CONFIG_DIR");
const root = await fs.realpath(process.env.CONFIG_DIR), identity = prepareTransmission(path.join(root, "transmission"));
const clientId = `transmission:${identity.id}`, db = new Database(":memory:"); initializeApplication(db);
const repo = testStores(db);
const settings = repo.settings.ensureSettings(); settings.libraryRoot = path.join(root, "library");
settings.movies.managedRoot = path.join(root, "movies"); settings.tv.managedRoot = path.join(root, "tv"); repo.settings.updateSettings(settings);
const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "steward-admin", username: "Librarian", isAdmin: true });
const member = repo.identity.upsertUser({ provider: "local", providerUserId: "steward-member", username: "Reader", isAdmin: false });
repo.identity.createSession(admin.id, hashSessionToken("steward-admin"), null, "browser");
repo.identity.createSession(member.id, hashSessionToken("steward-member"), null, "browser");
const now = Date.now(), rows: Record<string, unknown>[] = [], privateSecret = "fixture-private-passkey-never-show";
function daemonRow(hash: string, directory: string, media: string, override = {}) {
  return { hashString: hash, downloadDir: directory, labels: [`Podible ${media}`], status: 6, leftUntilDone: 0, secondsSeeding: 86400, error: 0,
    trackerStats: [{ id: 1, announce: `https://tracker.invalid/${privateSecret}/announce`, isBackup: false, hasAnnounced: true,
      lastAnnounceSucceeded: true, lastAnnounceTimedOut: false, lastAnnounceTime: Math.floor(now / 1000), lastAnnounceResult: "Success" }], ...override };
}
const bookRoot = path.join(settings.libraryRoot, ".podible", "downloads"), token = randomUUID();
await fs.mkdir(bookRoot, { recursive: true }); await fs.writeFile(path.join(bookRoot, ".podible-content.json"), JSON.stringify({ id: token }));
const bookTitles = ["Healthy library book", ...Array.from({ length: 30 }, (_, index) => `Routine healthy book ${index + 1}`), "The Fifth Season", "The Unseen Archive", "Old saved report"];
for (const [index, title] of bookTitles.entries()) {
  const book = repo.catalog.createBook({ title, author: "Fixture Author" }), hash = (index + 1).toString(16).padStart(40, "0");
  const directory = path.join(bookRoot, hash); await fs.mkdir(directory);
  await fs.writeFile(path.join(directory, ".podible-book-torrent.json"), JSON.stringify({ rootToken: token, clientId, infoHash: hash }));
  repo.bookTorrents.reserve({ infoHash: hash, bookId: book.id, clientId, rootPath: bookRoot, rootToken: token,
    layout: [{ path: title + ".m4b", size: 123 }] });
  rows.push(daemonRow(hash, directory, "Books", title === "The Fifth Season" ? { status: 0, leftUntilDone: 123 } : title === "The Unseen Archive" ? { trackerStats: [], secondsSeeding: null } : {}));
}
const movie = repo.movies.request(member.id, { ...fixtureMovie, title: "Coast at Dusk" }, settings.movies.qualityPolicy);
const movieAcquisition = admittedJob(repo.jobs, queueMovieAcquisition(forMovieAdmission(repo), movie.targetId, "initial"), { status: "succeeded" }).acquisition;
registerVideo(repo.movies, movieAcquisition.id, { clientId, nativeId: "a".repeat(40) }, { rootId: "movies", relativePath: "movie" }, "fixture");
const movieDirectory = path.join(settings.movies.managedRoot, "downloads", "movie"); await fs.mkdir(movieDirectory, { recursive: true });
rows.push(daemonRow("a".repeat(40), movieDirectory, "Movies", { error: 3 }));
const tv = requestFixtureSeasons(repo.tv, member.id, { ...fixtureTvEntry(), title: "Northern Lights" }, settings.movies.qualityPolicy, [1]);
const tvAcquisition = admittedJob(repo.jobs, storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial" }).primary!), { status: "succeeded" }).acquisition;
registerVideo(repo.tv, tvAcquisition.id, { clientId, nativeId: "b".repeat(40) }, { rootId: "tv", relativePath: "tv" }, "fixture");
const tvDirectory = path.join(settings.tv.managedRoot, "downloads", "tv"); await fs.mkdir(tvDirectory, { recursive: true });
rows.push(daemonRow("b".repeat(40), tvDirectory, "TV"));
const connection: StewardshipConnection = { clientId, async get(ids) { return { torrents: rows.filter(row => ids.includes(String(row.hashString))) }; } };
const service = new TorrentStewardship(forTorrentStewardship(repo), { connection, now: () => now });
await service.collect({ operationId: randomUUID() }); await service.collect({ operationId: randomUUID() });
const stale = service.status({ limit: 50 }).items.find(item => item.label === "Old saved report")!;
const saved = repo.settings.getJsonState<{ latest: Record<string, unknown>; history: unknown[] }>(`torrent-stewardship:v1:observation:${stale.key}`)!;
saved.latest.observedAt = new Date(now - 2 * 3600_000).toISOString(); repo.settings.setJsonState(`torrent-stewardship:v1:observation:${stale.key}`, saved);
backfillStewardshipStatusIndex(db);
const calls: string[] = [], originalFetch = globalThis.fetch;
globalThis.fetch = Object.assign(async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
  const url = new URL(input instanceof Request ? input.url : String(input));
  if (url.hostname !== "127.0.0.1" || url.port !== "9091") throw new Error("Fixture forbids provider network");
  const request = JSON.parse(String(init?.body)); calls.push(request.method);
  if (request.method !== "torrent-get") throw new Error("Fixture forbids torrent controls");
  return Response.json({ result: "success", arguments: { torrents: rows.filter(row => request.arguments.ids.includes(row.hashString)) }, tag: request.tag });
}, { preconnect: originalFetch.preconnect });
const handler = createPodibleFetchHandler(repo.db, Date.now());
const server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: request => {
  if (new URL(request.url).pathname === "/__fixture/state") return Response.json({ calls, receipts: db.query("SELECT key FROM app_state WHERE key LIKE 'torrent-stewardship:v1:collection:%'").all().length });
  if (new URL(request.url).pathname === "/__fixture/all-healthy" && request.method === "POST") {
    const histories = db.query("SELECT key,value_json FROM app_state WHERE key LIKE 'torrent-stewardship:v1:observation:%'").all() as { key: string; value_json: string }[];
    for (const row of histories) {
      const value = JSON.parse(row.value_json);
      Object.assign(value.latest, { observedAt: new Date(now).toISOString(), ownership: "verified-private-binding", state: "seeding",
        daemonError: "none", trackerState: "healthy", actualSeedSeconds: 86400, seedProtection: "protected", seedCounterRegressed: false });
      repo.settings.setJsonState(row.key, value);
    }
    backfillStewardshipStatusIndex(db);
    return Response.json({ updated: histories.length });
  }
  return handler(request);
} });
console.log(`STEWARDSHIP_FIXTURE=${JSON.stringify({ url: server.url.origin })}`);
process.on("SIGTERM", () => { server.stop(true); db.close(); process.exit(0); });
