import { reconcileFixtureView, sealVideoSource, registerVideo, storeVideo, stageVideo, publishVideo, clearVideo } from "./video-state";
import { storedTvAttempt } from "./jobs";
import { forStateWrite, forTorrentRetirement } from "./inputs";
import { promises as fs } from "node:fs";
import { expect } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { openDatabase } from "../../src/db";
import { testStores } from "./stores";
import { prepareCanonicalDownload, sealCanonicalDownload } from "../../src/media/canonical-download";
import { adoptContentFile } from "../../src/media/content-store";
import { inspectMetainfo } from "../../src/media/metainfo";
import { retirementDigest } from "../../src/media/torrent-retirement-evidence";
import { privateRetirementDaemon, type RetirementDaemonSnapshot } from "../../src/media/torrent-retirement-transmission";
import { TorrentRetirement, type TorrentRetirementAdapters } from "../../src/media/torrent-retirement";
import { MINIMUM_SEED_SECONDS } from "../../src/media/torrent-stewardship-types";
import type { TorrentClient } from "../../src/media/torrent-client";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { tvRoots } from "../../src/tv/publication";
import { inspectDownloadMembers } from "../../src/media/download-members";
import { claimMaintenance, finishFixtureVideo } from "./pressure";

export async function packFixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-pack-retirement-")));
  const dbPath = path.join(root, "domain.sqlite"), db = openDatabase(dbPath);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.tv.managedRoot = root; settings.tv.plexViewPath = "/plex/tv";
  repo.settings.updateSettings(settings);
  const roots = tvRoots(root, settings.tv.plexViewPath);
  await prepareVideoStorage(forStateWrite(repo), roots.contentRoot);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "pack-retirement", username: "viewer", isAdmin: false });
  const entry = { key: "tvdb:100", tvdbId: 100, tmdbId: 200, title: "Fixture", aliases: [], year: 2020, anime: false, relations: [],
    episodes: [301, 302].map((id, index) => ({ key: `tvdb:${id}`, title: `Episode ${index + 1}`, airDate: "2020-01-01", runtimeMinutes: 42,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode: index + 1, absolute: index + 1 }] })) };
  const { targetId, requestId, episodeIds } = repo.tv.request(user.id, entry, defaultVideoQualityPolicy, entry.episodes.map(ep => ep.key));
  const identity = { id: randomUUID(), username: "fixture", password: "fixture" }, clientId = `transmission:${identity.id}`;
  const records = new Map<string, NonNullable<RetirementDaemonSnapshot["record"]>>();
  const revision = () => repo.tv.target(targetId)!.revision;
  const trackerStats = [{ id: 1, announce: "https://tracker.invalid/announce", hasAnnounced: true,
    lastAnnounceSucceeded: false, lastAnnounceTimedOut: false, lastAnnounceTime: Math.floor(Date.now() / 1000), lastAnnounceResult: "Unregistered torrent" }];
  async function version(coverage: number[][], replacement = false) {
    const name = randomUUID(), location = { rootId: "tv" as const, relativePath: name };
    const directory = path.join(root, "downloads", name);
    await fs.mkdir(directory, { recursive: true });
    const payloads = [...coverage.map((ids, index) => ({ name: `${index + 1}.mkv`, data: Buffer.from(`video ${name} ${ids}`) })),
      { name: "readme.nfo", data: Buffer.from(`sidecar ${name}`) }];
    const metainfo = bencode.encode({ info: { name, files: payloads.map(file => ({ length: file.data.length, path: [file.name] })),
      "piece length": 16384, pieces: createHash("sha1").update(Buffer.concat(payloads.map(file => file.data))).digest() } });
    const manifest = inspectMetainfo(metainfo), ref = { clientId, nativeId: manifest.infoHash }, offerKey = `offer:${name}`;
    const { acquisition } = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId, reason: replacement ? "upgrade" : "initial" }).primary!);
    const expectedRevision = revision();
    if (replacement) repo.tv.decision(acquisition.id, { seasonPromotion: { season: 1, revision: expectedRevision, fingerprint: "a".repeat(64), episodeIds } });
    const torrentId = registerVideo(repo.tv, acquisition.id, ref, location, offerKey);
    await prepareCanonicalDownload({ contentRoot: roots.contentRoot, sourceRoot: directory, metainfo, clientId, allowCreate: true });
    for (const file of payloads) await fs.writeFile(path.join(directory, name, file.name), file.data);
    const client = { id: clientId, sealDownload: async () => {}, files: async () => manifest.files.map((file, index) => ({ index, path: path.join(directory, file.path) })) } as unknown as TorrentClient;
    await sealCanonicalDownload(roots.contentRoot, directory, client, ref);
    const members = await client.files(ref);
    const identities = await inspectDownloadMembers({ managedRoot: root, sourceRoot: directory, files: members, manifest: manifest.files });
    const source = { ref, location, offerKey, title: name, provider: "fixture",
      manifest: { ...manifest, files: manifest.files.map((file,index) => ({ ...file, identity: identities[index] })) } };
    const files = await Promise.all(coverage.map(async (episodeIds, index) => ({ episodeIds, probe: {}, ...(await adoptContentFile({
      contentRoot: roots.contentRoot, sourceRoot: directory, sourcePath: members[index]!.path, fileId: randomUUID(), expectedSize: manifest.files[index]!.size,
    })) })));
    const versionId = storeVideo(repo.tv, acquisition.id, { identityVerified: true, source,
      plan: { files: coverage.map((episodeIds, fileIndex) => ({ fileIndex, episodeIds })) } }, files);
    sealVideoSource(repo.db, "tv:" + versionId, torrentId);
    // Retirement starts with a previously verified selection.
    stageVideo(repo.tv, targetId, versionId, expectedRevision);
    publishVideo(repo.tv, targetId, versionId, expectedRevision, {
      verified: coverage.flat().map(id => "tv:" + targetId + ":" + id),
    });
    clearVideo(repo.tv, targetId, versionId);
    await reconcileFixtureView(repo.tv, roots);
    finishFixtureVideo(repo, "tv", acquisition.id);
    const record = { id: torrentId + 100, hashString: ref.nativeId, downloadDir: directory, labels: ["Podible TV", "Podible Seed Only"],
      status: 6, leftUntilDone: 0, secondsSeeding: MINIMUM_SEED_SECONDS, totalSize: manifest.size, sizeWhenDone: manifest.size,
      haveValid: manifest.size, haveUnchecked: 0, error: 2, trackerStats,
      files: manifest.files.map(file => ({ name: file.path, length: file.size, bytesCompleted: file.size })),
      fileStats: manifest.files.map(() => ({ wanted: false })) };
    records.set(ref.nativeId, record);
    return { versionId, acquisitionId: acquisition.id, torrentId, ref, location, offerKey, files, record };
  }
  const old = [await version([[episodeIds[0]!]]), await version([[episodeIds[1]!]])];
  const pack = await version(episodeIds.map(id => [id]), true);
  expect(db.query("SELECT key FROM app_state WHERE key LIKE 'tv-pack-retirement:%'").all()).toEqual([]);
  const pinnedPaths = [
    ...[...old, pack].flatMap(item => item.files.map(file => path.join(roots.contentRoot, file.relativePath))),
    ...[...old, pack].flatMap(item => item.record.files.map(file => path.join(item.record.downloadDir, file.name))),
    ...(await fs.readdir(roots.viewRoot, { recursive: true })).filter(file => file.endsWith(".mkv")).map(file => path.join(roots.viewRoot, file)),
  ];
  const payloads = () => Promise.all(pinnedPaths.map(async file => ({ inode: (await fs.stat(file)).ino, bytes: await fs.readFile(file, "utf8") })));
  const pinned = await payloads();
  let plexVerified = true, plexCalls = 0, acknowledged = true, removeTakesEffect = true;
  let beforeRead: ((hash: string) => void) | undefined;
  let session = "fixture-daemon-session-at-start";
  const removes: unknown[] = [];
  const fetcher = Object.assign(async (_url: unknown, init?: RequestInit) => {
    if (db.inTransaction) throw new Error("Daemon I/O inside application transaction");
    const { method, arguments: args } = JSON.parse(String(init?.body));
    if (method === "session-get") return Response.json({ result: "success", arguments: { "session-id": session } });
    if (method === "torrent-get") {
      expect(args.ids).toHaveLength(1);
      beforeRead?.(args.ids[0]);
      const row = records.get(args.ids[0]);
      return Response.json({ result: "success", arguments: { torrents: row ? [row] : [] } });
    }
    if (method !== "torrent-remove") throw new Error(`Unexpected RPC ${method}`);
    removes.push(args);
    expect(new Headers(init?.headers).get("X-Transmission-Session-Id")).toBe(session);
    expect(args).toEqual({ ids: [args.ids[0]], "delete-local-data": false });
    const row = [...records.values()].find(row => row.id === args.ids[0]);
    expect(old.some(item => item.ref.nativeId === row?.hashString)).toBe(true);
    if (removeTakesEffect && row) records.delete(row.hashString);
    return acknowledged ? Response.json({ result: "success" }) : new Response(null, { status: 502 });
  }, { preconnect: fetch.preconnect }) as typeof fetch;
  const adapters = { daemon: privateRetirementDaemon({ readIdentity: () => identity, fetcher }), readIdentityDigest: () => retirementDigest(identity),
    packLibrary: { verify: async (_entry: unknown, files: { serverPath: string }[]) => {
      expect(db.inTransaction).toBe(false);
      expect(files).toHaveLength(2);
      expect(files.every(file => file.serverPath.startsWith("/plex/tv/") && file.serverPath.endsWith(`v${pack.versionId}.mkv`))).toBe(true);
      plexCalls++;
      return plexVerified;
    } } };
  const job = repo.jobs.schedule({ type: "torrent_stewardship_collect", maxAttempts: 1 });
  let owned: ReturnType<typeof claimMaintenance> | undefined;
  const context = (owner = repo) => (owned ??= claimMaintenance(owner, job.id))(owner);
  const locator = (index = 0) => ({ source: "screen" as const, clientId, infoHash: old[index]!.ref.nativeId,
    replacement: "tv:" + pack.versionId, operationId: randomUUID() });
  const execute = (options: TorrentRetirementAdapters = {}, input = locator()) =>
    new TorrentRetirement(forTorrentRetirement(repo), { ...adapters, ...options }).execute(context(), job, input);
  return { root, dbPath, db, repo, roots, old, pack, job, context, locator, execute, adapters, records, targetId, requestId, episodeIds, removes,
    plex: (verified: boolean) => { plexVerified = verified; }, plexCalls: () => plexCalls,
    restart: () => { session = `fixture-new-session-${randomUUID()}`; },
    loseAck: (effect: boolean) => { acknowledged = false; removeTakesEffect = effect; },
    beforeRead: (hook: (hash: string) => void) => { beforeRead = hook; },
    unchanged: async () => expect(await payloads()).toEqual(pinned),
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}
