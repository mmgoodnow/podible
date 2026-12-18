import { expect, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { z } from "zod";
import { RejectedRelease } from "@podible/engine/acquisition";
import { reviewedSelection } from "../../src/worker/video-selection";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createAdminWebRouter } from "../../src/rpc/admin-web-router";
import { openDatabase } from "../../src/db";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { convertApplication } from "../fixtures/cutover/application";
import { LostLease } from "../../src/runtime/lease";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { inspectMetainfo } from "../../src/media/metainfo";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { acquireTv, tvAcquisitionBatch, queueTvAcquisition, queueTvSeasons } from "../../src/tv/acquisition";
import { withdrawTvRequest } from "../../src/tv/service";
import { PlexTvLibrary } from "../../src/tv/plex";
import { tvRoots, tvViewEntries, type TvPublishedFile } from "../../src/tv/publication";
import type { TvServices } from "../../src/tv/runtime";
import type { TvCatalogEntry } from "../../src/tv/types";
import { TorrentNotFoundError, type DownloadLocation, type TorrentRef, type TorrentSnapshot } from "../../src/media/torrent-client";
import { tvSourceSchema } from "../../src/tv/source-reuse";
import type { WorkerContext } from "../../src/worker/context";
import { testWorker } from "../fixtures/native-worker";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { RecoveryService } from "../../src/media/recovery";
import { randomUUID } from "node:crypto";
import { crossSeedOffer } from "../../src/media/cross-seed";
import { readSelection, selectedCopies } from "../../src/media/selected-copies";
import { runCopyDispatch } from "../../src/media/reuse-dispatch";
import { copyId } from "../../src/media/reuse-command";
import { readCanonicalDownload } from "../../src/media/canonical-download";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { acquisitionLatencyPrometheus } from "../../src/media/acquisition-latency";
import { releaseOfferFromResult } from "../../src/media/offers";
import { TV_SEASON_PACK_PROMOTION_PILOT } from "../../src/tv/season-promotion-pilot";

function catalog(): TvCatalogEntry {
  return {
    key: "anidb:11826", tvdbId: 307375, tmdbId: null, title: "Anime Work Two", aliases: ["Anime Season 2"], year: 2019,
    anime: true, source: "fixture:explicit-anime-work", relations: [],
    episodes: [201, 202, 203, 204].map((id, index) => ({
      key: `tvdb:${id}`, title: `Episode ${index + 1}`, airDate: index === 3 ? "2099-01-01" : "2019-01-01", runtimeMinutes: 24,
      numbering: [
        { scheme: "anidb:episode", season: 1, episode: index + 1, absolute: index + 1, source: "anidb:11826:explicit-map" },
        { scheme: "tvdb:aired", season: 2, episode: index + 1, absolute: 13 + index, source: "tvdb:307375:aired" },
      ],
    })),
  };
}

const fixturePieceBytes = 16 * 1024;
type PackReuseSnapshot = TorrentSnapshot & { verifiedBytes: number; uncheckedBytes: number };
type PackReuseFixture = {
  checked: boolean;
  checkPhase: "pending" | "observed" | null;
  uncheckedAfterCheck: number;
  running: boolean;
  removed: boolean;
  verifiedPieces: Set<number>;
  staged: { path: string; canonical: string; dev: number; ino: number }[];
  rechecks: PackReuseSnapshot[];
  resumes: PackReuseSnapshot[];
  writes: { index: number; offset: number; bytes: number }[];
};

function packPieces(files: readonly Buffer[]) {
  const pieces: { index: number; offset: number; bytes: Buffer }[][] = [];
  let total = 0;
  for (const [index, file] of files.entries()) {
    for (let offset = 0; offset < file.length;) {
      const pieceIndex = Math.floor(total / fixturePieceBytes);
      const length = Math.min(file.length - offset, fixturePieceBytes - total % fixturePieceBytes);
      (pieces[pieceIndex] ??= []).push({ index, offset, bytes: file.subarray(offset, offset + length) });
      offset += length;
      total += length;
    }
  }
  return pieces;
}

function fixtureServices(root: string) {
  const base = createFixtureMovieServices(root);
  const coverage = new Map<string, string[]>();
  const rejected = new Set<string>();
  const selections: { ids: number[]; keys: string[]; absolute: (number | null)[] }[] = [];
  const inspections: { key: string; ids: number[] }[] = [];
  const completed = new Map<string, TorrentSnapshot>();
  const inspectedHashes: string[] = [];
  const packs = new Map<string, { offer: ReturnType<typeof base.addOffer>; metainfo: Uint8Array; bytes: Buffer[];
    keys: string[]; location?: DownloadLocation; reuse?: PackReuseFixture }>();
  const packFiles = (pack: { metainfo: Uint8Array; location: DownloadLocation }) => inspectMetainfo(pack.metainfo).files.map((file, index) => ({ index,
    path: path.join(root, "downloads", pack.location.relativePath, file.path) }));
  const reuseObservation = async (ref: TorrentRef, pack: { metainfo: Uint8Array; bytes: Buffer[];
    location: DownloadLocation; reuse: PackReuseFixture }): Promise<PackReuseSnapshot> => {
    const { reuse } = pack;
    const sizeBytes = inspectMetainfo(pack.metainfo).size;
    const verifiedBytes = packPieces(pack.bytes).reduce((sum, piece, i) => sum + (reuse.verifiedPieces.has(i)
      ? piece.reduce((bytes, part) => bytes + part.bytes.length, 0) : 0), 0);
    const uncheckedBytes = reuse.checked ? reuse.uncheckedAfterCheck : (await Promise.all(packFiles(pack).map(async file =>
      (await fs.stat(file.path)).size))).reduce((sum, size) => sum + size, 0);
    const complete = reuse.checked && !reuse.checkPhase && uncheckedBytes === 0 && verifiedBytes === sizeBytes;
    const state = reuse.checkPhase ? "checking" : reuse.running ? complete ? "seeding" : "downloading" : "inactive";
    return { ref, location: pack.location, state,
      complete, verifiedBytes, uncheckedBytes, bytesDone: verifiedBytes + uncheckedBytes, sizeBytes,
      downloadedEver: reuse.writes.reduce((total, write) => total + write.bytes, 0),
      downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
  };
  let packOffers: ReturnType<typeof base.addOffer>[] = [];
  let resumes = 0;
  let sourceAdds = 0;
  const services: TvServices = {
    search: async () => { const found = await base.services.search(fixtureMovie); return { ...found, offers: [...found.offers, ...packOffers] }; },
    client: { ...base.services.client, ensureAdded: async (input) => {
      expect(input.location.rootId).toBe("tv");
      sourceAdds++;
      const metadata = inspectMetainfo(input.metainfo), pack = packs.get(metadata.infoHash);
      if (pack) {
        if (!pack.location) {
          base.stats.snatches++; pack.location = input.location;
          if (pack.reuse) {
            expect(input.seedOnly).not.toBe(true);
            return { clientId: base.services.client.id, nativeId: metadata.infoHash };
          }
          for (const [i, file] of metadata.files.entries()) {
            const destination = path.join(root, "downloads", input.location.relativePath, file.path);
            await fs.mkdir(path.dirname(destination), { recursive: true });
            await fs.writeFile(destination, pack.bytes[i]!);
          }
        }
        return { clientId: base.services.client.id, nativeId: metadata.infoHash };
      }
      return base.services.client.ensureAdded(input);
    }, inspect: async (ref) => {
      inspectedHashes.push(ref.nativeId);
      const pack = packs.get(ref.nativeId);
      if (pack?.location) {
        if (pack.reuse?.removed) throw new TorrentNotFoundError();
        if (pack.reuse) {
          const { reuse } = pack;
          if (reuse.checkPhase === "observed") reuse.checkPhase = null;
          const observation = await reuseObservation(ref, { ...pack, location: pack.location, reuse });
          if (reuse.checkPhase === "pending") reuse.checkPhase = "observed";
          return observation;
        }
        const size = inspectMetainfo(pack.metainfo).size;
        return { ref, location: pack.location, state: "seeding", complete: true, bytesDone: size, sizeBytes: size,
          downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
      }
      const prior = completed.get(ref.nativeId);
      if (prior) return { ...prior, observedAt: new Date(Date.parse(prior.observedAt) + 1000).toISOString() };
      const observation = await base.services.client.inspect(ref);
      if (observation.complete) completed.set(ref.nativeId, observation);
      return observation;
    }, files: async (ref) => {
      const pack = packs.get(ref.nativeId);
      return pack?.location ? packFiles({ ...pack, location: pack.location }) : base.services.client.files(ref);
    }, recheck: async (ref) => {
      const pack = packs.get(ref.nativeId);
      if (!pack?.location || !pack.reuse) return base.services.client.recheck(ref);
      const { reuse } = pack;
      expect(reuse.running).toBe(false);
      reuse.staged = await Promise.all(packFiles({ ...pack, location: pack.location }).map(async file => {
        expect((await fs.lstat(file.path)).isSymbolicLink()).toBe(true);
        const canonical = await fs.realpath(file.path), stat = await fs.lstat(canonical);
        expect(canonical.startsWith(path.join(root, "objects", "files") + path.sep)).toBe(true);
        expect(stat.isFile()).toBe(true);
        expect(stat.nlink).toBe(1);
        return { ...file, canonical, dev: stat.dev, ino: stat.ino };
      }));
      const staged = await Promise.all(reuse.staged.map(file => fs.readFile(file.canonical)));
      reuse.verifiedPieces.clear();
      const pieces = packPieces(pack.bytes);
      const decoded = bencode.decode(Buffer.from(pack.metainfo)) as { info: { pieces: Uint8Array } };
      const hashes = Buffer.from(decoded.info.pieces);
      for (const [index, piece] of pieces.entries()) {
        const actual = piece.map(part => staged[part.index]!.subarray(part.offset, part.offset + part.bytes.length));
        if (actual.every((bytes, i) => bytes.length === piece[i]!.bytes.length) &&
            createHash("sha1").update(Buffer.concat(actual)).digest().equals(hashes.subarray(index * 20, (index + 1) * 20)))
          reuse.verifiedPieces.add(index);
      }
      reuse.checked = true;
      reuse.rechecks.push(await reuseObservation(ref, { ...pack, location: pack.location, reuse }));
      reuse.checkPhase = "pending";
    }, resume: async (ref) => {
      resumes++;
      const pack = packs.get(ref.nativeId);
      if (!pack?.location || !pack.reuse) return base.services.client.resume(ref);
      const { reuse } = pack;
      reuse.resumes.push(await reuseObservation(ref, { ...pack, location: pack.location, reuse }));
      reuse.checkPhase = null;
      reuse.uncheckedAfterCheck = 0;
      reuse.running = true;
      const files = packFiles({ ...pack, location: pack.location });
      for (const [index, piece] of packPieces(pack.bytes).entries()) {
        if (reuse.verifiedPieces.has(index)) continue;
        for (const part of piece) {
          const file = await fs.open(files[part.index]!.path, "r+");
          try {
            const { bytesWritten } = await file.write(part.bytes, 0, part.bytes.length, part.offset);
            expect(bytesWritten).toBe(part.bytes.length);
          } finally { await file.close(); }
          reuse.writes.push({ index: part.index, offset: part.offset, bytes: part.bytes.length });
        }
        reuse.verifiedPieces.add(index);
      }
      reuse.checked = true;
    }, quiesce: async (ref) => {
      const reuse = packs.get(ref.nativeId)?.reuse;
      if (!reuse) return base.services.client.quiesce(ref);
      reuse.running = false;
    }, removeRecord: async (ref) => {
      const reuse = packs.get(ref.nativeId)?.reuse;
      if (!reuse) return base.services.client.removeRecord(ref);
      reuse.running = false;
      reuse.removed = true;
    }, sealDownload: async (ref) => {
      const pack = packs.get(ref.nativeId);
      if (!pack?.location || !pack.reuse) throw new Error("Unexpected fixture download seal");
      const observation = await reuseObservation(ref, { ...pack, location: pack.location, reuse: pack.reuse });
      expect(observation.complete).toBe(true);
      pack.reuse.running = false;
    } },
    library: { scan: () => base.services.library.scan(),
      verify: (_entry, files) => base.services.library.verify(fixtureMovie, files.map((file) => file.serverPath)) },
    fetchMetainfo: (offer) => packs.has(offer.infoHash!) ? Promise.resolve(packs.get(offer.infoHash!)!.metainfo) : base.services.fetchMetainfo(offer),
    probe: async (file) => {
      if ([...packs.values()].some((pack) => file.includes(path.sep + inspectMetainfo(pack.metainfo).name + path.sep))) {
        base.stats.probes++;
        return { format: { duration: "1440" }, streams: [{ codec_type: "video", codec_name: "h264", width: 1280, height: 720, color_transfer: "bt709" },
          { codec_type: "audio", codec_name: "aac", tags: { language: "eng" } }] };
      }
      return base.services.probe(file);
    },
    timing: { pollMs: 1, stallMs: 1500, plexAttempts: 2, plexRetryMs: 1 },
    decider: () => ({
      matchPack: async ({ title, episodes }) => {
        const pack = [...packs.values()].find(pack => pack.offer.title === title);
        return episodes.filter(episode => pack?.keys.includes(episode.key)).map(episode => episode.id);
      },
      select: async ({ episodes, offers, excludedOfferKeys = [], maximumReleaseBytes = Infinity }) => {
        selections.push({ ids: episodes.map((ep) => ep.id), keys: episodes.map((ep) => ep.key),
          absolute: episodes.map((ep) => ep.numbering.find((n) => n.scheme === "tvdb:aired")!.absolute) });
        return { offer: offers.find((offer) => !excludedOfferKeys.includes(offer.key) && (offer.sizeBytes === null || offer.sizeBytes <= maximumReleaseBytes) && coverage.get(offer.key)?.some((key) => episodes.some((ep) => ep.key === key))) ?? null,
          reason: "Fixture selection by explicit stable episode-key membership" };
      },
      inspect: async ({ offer, episodes, files }) => {
        inspections.push({ key: offer.key, ids: episodes.map((episode) => episode.id) });
        const pack = [...packs.values()].find((pack) => pack.offer.key === offer.key);
        if (pack) return { files: files.flatMap((file) => {
          const episode = episodes.find((episode) => episode.key === pack.keys[file.index]);
          return episode ? [{ fileIndex: file.index, episodeIds: [episode.id], facts: { identityVerified: true, cut: null, source: "web", proper: false }, reason: "Exact fixture pack file membership" }] : [];
        }), reason: "Independently mapped only requested whole episodes" };
        const episodeIds = episodes.filter((ep) => coverage.get(offer.key)?.includes(ep.key)).map((ep) => ep.id);
        return { files: !files.length || rejected.has(offer.key) || !episodeIds.length ? [] : [{
          fileIndex: files[0]!.index, episodeIds,
          facts: { identityVerified: true, cut: "theatrical", source: "web", proper: false },
          reason: "Explicit synthetic complete-episode coverage",
        }], reason: rejected.has(offer.key) ? "Downloaded content is not the requested episodes" : "Fixture episode identity reviewed" };
      },
    }),
  };
  return {
    ...base, services, selections, inspections, inspectedHashes, packs, get sourceAdds() { return sourceAdds; }, get resumes() { return resumes; },
    clearOffers: () => { base.clearOffers(); packOffers = []; },
    addPack: (key: string, episodeKeys: string[], options?: { bytes: Buffer[]; reuse?: boolean }) => {
      const bytes = options?.bytes ?? episodeKeys.map((episode) => Buffer.from(`synthetic whole episode ${episode}`));
      expect(bytes).toHaveLength(episodeKeys.length);
      const combined = Buffer.concat(bytes), pieceLength = fixturePieceBytes;
      const pieces = Buffer.concat(Array.from({ length: Math.ceil(combined.length / pieceLength) }, (_, index) =>
        createHash("sha1").update(combined.subarray(index * pieceLength, (index + 1) * pieceLength)).digest()));
      const metainfo = new Uint8Array(bencode.encode({ announce: "https://tracker.invalid/private-passkey",
        info: { name: key, files: bytes.map((value, index) => ({ length: value.length, path: [`episode-${index + 1}.mkv`] })), "piece length": pieceLength, pieces } }));
      const hash = inspectMetainfo(metainfo).infoHash;
      const offer = { key, title: `Fixture season ${key}`, provider: "Fixture", sizeBytes: combined.length, seeders: 1,
        url: `https://fixture.invalid/${key}`, infoHash: hash, attributes: {} };
      const reuse: PackReuseFixture | undefined = options?.reuse ? { checked: false, checkPhase: null, uncheckedAfterCheck: 0, running: false, removed: false,
        verifiedPieces: new Set(), staged: [], rechecks: [], resumes: [], writes: [] } : undefined;
      packs.set(hash, { offer, metainfo, bytes, keys: episodeKeys, reuse }); packOffers.push(offer); coverage.set(key, episodeKeys);
      return offer;
    },
    addRelease: (key: string, episodeKeys: string[], options: { stalled?: boolean; invalid?: boolean } = {}) => {
      coverage.set(key, episodeKeys);
      if (options.invalid) rejected.add(key);
      return base.addOffer(key, 1280, options.stalled);
    },
  };
}

// Request-local jobs could reserve the same episode before shared allocation.
function overlappingJobs(file: string) {
  using db = new Database(file);
  db.exec("PRAGMA foreign_keys=ON");
  installPreCutoverSchema(db);
  const now = new Date().toISOString(), entry = catalog();
  const policy = JSON.stringify(defaultVideoQualityPolicy, (_, value) =>
    value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]])) : value);
  db.run("INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,?,?,?)", [entry.key, JSON.stringify(entry), now]);
  db.run("INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(1,1,?,?,?)",
    [createHash("sha256").update(policy).digest("hex"), policy, now]);
  for (const [id, viewer, batch] of [[1, "tv-acquisition", [1, 2]], [2, "first", [1]]] as const) {
    const episode = entry.episodes[id - 1]!;
    db.run("INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(?,?,?,?)",
      [id, episode.key, JSON.stringify(episode), now]);
    db.run("INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,?)", [id]);
    db.run("INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at) VALUES(?,'local',?,?,?,?)",
      [id, viewer, viewer, now, now]);
    db.run("INSERT INTO tv_requests(id,user_id,target_id,request_key,created_at) VALUES(?,?,1,'direct',?)", [id, id, now]);
    db.run("INSERT INTO jobs(id,type,payload_json,created_at) VALUES(?,'tv_acquire',?,?)", [id, JSON.stringify({ acquisitionId: id }), now]);
    const run = `job:tv_acquire:${id}:0`;
    db.run("INSERT INTO job_executions(job_id,run_id) VALUES(?,?)", [id, run]);
    db.run(`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms)
      VALUES(?,'tv_acquire','acquire',?,'ready',0,?)`, [run, JSON.stringify({ v: 1, jobId: id, generation: 0 }), Date.parse(now)]);
    db.run(`INSERT INTO tv_acquisitions(id,target_id,request_id,reason,job_id,decision_json,created_at)
      VALUES(?,1,?,'initial',?,?,?)`, [id, id, id, JSON.stringify({ batchEpisodeIds: batch }), now]);
  }
  db.exec("INSERT INTO tv_request_episodes(request_id,entry_id,episode_id) VALUES(1,1,1),(1,1,2),(2,1,1)");
  convertApplication(db);
}

async function setup(keys = ["tvdb:201", "tvdb:202", "tvdb:203", "tvdb:204"], input = catalog(), nativeSeason?: number,
  stage?: (file: string) => void) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-acquire-")));
  const appPath = path.join(root, "app.sqlite");
  stage?.(appPath);
  let db = openDatabase(appPath);
  let repo = new BooksRepo(db);
  const settings = defaultSettings();
  settings.agents.apiKey = "";
  settings.tv = { ...settings.tv, managedRoot: root, plexViewPath: "/data/views/plex/tv" };
  repo.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "tv-acquisition", username: "viewer", isAdmin: false });
  const request = nativeSeason === undefined ? repo.tv.request(user.id, input, defaultVideoQualityPolicy, keys) :
    repo.tv.requestSeasons(user.id, input, defaultVideoQualityPolicy, [nativeSeason]);
  const fixture = fixtureServices(root);
  const context: WorkerContext = { get repo() { return repo; }, getSettings: () => repo.getSettings(), onLog() {}, tvServices: fixture.services };
  const enqueue = (reason: "initial" | "recovery" = "initial") => repo.tv.startAcquisition(request.targetId, reason, (id) =>
    repo.createJob({ type: "tv_acquire", payload: { acquisitionId: id }, maxAttempts: 1 }).id, request.requestId).acquisition;
  return {
    root, request, fixture, context, enqueue, roots: tvRoots(root, settings.tv.plexViewPath),
    get repo() { return repo; }, get db() { return db; },
    reopen: () => { db.close(); db = openDatabase(appPath); repo = new BooksRepo(db); },
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); },
  };
}

type Runtime = Awaited<ReturnType<typeof testWorker>>;

// Real filesystem publication and SQLite polling can slow down on shared runners.
const publicationWaitMs = 25_000;
const publicationTestTimeoutMs = 40_000;

for (const scenario of ["withdrawn", "shared", "renewed", "unrelated", "unknown", "seed", "lost-member", "lost-viewer"] as const) {
  test("TV transfer withdrawal after restart: " + scenario, async () => {
    const s = await setup(["tvdb:201","tvdb:202"]);
    try {
      const [batch] = queueTvSeasons(s.repo,s.request.requestId);
      const {client} = s.fixture.services;
      const offer = s.fixture.addRelease("attached", ["tvdb:201","tvdb:202"], { stalled:true });
      const location = { rootId:"tv", relativePath:"existing" };
      const ref = await client.ensureAdded({metainfo:await s.fixture.services.fetchMetainfo(offer),location});
      s.repo.tv.bindDownload(batch!.acquisition.id,ref,location,offer.key);
      await client.resume(ref);
      const other = s.repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
      const join = () => s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,["tvdb:202"]);
      if (scenario === "shared") join();
      if (scenario === "unrelated") s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,["tvdb:203"]);
      withdrawTvRequest(s.repo,s.request.requestId);
      if (scenario === "unknown") s.db.run("UPDATE lifecycle_acquisition_items SET reserved=0");
      if (scenario === "lost-member" || scenario === "lost-viewer") {
        const viewer = s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,["tvdb:202","tvdb:203"]);
        const member = "tv:"+viewer.targetId+":"+s.request.episodeIds[1];
        const damage = scenario === "lost-member"
          ? s.db.run("UPDATE lifecycle_acquisition_items SET reserved=0 WHERE item_id=? AND acquisition_id=?",
            [member,"tv:"+batch!.acquisition.id])
          : s.db.run("DELETE FROM lifecycle_request_items WHERE id=? AND item_id=?",["tv:"+viewer.requestId,member]);
        expect(damage.changes).toBe(1);
        if (scenario === "lost-member")
          expect(() => s.repo.tv.decision(batch!.acquisition.id,{batchEpisodeIds:[s.request.episodeIds[0]]}))
            .toThrow("Incomplete acquisition authorization");
        expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
      }
      s.reopen();
      const inspect = client.inspect.bind(client);
      let renewed = false;
      client.inspect = async ref => {
        const seen = await inspect(ref);
        if (scenario === "renewed" && !renewed) { join(); renewed = true; }
        return scenario === "seed" ? {...seen,seedOnly:true} : seen;
      };
      if (scenario === "shared") {
        expect(s.repo.getJobStatus(batch!.acquisition.job_id!)).toBe("queued");
        expect(s.repo.tv.canPauseWithdrawnDownload(s.repo.tv.torrent(client.id,ref.nativeId)!.id)).toBe(false);
      } else {
        const jobs = s.repo.listJobsByType("tv_reconcile");
        expect(jobs).toHaveLength(1);
        const tick = operationDispatcher(s.context);
        expect(await tick()).toBe(true);
        expect(s.repo.getJobStatus(jobs[0]!.id)).toBe("succeeded");
        expect(renewed).toBe(scenario === "renewed");
      }
      expect(s.fixture.stats.quiesces).toBe(scenario === "withdrawn" || scenario === "unrelated" ? 1 : 0);
      expect(s.fixture.stats.removals).toBe(0);
    } finally { await s.close(); }
  });
}

test("overlapping TV requests share only covered items; the last interested viewer cancels each batch", async () => {
  const s = await setup(["tvdb:201", "tvdb:202"]);
  try {
    const other = s.repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other",isAdmin:false });
    const [pack] = queueTvSeasons(s.repo,s.request.requestId);
    const second = s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,["tvdb:202","tvdb:203"]);
    const joined = queueTvSeasons(s.repo,second.requestId);
    expect(joined.map(q => q.shared)).toEqual([true,false]);
    expect(joined[0]!.acquisition.id).toBe(pack!.acquisition.id);
    expect(JSON.parse(joined[1]!.acquisition.decision_json!).batchEpisodeIds).toEqual([second.episodeIds[1]!]);
    expect(queueTvSeasons(s.repo,second.requestId).every(q => q.shared)).toBe(true);
    s.reopen();
    withdrawTvRequest(s.repo,s.request.requestId);
    for (const { acquisition } of joined) expect(s.repo.getJobStatus(acquisition.job_id!)).toBe("queued");
    expect(s.repo.tv.reservations(pack!.acquisition.target_id,second.requestId)
      .find(row => row.job.id === pack!.acquisition.id)?.items).toEqual([second.episodeIds[0]!]);
    withdrawTvRequest(s.repo,second.requestId);
    for (const { acquisition } of joined) expect(s.repo.getJobStatus(acquisition.job_id!)).toBe("cancelled");
    expect(s.db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["cancelled"],["cancelled"]]);
  } finally { await s.close(); }
});

test("a request for one episode cannot restart a failed pack overlapping another viewer's live episode", async () => {
  const keys = ["tvdb:201", "tvdb:202"];
  const s = await setup(keys, catalog(), undefined, overlappingJobs);
  try {
    const request = (id: string, key: string) => {
      const user = s.repo.identity.upsertUser({ provider: "local", providerUserId: id, username: id });
      return s.repo.tv.request(user.id, catalog(), defaultVideoQualityPolicy, [key]);
    };
    const pack = s.repo.tv.acquisition(1)!;
    const first = request("first", keys[0]!);
    const live = s.repo.tv.acquisition(2)!;
    expect(pack.request_id).toBe(s.request.requestId);
    expect(live.request_id).toBe(first.requestId);
    s.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [pack.job_id!]);
    s.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now() + 60_000, s.repo.getJobExecution(live.job_id!)!.run_id]);
    s.fixture.addPack("overlap", keys);
    const { client } = s.fixture.services;
    const add = client.ensureAdded.bind(client);
    client.ensureAdded = async input => {
      await add(input);
      throw new Error("Lost TV registration reply");
    };
    await expect(finishTvJob(s, pack.job_id!)).rejects.toThrow("Lost TV registration reply");
    expect(s.repo.getJobStatus(pack.job_id!)).toBe("failed");
    const second = request("second", keys[1]!);
    expect(s.repo.tv.allocate(first.targetId, first.requestId, first.episodeIds)).toMatchObject({ joined: [{ id: live.id }], needed: [] });
    expect(s.repo.tv.allocate(second.targetId, second.requestId, first.episodeIds)).toEqual({ joined: [], needed: first.episodeIds });
    expect(() => queueTvSeasons(s.repo, second.requestId)).toThrow("Overlapping acquisition reservations");
    expect(() => queueTvAcquisition(s.repo, second.requestId)).toThrow("Overlapping acquisition reservations");
    expect(s.repo.getJobStatus(pack.job_id!)).toBe("failed");
    expect(s.repo.getJobStatus(live.job_id!)).toBe("queued");
    expect(s.repo.listJobsByType("tv_acquire")).toHaveLength(2);
  } finally { await s.close(); }
});

test.each(["verify-publication", "adding"])("a new TV season request retries the open writer terminally failed at %s", async stage => {
  const entry = { ...seasonCatalog(2), key: "tvdb:307375", tmdbId: 4294 };
  const keys = entry.episodes.map(ep => ep.key);
  const s = await setup(keys, entry, 2);
  try {
    const { acquisition } = queueTvSeasons(s.repo, s.request.requestId)[0]!;
    const job = acquisition.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    s.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [job]);
    s.fixture.addPack("rejoin", keys);
    const { client, library } = s.fixture.services;
    const add = client.ensureAdded.bind(client);
    const verify = library.verify;
    if (stage === "adding") {
      client.ensureAdded = async input => {
        await add(input);
        throw new Error("Lost TV registration reply");
      };
    } else {
      library.verify = async () => { throw new Error("Interrupted TV verification"); };
    }
    await expect(finishTvJob(s, job)).rejects.toThrow(stage === "adding" ? "Lost TV registration reply" : "Interrupted TV verification");
    expect(s.repo.getJobStatus(job)).toBe("failed");
    expect(s.repo.operations.get(run)).toMatchObject({ stage, status: "failed" });
    expect(s.repo.itemJobs.store.status("tv:" + acquisition.id)).toBe("open");
    expect(s.repo.tv.publications()).toHaveLength(stage === "adding" ? 0 : 1);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
    expect(s.fixture.sourceAdds).toBe(1);
    client.ensureAdded = add;
    library.verify = verify;
    s.reopen();

    const viewer = s.repo.identity.upsertUser({ provider: "local", providerUserId: "other", username: "other" });
    const joined = s.repo.tv.requestSeasons(viewer.id, entry, defaultVideoQualityPolicy, [2]);
    expect(s.repo.tv.allocate(joined.targetId, joined.requestId, joined.episodeIds).joined).toMatchObject([{ id: acquisition.id }]);
    expect(s.repo.getJobStatus(job)).toBe("failed");
    expect(s.repo.tv.reservations(joined.targetId, joined.requestId)).toEqual([]);
    expect(queueTvSeasons(s.repo, joined.requestId)).toMatchObject([
      { shared: true, acquisition: { id: acquisition.id, job_id: job } },
    ]);
    expect(s.repo.getJobStatus(job)).toBe("queued");
    expect(s.repo.getJobExecution(job)!.run_id).toBe(run);
    expect(s.repo.tv.reservations(joined.targetId, joined.requestId)).toMatchObject([
      { job: { id: acquisition.id }, items: joined.episodeIds },
    ]);
    await finishTvJob(s, job);
    expect(s.repo.tv.publications()).toEqual([]);
    expect(s.repo.tv.activeEpisodes(joined.targetId).map(row => row.episode_id).sort()).toEqual([...joined.episodeIds].sort());
    expect(s.repo.tv.acquisitions(joined.targetId)).toHaveLength(1);
    expect(s.repo.listJobsByType("tv_acquire")).toHaveLength(1);
    expect(s.fixture.stats.searches).toBe(1);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.fixture.sourceAdds).toBe(1);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test.each(["queued","verifying"])("shared TV batch publishes only wanted episodes after restart and withdrawal while %s", async phase => {
  const s = await setup(["tvdb:201","tvdb:202"]);
  try {
    const [pack] = queueTvSeasons(s.repo,s.request.requestId);
    const other = s.repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other",isAdmin:false });
    const second = s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,["tvdb:202"]);
    expect(queueTvSeasons(s.repo,second.requestId)).toMatchObject([{ shared:true,acquisition:{id:pack!.acquisition.id} }]);
    if (phase === "queued") withdrawTvRequest(s.repo,s.request.requestId);
    s.reopen();
    s.fixture.addPack("shared",["tvdb:201","tvdb:202"]);
    const checked: number[][] = [];
    const verify = s.fixture.services.library.verify;
    s.fixture.services.library.verify = async (entry, files) => {
      checked.push(files.flatMap(file => file.episodes.map(ep => ep.id)).sort());
      if (phase === "verifying" && checked.length === 1) withdrawTvRequest(s.repo,s.request.requestId);
      return verify(entry,files);
    };
    const tick = operationDispatcher({ repo:s.repo,getSettings:s.context.getSettings,tvServices:s.fixture.services });
    const job = pack!.acquisition.job_id!;
    const deadline = Date.now()+10000;
    while (Date.now()<deadline && s.repo.getJobStatus(job)==="queued") {
      s.repo.operations.signalTransfers();
      if (!await tick()) await Bun.sleep(5);
    }
    expect(s.repo.getJob(job)).toMatchObject({ status:"succeeded" });
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.repo.tv.activeEpisodes(second.targetId).map(row => row.episode_id)).toEqual(second.episodeIds);
    expect(checked).toEqual(phase === "queued" ? [second.episodeIds] : [s.request.episodeIds,second.episodeIds]);
    expect(tvViewEntries(s.repo.tv,s.roots)).toHaveLength(1);
    if (phase === "verifying") {
      const selected = s.repo.tv.activeEpisodes(second.targetId)[0]!;
      expect(s.repo.tv.version(selected.version_id)?.files).toHaveLength(2);
    }
    expect(s.repo.tv.acquisitions(second.targetId)).toHaveLength(1);
  } finally { await s.close(); }
},publicationTestTimeoutMs);

test("a parked TV publication rechecks only wanted episodes after a stale wake and restart", async () => {
  const s = await setup(["tvdb:201", "tvdb:202"]);
  try {
    const settings = s.repo.getSettings();
    settings.tv.plexSectionId = "16";
    s.repo.updateSettings(settings);
    const [pack] = queueTvSeasons(s.repo, s.request.requestId);
    const other = s.repo.identity.upsertUser({provider:"local", providerUserId:"other", username:"other", isAdmin:false});
    const second = s.repo.tv.request(other.id, catalog(), defaultVideoQualityPolicy, ["tvdb:202"]);
    expect(queueTvSeasons(s.repo, second.requestId)).toMatchObject([{shared:true, acquisition:{id:pack!.acquisition.id}}]);
    const job = pack!.acquisition.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    s.fixture.addPack("shared", ["tvdb:201", "tvdb:202"]);
    Object.assign(s.fixture.services.timing!, {plexAttempts: 4, plexRetryMs: 5000});
    const checked: number[][] = [];
    let subscribed = 0, ready = false;
    s.context.onPlexChange = section => {
      expect(section).toBe(settings.tv.plexSectionId);
      subscribed++;
      return () => { subscribed--; };
    };
    s.fixture.services.library.verify = async (_entry, files) => {
      expect(subscribed).toBe(1);
      checked.push(files.flatMap(file => file.episodes.map(ep => ep.id)).sort());
      return ready;
    };
    const parked = () => {
      const operation = s.repo.operations.get(run)!;
      expect(operation.stage).toBe("verify-publication");
      expect(operation.status).toBe("waiting");
      expect(operation.lease).toBeNull();
      expect(subscribed).toBe(0);
      expect(s.repo.tv.activeEpisodes(second.targetId)).toEqual([]);
      expect(s.repo.tv.acquisition(pack!.acquisition.id)!.finished_at).toBeNull();
    };
    const tick = operationDispatcher(s.context);
    for (let i = 0; i < 10 && !checked.length; i++) {
      s.repo.operations.signalTransfers();
      expect(await tick()).toBe(true);
    }
    parked();
    expect(checked).toEqual([s.request.episodeIds]);
    const staged = s.repo.tv.publications()[0]!;
    const work = () => ({searches:s.fixture.stats.searches, selections:s.fixture.selections.length,
      adds:s.fixture.sourceAdds, downloads:s.fixture.stats.snatches, inspections:s.fixture.inspections.length});
    const before = work();
    expect(before).toEqual({searches:1, selections:1, adds:1, downloads:1, inspections:1});
    expect(s.fixture.stats.scans).toBe(1);

    // An early notification is not proof that the catalog has caught up.
    expect(s.repo.operations.wake(run)).toBe(true);
    expect(await tick()).toBe(true);
    parked();
    expect(checked).toEqual([s.request.episodeIds, s.request.episodeIds]);
    expect(s.fixture.stats.scans).toBe(1);
    expect(work()).toEqual(before);
    expect(s.repo.tv.publications()).toEqual([staged]);

    withdrawTvRequest(s.repo, s.request.requestId);
    s.reopen();
    ready = true;
    expect(s.repo.operations.signalPublications("plex:" + settings.tv.plexSectionId)).toBe(1);
    expect(await operationDispatcher(s.context)()).toBe(true);
    expect(s.repo.getJobStatus(job)).toBe("succeeded");
    expect(subscribed).toBe(0);
    expect(checked).toEqual([s.request.episodeIds, s.request.episodeIds, second.episodeIds]);
    expect(work()).toEqual(before);
    expect(s.repo.tv.activeEpisodes(second.targetId)).toEqual([
      {episode_id:second.episodeIds[0]!, version_id:staged.version_id},
    ]);
    expect(s.repo.tv.publications()).toEqual([]);
    expect(s.repo.tv.acquisitions(second.targetId)).toHaveLength(1);
    expect(await assertOwnedViews(s)).toHaveLength(1);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test("a shared TV search retries after cooldown without reviewing or replaying an empty partial response", async () => {
  const s = await setup(["tvdb:201","tvdb:202"]);
  try {
    const [pack] = queueTvSeasons(s.repo,s.request.requestId);
    const run = s.repo.getJobExecution(pack!.acquisition.job_id!)!.run_id;
    s.fixture.addPack("recovered", ["tvdb:201","tvdb:202"]);
    const search = s.fixture.services.search;
    let searches = 0;
    s.fixture.services.search = async (...args) => ++searches === 1 ? {
      offers:[], warnings:["Unavailable"],
      deferred:[{provider:"fixture", retryAt:new Date(Date.now() + 1000).toISOString()}],
    } : search(...args);
    await operationDispatcher(s.context)();
    expect(s.repo.operations.get(run)).toMatchObject({stage:"wait-provider", failures:0});
    const reviewsBeforeRecovery = s.fixture.selections.length;
    s.reopen();
    s.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
    await operationDispatcher(s.context)();
    expect(searches).toBe(2);
    expect(reviewsBeforeRecovery).toBe(0);
    expect(s.fixture.selections).toHaveLength(1);
    expect(s.fixture.sourceAdds).toBe(1);
  } finally { await s.close(); }
});

test("a late viewer does not join a narrowed search for other episodes", async () => {
  const s = await setup(["tvdb:201","tvdb:202","tvdb:203"]);
  try {
    const [pack] = queueTvSeasons(s.repo,s.request.requestId);
    const other = s.repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other",isAdmin:false });
    s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,["tvdb:202","tvdb:203"]);
    withdrawTvRequest(s.repo,s.request.requestId);
    const search = s.fixture.services.search;
    let joined: ReturnType<typeof queueTvSeasons> | undefined;
    s.fixture.services.search = async (...args) => {
      if (!joined) {
        const third = s.repo.identity.upsertUser({ provider:"local",providerUserId:"third",username:"third",isAdmin:false });
        const late = s.repo.tv.request(third.id,catalog(),defaultVideoQualityPolicy,["tvdb:201"]);
        joined = queueTvSeasons(s.repo,late.requestId);
      }
      return search(...args);
    };
    await acquireTv(s.context,s.repo.getJob(pack!.acquisition.job_id!)!,s.fixture.services);
    expect(joined).toMatchObject([{shared:false}]);
    expect(s.repo.tv.acquisitions(s.request.targetId).filter(a => !a.finished_at)).toHaveLength(1);
  } finally { await s.close(); }
});

test("legacy unbatched TV publication preserves a job for an episode added during verification", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const { requestId, targetId, episodeIds } = s.request;
    const viewer = s.repo.tv.requestById(requestId)!.user_id;
    const initial = s.enqueue();
    s.fixture.addRelease("first", ["tvdb:201"]);
    s.fixture.services.library.verify = async () => {
      const extended = s.repo.tv.request(viewer, catalog(), defaultVideoQualityPolicy, ["tvdb:201", "tvdb:202"]);
      expect(extended.requestId).toBe(requestId);
      queueTvSeasons(s.repo, requestId);
      return true;
    };
    await acquireTv(s.context, s.repo.getJob(initial.job_id!)!, s.fixture.services);
    s.reopen();
    expect(s.repo.tv.acquisition(initial.id)!.finished_at).toBeTruthy();
    expect(s.repo.tv.activeEpisodes(targetId).map(row => row.episode_id)).toEqual(episodeIds);
    const missing = s.repo.tv.missingEpisodes(requestId);
    expect(missing.map(ep => ep.key)).toEqual(["tvdb:202"]);
    const remaining = s.repo.tv.openJobs(targetId);
    expect(remaining).toHaveLength(1);
    const { attempt } = remaining[0]!;
    expect(s.repo.getJobStatus(attempt.job_id!)).toBe("queued");
    expect(JSON.parse(attempt.decision_json!).batchEpisodeIds).toEqual([missing[0]!.id]);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test.each(["interrupted","combined"])("partial TV publication hands off uncovered episodes (%s)", async scenario => {
  const keys = ["tvdb:201","tvdb:202","tvdb:203"];
  const s = await setup(keys);
  try {
    const [pack] = queueTvSeasons(s.repo,s.request.requestId);
    const other = s.repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other",isAdmin:false });
    const second = s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,keys.slice(1));
    const combined = scenario === "combined";
    s.fixture.addPack("partial",combined ? [keys[0]!,keys[2]!] : keys.slice(0,2));
    if (combined) {
      const decider = s.fixture.services.decider;
      s.fixture.services.decider = entry => {
        const original = decider(entry);
        return { ...original, async inspect(input) {
          const plan = await original.inspect(input);
          plan.files[0]!.episodeIds.push(second.episodeIds[0]!);
          return plan;
        } };
      };
    } else {
      s.db.exec(`CREATE TRIGGER interrupt_finish BEFORE UPDATE OF status ON lifecycle_acquisitions
        WHEN NEW.status='finished' BEGIN SELECT RAISE(ABORT,'interrupt finish'); END`);
    }
    const verified: number[][] = [];
    s.fixture.services.library.verify = async (_entry, files) => {
      verified.push(files.flatMap(file => file.episodes.map(ep => ep.id)));
      if (verified.length === 1) withdrawTvRequest(s.repo,s.request.requestId);
      return true;
    };
    const job = pack!.acquisition.job_id!;
    const drive = async () => {
      const tick = operationDispatcher({repo:s.repo,getSettings:s.context.getSettings,tvServices:s.fixture.services});
      const deadline = Date.now()+10000;
      while (Date.now()<deadline && s.repo.getJobStatus(job)==="queued") {
        s.repo.operations.signalTransfers();
        if (!await tick()) await Bun.sleep(5);
      }
    };
    let recorded: number | undefined;
    if (!combined) {
      await expect(drive()).rejects.toThrow("interrupt finish");
      expect(s.repo.tv.activeEpisodes(second.targetId)).toEqual([]);
      expect(s.repo.tv.target(second.targetId)?.revision).toBe(0);
      expect(s.repo.tv.acquisition(pack!.acquisition.id)!.finished_at).toBeNull();
      expect(s.repo.tv.acquisitions(second.targetId)).toHaveLength(1);
      recorded = s.repo.tv.attemptVersionId(pack!.acquisition.id);
      expect(s.repo.tv.version(recorded!)?.episodeIds).toEqual(s.request.episodeIds.slice(0, 2));
      expect(verified).toEqual([s.request.episodeIds.slice(0, 2), [second.episodeIds[0]!]]);
      expect(s.fixture.stats.searches).toBe(1);
      s.reopen();
      s.db.exec("DROP TRIGGER interrupt_finish; UPDATE operations SET due_ms=0 WHERE kind='tv_acquire'");
    }
    await drive();
    expect(s.repo.getJobStatus(job)).toBe("succeeded");
    expect(s.repo.tv.acquisition(pack!.acquisition.id)!.finished_at).not.toBeNull();
    expect(verified).toHaveLength(combined ? 2 : 3);
    if (!combined) {
      expect(verified[2]).toEqual([second.episodeIds[0]!]);
      expect(s.repo.tv.activeEpisodes(second.targetId)[0]!.version_id).toBe(recorded!);
      expect(s.fixture.stats.searches).toBe(1);
      expect(s.fixture.selections).toHaveLength(1);
    }
    expect(s.repo.tv.target(second.targetId)?.revision).toBe(1);
    expect(s.repo.tv.activeEpisodes(second.targetId).map(row => row.episode_id)).toEqual([second.episodeIds[combined ? 1 : 0]!]);
    const remaining = s.repo.tv.acquisitions(second.targetId).filter(a => !a.finished_at);
    expect(remaining).toHaveLength(1);
    expect(JSON.parse(remaining[0]!.decision_json!).batchEpisodeIds).toEqual([second.episodeIds[combined ? 0 : 1]!]);
    if (combined) {
      const job = s.repo.getJob(remaining[0]!.job_id!)!;
      await acquireTv(s.context,job,s.fixture.services);
      expect(s.repo.tv.acquisition(remaining[0]!.id)?.finished_at).toBeTruthy();
      expect(s.repo.tv.activeEpisodes(second.targetId)).toHaveLength(1);
      expect(s.repo.tv.acquisitions(second.targetId)).toHaveLength(2);
    }
    expect(s.fixture.sourceAdds).toBe(1);
  } finally { await s.close(); }
},publicationTestTimeoutMs);

test("last withdrawal while verifying leaves durable view cleanup, not a published or deleted pack", async () => {
  const s = await setup(["tvdb:201","tvdb:202"]);
  try {
    const [pack] = queueTvSeasons(s.repo,s.request.requestId);
    s.fixture.addPack("withdrawn",["tvdb:201","tvdb:202"]);
    s.fixture.services.library.verify = async () => {
      withdrawTvRequest(s.repo,s.request.requestId);
      return true;
    };
    const dispatcher = () => operationDispatcher({repo:s.repo,getSettings:s.context.getSettings,tvServices:s.fixture.services});
    const tick = dispatcher();
    const job = pack!.acquisition.job_id!;
    const deadline = Date.now()+10000;
    const run = async () => {
      while (Date.now()<deadline && s.repo.getJobStatus(job)==="queued") {
        s.repo.operations.signalTransfers();
        if (!await tick()) await Bun.sleep(5);
      }
    };
    await expect(run()).rejects.toBeInstanceOf(LostLease);
    expect(s.repo.getJobStatus(job)).toBe("cancelled");
    expect(s.repo.tv.publications()).toHaveLength(1);
    s.reopen();
    const cleanup = s.db.query<{id:number},[]>("SELECT id FROM jobs WHERE type='tv_reconcile'").get()!;
    const resume = dispatcher();
    while (Date.now()<deadline && s.repo.getJobStatus(cleanup.id)==="queued") {
      if (!await resume()) await Bun.sleep(5);
    }
    expect(s.repo.getJobStatus(cleanup.id)).toBe("succeeded");
    expect(s.repo.tv.publications()).toEqual([]);
    expect(tvViewEntries(s.repo.tv,s.roots)).toEqual([]);
    expect(s.db.query("SELECT count(*) FROM lifecycle_version_files").values()).toEqual([[2]]);
    expect(s.fixture.sourceAdds).toBe(1);
  } finally { await s.close(); }
},publicationTestTimeoutMs);

test("resuming a waiting TV batch clears temporary pack status on publication", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    s.fixture.addRelease("available", ["tvdb:201"]);
    const a = s.enqueue();
    s.repo.tv.decision(a.id, { waitingForSources: true, waitingPack: { title: "Unavailable", episodeCount: 1 } });
    await acquireTv(s.context, s.repo.getJob(a.job_id!)!, s.fixture.services);
    const decision = JSON.parse(s.repo.tv.acquisition(a.id)!.decision_json!);
    expect(decision.plan).toBeDefined();
    expect(decision.waitingForSources).toBeUndefined();
    expect(decision.waitingPack).toBeUndefined();
  } finally { await s.close(); }
});

test("TV skips a confirmed pack and its hashless alias before registration", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const a = s.enqueue();
    const bad = s.fixture.addPack("bad", ["tvdb:201"]);
    const alias = s.fixture.addPack("alias", ["tvdb:201"]);
    const good = s.fixture.addPack("good", ["tvdb:201"]);
    const sourceTorrentId = s.repo.tv.bindDownload(a.id, { clientId: "previous", nativeId: bad.infoHash },
      { rootId: "tv", relativePath: "previous" }, bad.key);
    const admin = s.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    s.repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId, reason: "Bad pack" }, admin.id);
    const fetched: string[] = [];
    const services = s.fixture.services;
    services.search = async () => ({ offers: [bad, { ...alias, infoHash: null }, good], warnings: [] });
    services.fetchMetainfo = async offer => {
      fetched.push(offer.key);
      return s.fixture.packs.get(offer.key === "alias" ? bad.infoHash : offer.infoHash!)!.metainfo;
    };
    await acquireTv(s.context, s.repo.getJob(a.job_id!)!, services);
    expect(fetched).toEqual(["alias", "good"]);
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.fixture.inspections.map(row => row.key)).toEqual(["good"]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
  } finally { await s.close(); }
});

test("a TV defect during registration preserves the binding and selects another release", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const a = s.enqueue();
    const bad = s.fixture.addPack("damaged",["tvdb:201"]);
    s.fixture.addPack("good",["tvdb:201"]);
    const sourceTorrentId = s.repo.tv.bindDownload(a.id,{clientId:"previous",nativeId:bad.infoHash},
      {rootId:"tv",relativePath:"previous"},bad.key);
    const admin = s.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
    const {client} = s.fixture.services;
    const add = client.ensureAdded.bind(client);
    client.ensureAdded = async input => {
      const ref = await add(input);
      if (ref.nativeId === bad.infoHash)
        s.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId,reason:"Bad pack"},admin.id);
      return ref;
    };
    await acquireTv(s.context,s.repo.getJob(a.job_id!)!,s.fixture.services);
    expect(s.repo.tv.torrent(client.id,bad.infoHash)).not.toBeNull();
    expect(s.fixture.sourceAdds).toBe(2);
    expect(s.fixture.inspections.map(row => row.key)).toEqual(["good"]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
  } finally { await s.close(); }
});

test.each(["miss","invalid","remaining"] as const)("a TV feed %s searches only to replace an unusable download", async scenario => {
  const s = await setup(["tvdb:201"]);
  try {
    const {services} = s.fixture;
    const first = s.fixture.addRelease("incoming",scenario === "miss" ? ["tvdb:202"] : ["tvdb:201"],{invalid:true});
    const replacement = s.fixture.addRelease("alternate",["tvdb:201"]);
    const a = s.enqueue();
    s.repo.tv.decision(a.id,{feedOffers:scenario === "remaining" ? [first,replacement] : [first]});
    const modes:string[] = [];
    const decider = services.decider;
    services.decider = (entry,mode) => {
      const base = decider(entry,mode);
      return {...base,select:input => {
        modes.push(mode ?? "open");
        return base.select(input);
      }};
    };
    await acquireTv(s.context,s.repo.getJob(a.job_id!)!,services);
    expect(s.fixture.stats.searches).toBe(scenario === "invalid" ? 1 : 0);
    expect(s.fixture.stats.snatches).toBe(scenario === "miss" ? 0 : 2);
    expect(modes).toEqual(scenario === "miss" ? ["feed-only"] : ["feed-only",scenario === "invalid" ? "open" : "feed-only"]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(scenario === "miss" ? 0 : 1);
  } finally { await s.close(); }
},publicationTestTimeoutMs);

test("old reviewed alternatives cannot widen a feed after an unsupported release", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const first = s.fixture.addRelease("incoming",["tvdb:201"]);
    const outside = s.fixture.addRelease("outside",["tvdb:201"]);
    const a = queueTvSeasons(s.repo,s.request.requestId)[0]!.acquisition;
    const history = () => s.repo.candidateHistory(a.job_id!,"tv:"+a.id);
    const choices = () => reviewedSelection(s.repo,history(),{media:"tv",targetId:s.request.targetId},a.id,
      [first.key],z.object({reason:z.string()}));
    const common = {ctx:s.context,active() {},record() {},prefix:"tv:attempt:0"};
    const review = {reason:"Review"};
    // Older feed reviews could research a backup outside their original batch.
    await choices().choose({...common,position:0,input:{kind:"search"},
      search:async () => ({offers:[first,outside],warnings:[]}),
      review:async () => ({offer:first,review,alternatives:[{offer:outside,review}]}),
    });
    history().record(new RejectedRelease("unsupported",first.key,first.infoHash ?? undefined),"next");
    s.reopen();
    expect(history().find(first.key)?.reason).toBe("unsupported");
    expect(history().downloadFailed(first.key)).toBe(false);
    const choice = await choices().choose({...common,prefix:"tv:attempt:1",position:1,input:{kind:"feed",offers:[first]},
      search:async () => { throw new Error("Unexpected title search"); },
      review:async () => ({offer:null,review}),
    });
    expect(choice !== "retry" && !(choice instanceof RejectedRelease) && choice.offer === null).toBe(true);
    expect(s.db.query("SELECT count(*) FROM lifecycle_events WHERE event='candidate-selected'").values()).toEqual([[1]]);
  } finally { await s.close(); }
});

test("rejected local pack files cannot authorize a title search on a feed miss",async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const {services} = s.fixture;
    s.fixture.addPack("retained",["tvdb:201","tvdb:203"]);
    await acquireTv(s.context,s.repo.getJob(s.enqueue().job_id!)!,services);
    extendRequest(s,["tvdb:201","tvdb:202"]);
    const feed = s.fixture.addRelease("incoming",["tvdb:203"]);
    const a = s.enqueue("recovery");
    s.repo.tv.decision(a.id,{feedOffers:[feed]});
    const searches = s.fixture.stats.searches;
    const inspections = s.fixture.inspections.length;
    await acquireTv(s.context,s.repo.getJob(a.job_id!)!,services);
    expect(s.fixture.inspections.length).toBeGreaterThan(inspections);
    expect(s.fixture.stats.searches).toBe(searches);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
  } finally { await s.close(); }
},publicationTestTimeoutMs);

test("a TV feed review chooses a listing but cannot change its download identity", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const offer = s.fixture.addRelease("incoming",["tvdb:201"]);
    const unrelated = s.fixture.addRelease("unrelated",["tvdb:202"]);
    const a = s.enqueue();
    s.repo.tv.decision(a.id,{feedOffers:[offer]});
    const {services} = s.fixture;
    const decider = services.decider;
    services.decider = (...args) => ({...decider(...args),select:async () => ({
      offer:{...unrelated,key:offer.key},reason:"Pick the feed entry",
    })});
    const fetch = services.fetchMetainfo;
    services.fetchMetainfo = entry => {
      expect(entry.infoHash === offer.infoHash && entry.url === offer.url).toBe(true);
      return fetch(entry);
    };
    await acquireTv(s.context,s.repo.getJob(a.job_id!)!,services);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
  } finally { await s.close(); }
},publicationTestTimeoutMs);

test("TV fetch resolves the current inbox URL even when it rotates after selection", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const now = new Date().toISOString();
    const result = { mediaType: "tv" as const, title: "Episode", provider: "Fixture", guid: "persistent",
      url: "https://fixture.invalid/old", infoHash: null, sizeBytes: 128, seeders: 1, leechers: 0, raw: {} };
    s.repo.releaseInbox.ensureFeed("rotate", result.provider, "tv", now);
    const [inboxId] = s.repo.releaseInbox.ingest("rotate", [result], now);
    const offer = { ...releaseOfferFromResult(result), inboxId };
    const a = s.enqueue();
    s.repo.tv.decision(a.id, { feedOffers: [offer] });
    const services = s.fixture.services;
    const decider = services.decider;
    const url = "https://fixture.invalid/new";
    services.decider = (...args) => ({ ...decider(...args), select: async () => {
      s.repo.releaseInbox.ingest("rotate", [{ ...result, url }], now);
      return { offer, reason: "Fixture" };
    } });
    let fetched;
    services.fetchMetainfo = async current => { fetched = current; throw new Error("stop at fetch"); };
    await expect(acquireTv(s.context, s.repo.getJob(a.job_id!)!, services)).rejects.toThrow("stop at fetch");
    expect(fetched).toMatchObject({ key: offer.key, inboxId, url });
  } finally { await s.close(); }
});

test("new TV packs reserve one canonical object per member and publish without a payload copy", async () => {
  const s = await setup(["tvdb:201", "tvdb:202"]);
  try {
    s.fixture.services.client.capabilities.canonicalDownloads = true;
    let sealed = 0; s.fixture.services.client.sealDownload = async () => { sealed++; };
    s.fixture.addPack("canonical-pack", ["tvdb:201", "tvdb:202", ...Array.from({ length: 299 }, (_, i) => `unrequested:${i}`)]);
    const acquisition = s.enqueue();
    await acquireTv(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services);
    const download = s.repo.tv.downloads(s.request.targetId)[0]!;
    const sourceRoot = path.join(s.root, "downloads", JSON.parse(download.location_json).relativePath);
    const plan = (await readCanonicalDownload(s.roots.contentRoot, sourceRoot))!;
    expect(plan.sealed).toBe(true); expect(sealed).toBe(1);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(2);
    const version = s.repo.tv.versionSources(s.request.targetId)[0]!.version;
    for (const file of version.files) {
      expect(plan.files.some(member => member.id === file.id)).toBe(true);
      const member = plan.files.find(member => member.id === file.id)!;
      const canonical = path.join(s.roots.contentRoot, file.relativePath);
      expect(await fs.realpath(path.join(sourceRoot, member.path))).toBe(canonical);
      expect((await fs.stat(canonical)).nlink).toBe(1);
    }
    expect(plan.files).toHaveLength(301); // Unrequested members remain reserved, not published.
    expect(version.files).toHaveLength(2);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);
test("TV completion retains researched copies and queues them before publication, including restart", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const primary = s.fixture.addRelease("primary", ["tvdb:201"]);
    const copy = { ...primary, key: "research-copy", provider: "Other", url: "https://other.invalid/private" };
    const decider = s.fixture.services.decider;
    s.fixture.services.decider = entry => {
      const original = decider(entry);
      return { ...original, select: async input => ({ ...await original.select(input), matchingOffers: [copy] }) };
    };
    s.fixture.setPlexVerified(false);
    const acquisition = s.enqueue();
    const job = s.repo.getJob(acquisition.job_id!)!;
    await expect(acquireTv(s.context, job, s.fixture.services)).rejects.toThrow("Plex did not verify");
    const [receipt] = s.repo.crossSeed.receipts();
    expect(receipt).toBeDefined();
    expect(crossSeedOffer(s.repo, receipt!.command).key).toBe(copy.key);
    expect(s.fixture.stats.snatches).toBe(1);
    s.reopen();
    s.fixture.setPlexVerified(true);
    await acquireTv(s.context, s.repo.getJob(job.id)!, s.fixture.services);
    expect(s.repo.crossSeed.receipts()).toHaveLength(1);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
  } finally { await s.close(); }
});

test("TV restart consumes an absent add rejected for capacity before searching again", async () => {
  const keys = ["tvdb:201"];
  const s = await setup(keys);
  try {
    const first = s.fixture.addPack("first", keys);
    const fallback = s.fixture.addPack("fallback", keys);
    const { services } = s.fixture;
    const { client, search } = services;
    const { ensureAdded, inspect } = client;
    const job = s.enqueue().job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    client.ensureAdded = async () => { throw new Error("Unknown TV add outcome"); };
    await expect(operationDispatcher(s.context)()).rejects.toThrow("Unknown TV add outcome");
    expect(s.repo.operations.get(run)?.stage).toBe("adding");
    s.reopen();

    const observed: string[] = [];
    client.inspect = async ref => { observed.push(ref.nativeId); throw new TorrentNotFoundError(); };
    services.search = async () => { throw new Error("Interrupted fallback search"); };
    const disk = await fs.statfs(s.root, { bigint: true });
    const space = spyOn(fs, "statfs").mockResolvedValue({ ...disk, blocks:1n, bavail: 0n });
    try {
      s.db.exec(`CREATE TEMP TRIGGER fail_clear BEFORE UPDATE OF stage ON operations
        WHEN OLD.stage='adding' AND NEW.stage='acquire'
        BEGIN SELECT RAISE(ABORT, 'Cannot clear TV pin'); END`);
      s.repo.retryJob(job);
      await expect(operationDispatcher(s.context)()).rejects.toThrow("Cannot clear TV pin");
      expect(s.repo.operations.get(run)?.stage).toBe("adding");
      expect(s.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
      s.db.exec("DROP TRIGGER fail_clear");
      s.repo.retryJob(job);
      await expect(operationDispatcher(s.context)()).rejects.toThrow("Interrupted fallback search");
    } finally { space.mockRestore(); }
    expect(observed).toEqual([first.infoHash, first.infoHash]);
    expect(s.repo.activityReads.decisions([job]).get(job)?.[0]).toMatchObject({reason:"capacity", outcome:"next"});
    const cleared = s.repo.operations.get(run)!;
    expect(cleared.stage).toBe("acquire");
    expect(JSON.parse(cleared.state_json ?? "null")).toBeNull();
    client.ensureAdded = ensureAdded;
    client.inspect = inspect;
    services.search = search;
    s.reopen();
    s.repo.retryJob(job);
    expect(await operationDispatcher(s.context)()).toBe(true);
    expect(s.repo.tv.downloads(s.request.targetId).map(row => row.offer_key)).toEqual([fallback.key]);
  } finally { await s.close(); }
});

test("TV uses verified byte requirements, rejecting a pack that cannot fit before adding an alternative", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const tooLarge = s.fixture.addPack("capacity-rejected", ["tvdb:201"]);
    s.fixture.addPack("capacity-fallback", ["tvdb:201"]);
    const fetch = s.fixture.services.fetchMetainfo;
    const length = 1024 ** 5;
    s.fixture.services.fetchMetainfo = offer => offer.key === tooLarge.key
      ? Promise.resolve(bencode.encode({ info: { name: "enormous.mkv", length, "piece length": length, pieces: Buffer.alloc(20) } }))
      : fetch(offer);
    const acquisition = s.enqueue();
    await acquireTv(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services);
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.repo.tv.downloads(s.request.targetId).map(download => download.offer_key)).toEqual(["capacity-fallback"]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
  } finally { await s.close(); }
});
async function until(runtime: Pick<Runtime, "reconcile">, predicate: () => boolean, description: () => string, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`TV job did not finish: ${description()}`);
    await runtime.reconcile();
    await Bun.sleep(15);
  }
}
async function assertOwnedViews(s: Awaited<ReturnType<typeof setup>>) {
  const views = tvViewEntries(s.repo.tv, s.roots);
  for (const view of views) {
    const link = path.join(s.roots.viewRoot, view.relativePath);
    expect((await fs.lstat(link)).isSymbolicLink()).toBe(true);
    expect(await fs.realpath(link)).toBe(view.contentPath);
    expect(view.contentPath.startsWith(`${s.roots.contentRoot}/files/`)).toBe(true);
    expect(await fs.readFile(link)).toEqual(await fs.readFile(view.contentPath));
  }
  return views;
}

for (const restart of [false, true]) {
  test(`TV publishes on completion notifications ${restart ? "missed while stopped" : "without recurring checks"}`, async () => {
    const s = await setup(["tvdb:201"]);
    let runtime: Runtime | undefined;
    const connect = Promise.withResolvers<void>();
    try {
      const offer = s.fixture.addPack("event-pack", ["tvdb:201"]);
      const settings = s.repo.getSettings();
      settings.movies.plexUrl = "http://plex.invalid";
      settings.movies.plexToken = "fixture-token";
      settings.tv.plexSectionId = "16";
      s.repo.updateSettings(settings);
      const job = s.enqueue().job_id!;
      let completedAt: string | undefined;
      let plexReady = false, checks = 0, verifications = 0;
      const inspect = s.fixture.services.client.inspect;
      s.fixture.services.client.inspect = async ref => {
        checks++;
        const snapshot = await inspect(ref);
        return completedAt ? { ...snapshot, completedAt } : { ...snapshot, state: "downloading", complete: false, bytesDone: 0 };
      };
      s.fixture.services.timing!.stallMs = 120_000;
      Object.assign(s.fixture.services.timing!, { plexAttempts: 3, plexRetryMs: 5000 });
      s.fixture.services.library.verify = async (_entry, files) => {
        verifications++;
        expect(files[0]?.episodes.map(episode => episode.key)).toEqual(["tvdb:201"]);
        expect(files[0]?.serverPath).toStartWith(settings.tv.plexViewPath + "/");
        return plexReady;
      };
      let sendPlex!: (data: string) => void;
      const plexEventFetcher = (async (_input: unknown, init?: RequestInit) => {
        // Open the publishing worker's stream only after the first negative read is durable.
        if (!restart || completedAt) await connect.promise;
        return new Response(new ReadableStream({
          start(controller) {
            sendPlex = data => controller.enqueue(new TextEncoder().encode(data));
            init?.signal?.addEventListener("abort", () => controller.close(), { once: true });
          },
        }), { headers: { "Content-Type": "text/event-stream" } });
      }) as typeof fetch;
      const spool = path.join(s.root, "torrent-events");
      const start = async () => { runtime = await testWorker(s.context, { torrentCompletionDirectory: spool, plexEventFetcher }); };
      const run = s.repo.getJobExecution(job)!.run_id;
      const waiting = (stage: string) => {
        const operation = s.repo.operations.get(run);
        return operation?.stage === stage && operation.status === "waiting" && operation.lease === null;
      };
      const waitFor = async (condition: () => boolean | Promise<boolean>) => {
        const deadline = Date.now() + 10_000;
        while (!await condition()) {
          if (Date.now() >= deadline) throw new Error(`TV event run did not reach expected state: ${JSON.stringify(s.repo.getJob(job))}`);
          await runtime!.reconcile();
          await Bun.sleep(10);
        }
      };
      await start();
      await waitFor(() => waiting("observe-transfer"));
      expect(checks).toBe(1);
      await Bun.sleep(80);
      expect(checks).toBe(1);
      if (restart) { await runtime!.stop(); runtime = undefined; }
      completedAt = new Date().toISOString();
      if (restart) { await start(); s.repo.operations.signalTransfers(); }
      else {
        const receipt = path.join(spool, `${offer.infoHash}.test`);
        await fs.writeFile(receipt, "");
        await fs.rename(receipt, receipt + ".done");
      }
      await waitFor(() => waiting("verify-publication"));
      expect(verifications).toBe(1);
      connect.resolve();
      await waitFor(() => verifications === 2 && waiting("verify-publication"));
      expect(s.fixture.stats.scans).toBe(1);
      expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(0);
      plexReady = true;
      sendPlex('data: {"ActivityNotification":{"event":"ended","Activity":{"type":"library.update.section","Context":{"librarySectionID":16}}}}\n\n');
      await waitFor(() => s.repo.getJobStatus(job) === "succeeded");
      expect(verifications).toBe(3);
      expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
      expect(acquisitionLatencyPrometheus(s.repo)).toContain(
        'podible_acquisition_latency_seconds_count{media="tv",phase="complete_to_ready"} 1\n',
      );
      await assertOwnedViews(s);
    } finally { connect.resolve(); await runtime?.stop(); await s.close(); }
  }, 30_000);
}

function extendRequest(s: Awaited<ReturnType<typeof setup>>, keys: string[]) {
  const request = s.repo.tv.requestById(s.request.requestId)!;
  const episodes = s.repo.tv.entry(s.request.entryId)!.episodes;
  return s.repo.tv.requestEpisodes(request.user_id, s.request.entryId, defaultVideoQualityPolicy,
    episodes.filter((episode) => keys.includes(episode.key)).map((episode) => episode.id));
}

function seasonCatalog(count: number, future = false) {
  const entry = catalog();
  entry.episodes = Array.from({ length: count }, (_, index) => ({ ...structuredClone(entry.episodes[0]!), key: `tvdb:${201 + index}`,
    title: `Episode ${index + 1}`, airDate: future && index === count - 1 ? "2099-01-01" : "2019-01-01",
    numbering: [{ scheme: "tvdb:aired", season: 2, episode: index + 1, absolute: index + 13, source: "explicit-fixture" }] }));
  return entry;
}

test("TV pack probes run in bounded parallel batches and are not repeated on durable import retry", async () => {
  const entry = { ...seasonCatalog(6), key: "tvdb:307375", tmdbId: 4294 };
  const keys = entry.episodes.map(episode => episode.key);
  const s = await setup(keys, entry, 2);
  let runtime: Runtime | undefined;
  try {
    s.fixture.addPack("probe-pack", keys);
    s.fixture.services.client.capabilities.canonicalDownloads = true;
    s.fixture.services.client.sealDownload = async () => {};
    const inspectProbe = s.fixture.services.probe;
    const probes: string[] = [];
    let inFlight = 0, maximum = 0, interruptImport = true;
    s.fixture.services.probe = async file => {
      probes.push(path.basename(file));
      maximum = Math.max(maximum, ++inFlight);
      try { await Bun.sleep(40); return await inspectProbe(file); }
      finally { inFlight--; }
    };
    const decider = s.fixture.services.decider;
    s.fixture.services.decider = work => {
      const original = decider(work);
      return { ...original, async inspect(input) {
        expect(input.files.map(file => file.index)).toEqual([0, 1, 2, 3, 4, 5]);
        if (interruptImport) throw new Error("fixture import interrupted after probing");
        return original.inspect(input);
      } };
    };
    const jobId = s.enqueue().job_id!;

    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJobStatus(jobId) === "failed", () => JSON.stringify(s.repo.getJob(jobId)));
    expect(s.repo.getJob(jobId)?.error).toBe("tv-acquisition-failed");
    expect(maximum).toBe(4);
    expect(new Set(probes).size).toBe(6);
    expect(inFlight).toBe(0);
    await runtime.stop();
    runtime = undefined;
    s.reopen();
    interruptImport = false;
    s.repo.retryJob(jobId);
    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJobStatus(jobId) === "succeeded", () => JSON.stringify(s.repo.getJob(jobId)));
    expect(probes).toHaveLength(6);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(6);
    const runId = s.repo.getJobExecution(jobId)!.run_id;
    expect(s.repo.operations.get(runId)?.status).toBe("done");
    await assertOwnedViews(s);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test("a failed TV adoption group keeps sibling proofs reusable but does not publish partial results", async () => {
  const entry = { ...seasonCatalog(3), key: "tvdb:307375", tmdbId: 4294 }, keys = entry.episodes.map(episode => episode.key);
  const s = await setup(keys, entry, 2);
  try {
    const offer = s.fixture.addPack("partial-group", keys);
    s.fixture.services.client.capabilities.canonicalDownloads = true;
    s.fixture.services.client.sealDownload = async () => {};
    const job = s.repo.getJob(s.enqueue().job_id!)!;
    let failure: string | undefined;
    let sibling: string | undefined;
    const saved = new Map<string, unknown>();
    const execution: NonNullable<WorkerContext["execution"]> = { key: "adoption-group-test", assertActive() {}, sleep: async () => {},
      run: async <T>(name: string, action: () => T | Promise<T>) => {
        if (saved.has(name)) return saved.get(name) as T;
        if (!failure && name.endsWith(":adopt-group:0")) {
          const files = await s.fixture.services.client.files({ clientId: s.fixture.services.client.id, nativeId: offer.infoHash! });
          failure = await fs.realpath(files[1]!.path) + ".podible-finalized.json";
          sibling = await fs.realpath(files[0]!.path) + ".podible-finalized.json";
          await fs.mkdir(failure);
        }
        const value = await action(); saved.set(name, value); return value;
      } };
    const run = () => acquireTv({ ...s.context, execution }, job, s.fixture.services);
    await expect(run()).rejects.toThrow("Invalid canonical download record");
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(0);
    expect(saved.has("tv:attempt:0:adopt-group:0")).toBe(false);
    const before = await fs.lstat(sibling!, { bigint: true });
    await fs.rmdir(failure!);
    await run();
    expect((await fs.lstat(sibling!, { bigint: true })).ino).toBe(before.ino);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(3);
    await assertOwnedViews(s);
  } finally { await s.close(); }
});

if (process.env.PODIBLE_BENCH_TV_ADOPTION === "1") test("benchmark serial and grouped adoption of a 12-file canonical TV pack", async () => {
  for (let trial = 0; trial < 5; trial++) for (const batchAdoption of trial % 2 === 0 ? [false, true] : [true, false]) {
    const entry = { ...seasonCatalog(12), key: "tvdb:307375", tmdbId: 4294 };
    const keys = entry.episodes.map(episode => episode.key), s = await setup(keys, entry, 2);
    try {
      s.fixture.addPack("benchmark-pack", keys);
      s.fixture.services.client.capabilities.canonicalDownloads = true;
      s.fixture.services.client.sealDownload = async () => {};
      const job = s.repo.getJob(s.enqueue().job_id!)!;
      let time = 0, steps = 0;
      const execution: NonNullable<WorkerContext["execution"]> = { key: "adoption-benchmark", assertActive() {}, sleep: async () => {},
        run: async <T>(name: string, action: () => T | Promise<T>) => {
          const start = performance.now(), result = await action();
          if (name === "tv:target-snapshot") return { ...result as object, batchAdoption } as T;
          if (/:(?:file-id|adopt|adopt-group):\d+$/.test(name) || name.endsWith(":adoption-mode")) {
            time += performance.now() - start; steps++;
          }
          return result;
        } };
      await acquireTv({ ...s.context, execution }, job, s.fixture.services);
      expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(12);
      console.log(JSON.stringify({ trial, batchAdoption, steps, adoptMs: Math.round(time * 10) / 10 }));
    } finally { await s.close(); }
  }
});

const engine = "sqlite";
for (const variant of ["default-off", "malformed-pilot", "revoked-before-snatch", "revoked-during-plex", "equivalent", "better",
  "crash-after-promotion", "dispatch-write-failure", "token-rotated-while-parked", "revoked-during-add-recovery",
  "lower-quality", "partial-coverage", "partial-reuse", "lost-resume-ack", "previously-downloaded", "unmatched-layout", "unmatched-content", "below-half-reuse", "unchecked-content", "roster-race"] as const) {
  test(`TV feed season-pack promotion: ${engine} ${variant}`, async () => {
    const entry = { ...seasonCatalog(2), key: "tvdb:307375", tmdbId: 4294 };
    const s = await setup(entry.episodes.map(episode => episode.key), entry, 2);
    let runtime: Pick<Runtime, "reconcile" | "stop"> | undefined;
    let concurrent: Database | undefined;
    try {
      // Distinct sizes allow the reuse planner to match opaque canonical filenames; file 1 ends on a piece boundary.
      const singleBytes = [Buffer.alloc(2 * fixturePieceBytes, 0x31), Buffer.alloc(fixturePieceBytes, 0x32)];
      {

        const tick = operationDispatcher(s.context);
        runtime = {
          async reconcile() {
            s.repo.operations.signalTransfers();
            try { await tick(); }
            catch (error) {
              if (variant !== "lost-resume-ack" || !(error instanceof Error) ||
                error.message !== "Transmission started the pack but the acknowledgement was lost") throw error;
            }
          },
          async stop() {},
        };
      }
      for (const [i, episode] of entry.episodes.entries()) {
        s.fixture.clearOffers();
        s.fixture.addPack(`selected-single-${i}`, [episode.key], { bytes: [singleBytes[i]!] });
        const { acquisition } = queueTvAcquisition(s.repo, s.request.requestId, "initial", [s.request.episodeIds[i]!]);
        await until(runtime, () => s.repo.getJob(acquisition.job_id!)?.status === "succeeded",
          () => JSON.stringify(s.repo.getJob(acquisition.job_id!)), publicationWaitMs);
      }
      expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
      const ownerId = s.repo.tv.requestById(s.request.requestId)!.user_id;
      const notificationEvents = () => s.db.query("SELECT key FROM app_state WHERE key GLOB 'notifications:delivery:v1:event:*' ORDER BY key").all();
      const originalNotices = notificationEvents();
      expect(originalNotices).toHaveLength(2); // Initial Plex availability records an event for each publication.
      const optIn = (repo: BooksRepo, ids: unknown) => repo.setJsonState(TV_SEASON_PACK_PROMOTION_PILOT, ids);
      expect(s.repo.getJsonState(TV_SEASON_PACK_PROMOTION_PILOT)).toBeNull();
      if (variant === "malformed-pilot") optIn(s.repo, [s.request.targetId, "invalid"]);
      else if (variant !== "default-off") optIn(s.repo, [s.request.targetId]);
      const oldSelection = s.repo.tv.activeEpisodes(s.request.targetId);
      expect(new Set(oldSelection.map(row => row.version_id)).size).toBe(2);
      const oldRevision = s.repo.tv.target(s.request.targetId)!.revision;
      const originals = await Promise.all((await assertOwnedViews(s)).map(async view => {
        const { dev, ino } = await fs.stat(view.contentPath);
        return { ...view, bytes: await fs.readFile(view.contentPath), dev, ino };
      }));
      expect(originals.map(file => file.bytes)).toEqual(singleBytes);
      const oldRegistrations = s.repo.tv.downloads(s.request.targetId);
      expect(oldRegistrations).toHaveLength(2);
      const sourceAdds = s.fixture.sourceAdds;
      s.fixture.services.search = async () => { throw new Error("Pack promotion must not run a title search"); };
      let canonicalReads = 0;
      s.fixture.services.seasonCatalog = { resolve: async id => {
        expect(id).toBe(entry.tmdbId);
        canonicalReads++;
        return structuredClone(entry);
      } };
      const candidateBytes = [...singleBytes];
      if (variant === "better" || variant === "unmatched-content" || variant === "unchecked-content")
        candidateBytes[1] = Buffer.alloc(fixturePieceBytes, 0x42);
      if (variant === "unmatched-content" || variant === "below-half-reuse") candidateBytes[0] = Buffer.alloc(2 * fixturePieceBytes, 0x41);
      if (variant === "partial-reuse" || variant === "lost-resume-ack") candidateBytes[1] = Buffer.alloc(3 * fixturePieceBytes / 2, 0x43);
      if (variant === "unmatched-layout") {
        candidateBytes[0] = Buffer.alloc(3 * fixturePieceBytes / 2, 0x41);
        candidateBytes[1] = Buffer.alloc(5 * fixturePieceBytes / 4, 0x42);
      }
      const pack = s.fixture.addPack("promotion-candidate", entry.episodes.map(episode => episode.key), { bytes: candidateBytes, reuse: true });
      const pilot = s.fixture.packs.get(pack.infoHash!)!.reuse!;
      if (variant === "unchecked-content") pilot.uncheckedAfterCheck = fixturePieceBytes;
      s.fixture.services.client.capabilities.canonicalDownloads = true;
      s.fixture.services.client.capabilities.recheck = true;
      if (variant === "lost-resume-ack") {
        const resume = s.fixture.services.client.resume;
        s.fixture.services.client.resume = async ref => {
          await resume(ref);
          throw new Error("Transmission started the pack but the acknowledgement was lost");
        };
      }
      const result = { mediaType: "tv" as const, provider: pack.provider, guid: "promotion-fixture",
        title: "Anime Work Two S02 WEB", url: pack.url, infoHash: pack.infoHash, sizeBytes: pack.sizeBytes,
        seeders: 3, leechers: null, raw: {} };
      Object.assign(pack, releaseOfferFromResult(result)); // The synthetic verifier uses the immutable inbox offer key.
      const batch = [result];
      const scope = { media: "tv" as const, targetId: s.request.targetId };
      const otherAcquisition = s.repo.tv.acquisitions(scope.targetId)[0]!.id;
      const sharedCopies = () => selectedCopies(s.repo, scope, otherAcquisition, pack.key);
      const reviewCopies = variant === "better" || variant === "revoked-during-plex" || variant === "equivalent" ||
        variant === "roster-race" || variant === "crash-after-promotion" || variant === "dispatch-write-failure";
      let reviews = 0;
      if (reviewCopies) {
        for (const id of ["mirror", "different-encode"]) {
          const other = s.fixture.addPack(id, entry.episodes.map(ep => ep.key),
            { bytes: id === "mirror" ? candidateBytes : singleBytes, reuse: true });
          batch.push({ ...result, guid: id, url: other.url, infoHash: other.infoHash,
            title: id === "mirror" ? result.title : "Anime Work Two S02 HDTV" });
        }
      }
      if (variant === "previously-downloaded") {
        const inspect = s.fixture.services.client.inspect;
        s.fixture.services.client.inspect = async ref => {
          const seen = await inspect(ref);
          return ref.nativeId === pack.infoHash ? { ...seen, complete: true, bytesDone: seen.sizeBytes,
            verifiedBytes: seen.sizeBytes!, uncheckedBytes: 0, downloadedEver: seen.sizeBytes! } : seen;
        };
      }
      let metainfoReads = 0;
      const fetchMetainfo = s.fixture.services.fetchMetainfo;
      s.fixture.services.fetchMetainfo = async offer => {
        metainfoReads++;
        if (variant === "revoked-before-snatch") optIn(s.repo, []);
        return fetchMetainfo(offer);
      };
      const decider = s.fixture.services.decider;
      s.fixture.services.decider = (entry, mode) => {
        const base = decider(entry);
        if (mode === "feed-only") return { ...base, select: async ({ offers, allowDecisions }) => {
          // A reviewer may prefer the mirror but cannot reorder the feed or rank downloads.
          expect(allowDecisions).toBe(false);
          expect(offers.map(o => o.key)).toEqual(batch.map(item => releaseOfferFromResult(item).key));
          reviews++;
          return { offer: offers[1]!, reason: "Same WEB pack", matchingOffers: [offers[variant === "equivalent" ? 2 : 0]!],
            alternatives: [{ offer: offers[2]!, review: { reason: "Other encode" } }] };
        } };
        return { ...base, inspect: async input => {
          const plan = await base.inspect(input);
          if (variant === "partial-coverage") plan.files.pop(); // Intake predicted complete; actual import does not.
          if (variant === "lower-quality") plan.files[1]!.facts.source = "hdtv";
          return plan;
        } };
      };
      if (variant === "better") {
        const probe = s.fixture.services.probe;
        s.fixture.services.probe = async file => {
          const facts = await probe(file);
          for (const stream of facts.streams) if (stream.codec_type === "video" && path.basename(file) === "episode-2.mkv") {
            stream.width = 1920; stream.height = 1080;
          }
          return facts;
        };
      }
      const stagedLinks: string[] = [];
      let tokenRotated = false;
      let scans = 0, raced = false;
      if (variant === "roster-race" || variant === "revoked-during-plex") concurrent = openDatabase(s.db.filename);
      s.fixture.services.library = {
        scan: async () => { scans++; },
        verify: async (work, files) => {
          expect(work.key).toBe(entry.key);
          expect(s.repo.crossSeed.receipts()).toEqual([]);
          expect(sharedCopies()).toEqual([]);
          expect(files.flatMap(file => file.episodes.map(episode => episode.id)).sort()).toEqual([...s.request.episodeIds].sort());
          expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual(oldSelection);
          for (const file of files) {
            const link = path.join(s.roots.viewRoot, path.posix.relative(s.roots.serverViewRoot, file.serverPath));
            expect((await fs.lstat(link)).isSymbolicLink()).toBe(true);
            stagedLinks.push(link);
          }
          for (const old of originals)
            expect(await fs.realpath(path.join(s.roots.viewRoot, old.relativePath))).toBe(old.contentPath);
          if (variant === "token-rotated-while-parked") return tokenRotated;
          if (concurrent && !raced) {
            raced = true;
            const writer = new BooksRepo(concurrent);
            if (variant === "revoked-during-plex") optIn(writer, []);
            else {
              const expanded = { ...entry, episodes: seasonCatalog(3).episodes };
              writer.tv.requestSeasons(ownerId, expanded, defaultVideoQualityPolicy, [2]);
            }
            expect(s.repo.tv.target(s.request.targetId)!.revision).toBe(oldRevision);
          }
          return true;
        },
      };
      let matcherCalls = 0, versionReads = 0;
      const readVersion = s.repo.tv.version.bind(s.repo.tv);
      s.repo.tv.version = (id) => { versionReads++; return readVersion(id); };
      s.context.tvFeedMatcher = async ({ targets, offers }) => {
        matcherCalls++;
        expect(versionReads).toBe(0); // RSS must not hydrate each selected version.
        expect(targets.map(target => target.promotionSeasons)).toEqual([[2]]);
        expect(offers.map(offer => offer.title)).toEqual(batch.map(item => item.title));
        return [{ targetId: s.request.targetId, releaseIndexes: batch.map((_, i) => i), reason: "Plausible whole season pack" }];
      };
      s.repo.releaseInbox.ensureFeed("promotion-feed", pack.provider, "tv", new Date().toISOString());
      const releaseIds = s.repo.releaseInbox.ingest("promotion-feed", batch, new Date().toISOString());
      const feedJob = s.repo.createJob({ type: "tv_feed_match", payload: { releaseIds } });
      await until(runtime, () => s.repo.getJob(feedJob.id)?.status === "succeeded",
        () => JSON.stringify(s.repo.getJob(feedJob.id)), publicationWaitMs);
      const upgrade = s.repo.tv.acquisitions(s.request.targetId).find(item => item.reason === "upgrade");
      if (variant === "default-off" || variant === "malformed-pilot") {
        expect(upgrade).toBeUndefined();
        expect([matcherCalls, versionReads, canonicalReads, metainfoReads]).toEqual([0, 0, 0, 0]);
        expect(s.fixture.sourceAdds).toBe(sourceAdds);
        expect([pilot.rechecks.length, pilot.resumes.length, pilot.writes.length]).toEqual([0, 0, 0]);
        expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual(oldSelection);
        return;
      }
      expect(matcherCalls).toBe(1);
      if (!upgrade) throw new Error("Expected opted-in season-pack acquisition");
      expect(JSON.parse(upgrade.decision_json!).batchEpisodeIds).toEqual(s.request.episodeIds);
      const dispatchId = copyId(JSON.stringify({ scope, acquisitionId: upgrade.id, selectedKey: pack.key }));
      let addAttempts = 0, addChecks = 0;
      if (variant === "revoked-during-add-recovery") {
        const clientId = "transmission:" + randomUUID();
        const users = () => s.repo.registrations.state({ clientId, infoHash: pack.infoHash! }).users.length;
        s.fixture.services.client = { ...s.fixture.services.client, id: clientId,
          async ensureAdded() { addAttempts++; throw new Error("Interrupted promotion add"); },
          async inspect(ref) {
            expect(ref).toEqual({ clientId, nativeId: pack.infoHash! });
            addChecks++;
            optIn(s.repo, []);
            throw new TorrentNotFoundError();
          },
        };
        await expect(until(runtime, () => addAttempts > 0, () => "waiting for promotion add")).rejects.toThrow("Interrupted promotion add");
        const run = s.repo.getJobExecution(upgrade.job_id!)!.run_id;
        expect(s.repo.operations.get(run)?.stage).toBe("adding");
        expect(users()).toBe(1);
        s.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
        await until(runtime, () => addChecks > 0, () => "waiting for registration recovery");
        expect(users()).toBe(0);
      }
      if (variant === "crash-after-promotion") {
        s.context.onPlexChange = () => () => { throw new LostLease("Interrupted after promotion"); };
      }
      if (variant === "dispatch-write-failure") {
        s.db.run(`CREATE TEMP TRIGGER fail_dispatch BEFORE INSERT ON operations
          WHEN NEW.kind='dispatch-selected-copies' BEGIN SELECT RAISE(ABORT, 'dispatch unavailable'); END`);
      }
      if (variant === "token-rotated-while-parked") {
        Object.assign(s.fixture.services.timing!, { plexAttempts: 3, plexRetryMs: 5000 });
        const run = s.repo.getJobExecution(upgrade.job_id!)!.run_id;
        await until(runtime, () => stagedLinks.length > 0, () => "waiting for the first Plex read", publicationWaitMs);
        const parked = s.repo.operations.get(run)!;
        expect(parked.stage).toBe("verify-publication");
        expect(parked.status).toBe("waiting");
        expect(parked.lease).toBeNull();
        expect(stagedLinks).toHaveLength(2);
        expect(s.repo.tv.publications()).toHaveLength(1);
        const settings = s.repo.getSettings();
        settings.movies.plexToken = randomUUID();
        s.repo.updateSettings(settings);
        tokenRotated = true;
        expect(s.repo.operations.wake(run)).toBe(true);
      }
      const finish = until(runtime, () => s.repo.getJob(upgrade.job_id!)?.status === "succeeded",
        () => JSON.stringify(s.repo.getJob(upgrade.job_id!)), publicationWaitMs);
      if (variant === "dispatch-write-failure") {
        await expect(finish).rejects.toThrow("dispatch unavailable");
        expect(s.repo.tv.activeEpisodes(scope.targetId)).toEqual(oldSelection);
        expect(s.repo.tv.target(scope.targetId)!.revision).toBe(oldRevision);
        expect(sharedCopies()).toEqual([]);
        expect(s.repo.operations.get(dispatchId)).toBeFalsy();
        return;
      }
      if (variant === "crash-after-promotion") {
        await expect(finish).rejects.toThrow("Interrupted after promotion");
        s.reopen();
        expect(s.repo.tv.target(scope.targetId)!.revision).toBe(oldRevision + 1);
        expect(s.repo.tv.acquisition(upgrade.id)!.finished_at).not.toBeNull();
        expect(s.repo.crossSeed.receipts()).toEqual([]);
        expect(sharedCopies().map(copy => copy.offer.inboxId)).toEqual([releaseIds[1]!]);
        expect(runCopyDispatch(s.repo, dispatchId)).toBe(true);
        expect(runCopyDispatch(s.repo, dispatchId)).toBe(false);
      } else await finish;
      expect(metainfoReads).toBe(1);
      if (reviewCopies) {
        const { promotionRankingId } = JSON.parse(s.repo.tv.acquisition(upgrade.id)!.decision_json!);
        const ranking = s.repo.getJsonState("acquisition:ranking:" + promotionRankingId);
        expect(ranking).toMatchObject({ acquisitionId: "tv:" + upgrade.id, attempts: [{
          offer: { key: pack.key }, review: { matchingOffers: variant === "equivalent" ? [] : [{ inboxId: releaseIds[1] }] },
        }] });
        expect(reviews).toBe(1);
        const receipts = s.repo.crossSeed.receipts();
        const hasCopy = variant === "better" || variant === "crash-after-promotion";
        expect(receipts).toHaveLength(hasCopy ? 1 : 0);
        expect(sharedCopies().map(copy => copy.offer.inboxId)).toEqual(hasCopy ? [releaseIds[1]!] : []);
        if (variant === "revoked-during-plex" || variant === "roster-race") {
          expect(s.repo.operations.get(dispatchId)).toBeFalsy();
          expect(selectedCopies(s.repo, scope, upgrade.id, pack.key)).toEqual([]);
        }
        if (hasCopy) {
          const group = readSelection(s.repo, scope, upgrade.id, pack.key);
          expect(receipts[0]!.command).toMatchObject({ scope, selectionCopyId: group.copies[0]!.id });
          expect(crossSeedOffer(s.repo, receipts[0]!.command).key).toBe(releaseOfferFromResult(batch[1]!).key);
        }
      }
      if (variant === "revoked-during-add-recovery") {
        expect([addAttempts, addChecks, scans]).toEqual([1, 1, 0]);
        expect(s.repo.tv.acquisitionDownloads(upgrade.id)).toEqual([]);
        expect(s.repo.tv.acquisition(upgrade.id)!.finished_at).not.toBeNull();
      }
      const noRegistration = variant === "revoked-before-snatch" || variant === "unmatched-layout" || variant === "revoked-during-add-recovery";
      expect(s.fixture.sourceAdds).toBe(sourceAdds + (noRegistration ? 0 : 1));
      const [pick] = s.repo.releaseInbox.releaseFeedPage({ media: "tv", pickedOnly: true, limit: 5 }).items;
      if (noRegistration) expect(pick).toBeUndefined();
      else expect(pick?.actions[0]).toMatchObject({ purpose: "upgrade", status: "picked", href: `/tv/library/${s.request.entryId}` });
      if (noRegistration || variant === "previously-downloaded") {
        expect([pilot.rechecks.length, pilot.resumes.length, pilot.writes.length]).toEqual([0, 0, 0]);
      } else {
        const total = candidateBytes.reduce((sum, file) => sum + file.length, 0);
        const partial = variant === "partial-reuse" || variant === "lost-resume-ack" || variant === "better";
        const uncheckedBytes = variant === "unchecked-content" ? fixturePieceBytes : 0;
        const rejected = variant === "unmatched-content" || variant === "below-half-reuse" || variant === "unchecked-content";
        const verifiedBytes = variant === "unmatched-content" ? 0 : variant === "below-half-reuse" ? singleBytes[1]!.length :
          partial || uncheckedBytes ? singleBytes[0]!.length : total;
        expect(pilot.rechecks).toEqual([expect.objectContaining({ state: "inactive", sizeBytes: total, verifiedBytes, uncheckedBytes })]);
        expect(pilot.staged).toHaveLength(2);
        for (const staged of pilot.staged)
          expect(originals.some(old => old.dev === staged.dev && old.ino === staged.ino)).toBe(false);
        if (rejected) expect(pilot.resumes).toEqual([]);
        if (partial) expect(pilot.resumes).toHaveLength(1);
        for (const resume of pilot.resumes) {
          expect(resume).toMatchObject({ state: "inactive", verifiedBytes, uncheckedBytes: 0 });
          expect(resume.verifiedBytes * 2).toBeGreaterThanOrEqual(total);
        }
        expect(pilot.writes.reduce((sum, write) => sum + write.bytes, 0)).toBe(partial ? candidateBytes[1]!.length : 0);
        if (partial) expect(pilot.writes.every(write => write.index === 1)).toBe(true);
      }
      expect(s.repo.tv.publications()).toEqual([]);
      expect(notificationEvents()).toEqual(originalNotices); // An upgrade does not announce existing availability again.
      const oldRegistrationIds = new Set(oldRegistrations.map(row => row.id));
      expect(s.repo.tv.downloads(s.request.targetId).filter(row => oldRegistrationIds.has(row.id))).toEqual(oldRegistrations);
      for (const old of originals) {
        expect((await fs.stat(old.contentPath)).ino).toBe(old.ino);
        expect(await fs.readFile(old.contentPath)).toEqual(old.bytes);
      }
      const candidate = s.repo.tv.versionSources(s.request.targetId).find(row => row.acquisition.id === upgrade.id)?.version;
      const items = s.db.query(`SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=?
        ORDER BY item_id`).values("tv:" + upgrade.id);
      expect(items).toEqual(s.request.episodeIds.map(id => [`tv:${s.request.targetId}:${id}`]).sort());
      expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
      if (variant === "equivalent" || variant === "better" || variant === "partial-reuse" || variant === "lost-resume-ack" || variant === "crash-after-promotion") {
        expect(candidate).toBeDefined();
        expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual(s.request.episodeIds.map(episode_id => ({ episode_id, version_id: candidate!.id })));
        expect(s.repo.tv.target(s.request.targetId)!.revision).toBe(oldRevision + 1);
        expect(stagedLinks).toHaveLength(2);
        for (const old of originals)
          await expect(fs.lstat(path.join(s.roots.viewRoot, old.relativePath))).rejects.toMatchObject({ code: "ENOENT" });
        const selected = await assertOwnedViews(s);
        expect(selected).toHaveLength(2);
        expect(await Promise.all(selected.map(file => fs.readFile(file.contentPath)))).toEqual(candidateBytes);
        expect(pilot.removed).toBe(false);
        expect(canonicalReads).toBe(2);
      } else {
        expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual(oldSelection);
        expect(s.repo.tv.target(s.request.targetId)!.revision).toBe(oldRevision);
        expect(await assertOwnedViews(s)).toEqual(originals.map(({ relativePath, contentPath }) => expect.objectContaining({ relativePath, contentPath })));
        if (variant === "roster-race" || variant === "revoked-during-plex" || variant === "token-rotated-while-parked") {
          if (variant !== "token-rotated-while-parked") {
            expect(raced).toBe(true);
            expect(canonicalReads).toBe(2); // The live catalog still agrees; the transactional local fence vetoes.
            expect(scans).toBe(2); // Stage scan, then rollback rescan.
          }
          expect(candidate).toBeDefined();
          expect(stagedLinks).toHaveLength(2);
          for (const link of stagedLinks) await expect(fs.lstat(link)).rejects.toMatchObject({ code: "ENOENT" });
          for (const file of candidate!.files) expect((await fs.stat(path.join(s.roots.contentRoot, file.relativePath))).isFile()).toBe(true);
          expect(s.repo.tv.missingEpisodes(s.request.requestId).map(episode => episode.key))
            .toEqual(variant === "roster-race" ? ["tvdb:203"] : []);
        } else {
          expect(candidate).toBeUndefined();
          expect(stagedLinks).toEqual([]);
        }
      }
    } finally { await runtime?.stop(); concurrent?.close(); await s.close(); }
  }, 60_000);
}

test("ordinary TV acquisition resumes the pre-pilot persisted configuration digest", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const settings = s.repo.getSettings();
    const oldTv = { sonarrUrl: "", sonarrApiKey: "", managedRoot: s.root, plexSectionId: "",
      plexViewPath: "/data/views/plex/tv", pollIntervalMinutes: 1, lookbackDays: 7, maxCasesPerSync: 5,
      maximumReleaseBytes: null, pathMappings: [] };
    const legacyHash = createHash("sha256").update(JSON.stringify([
      oldTv, settings.movies.plexUrl, s.fixture.services.client.id,
    ])).digest("hex");
    s.repo.setJsonState(TV_SEASON_PACK_PROMOTION_PILOT, [s.request.targetId]);
    const { acquisition } = queueTvAcquisition(s.repo, s.request.requestId, "recovery", s.request.episodeIds);
    s.fixture.addRelease("legacy-recovery-single", ["tvdb:201"]);
    s.context.execution = {
      key: "legacy-tv-configuration", assertActive() {}, sleep: async () => {},
      async run<T>(name: string, action: () => T | Promise<T>) {
        if (name === "tv:configuration") {
          expect(String(await action())).toBe(legacyHash);
          return legacyHash as T;
        }
        return await action();
      },
    };
    await acquireTv(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
  } finally { await s.close(); }
});

test("explicit multi-season acquisition queues every batch once; a no-match season cannot starve later seasons", async () => {
  const entry = seasonCatalog(4);
  entry.episodes.forEach((ep, i) => { ep.numbering[0]!.season = i < 2 ? 1 : 2; ep.numbering[0]!.episode = i % 2 + 1; });
  const s = await setup(entry.episodes.map(ep => ep.key), entry);
  try {
    s.fixture.addPack("second-season", entry.episodes.slice(2).map(ep => ep.key));
    const queued = queueTvSeasons(s.repo, s.request.requestId);
    expect(queued).toHaveLength(2);
    expect(new Set(queued.map(q => q.acquisition.id)).size).toBe(2);
    expect(queueTvSeasons(s.repo, s.request.requestId).map(q => q.acquisition.id).sort()).toEqual(queued.map(q => q.acquisition.id).sort());
    const decider = s.fixture.services.decider;
    s.fixture.services.decider = entry => {
      const original = decider(entry);
      return { ...original, select: input => input.episodes.some(ep => ep.numbering.some(n => n.season === 1))
        ? Promise.resolve({ offer: null, reason: "No verified matching release for this season" }) : original.select(input) };
    };
    await acquireTv(s.context, s.repo.getJob(queued[0]!.acquisition.job_id!)!, s.fixture.services);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(0);
    s.reopen();
    await acquireTv(s.context, s.repo.getJob(queued[1]!.acquisition.job_id!)!, s.fixture.services);
    expect(s.repo.tv.activeEpisodes(s.request.targetId).map(ep => ep.episode_id).sort()).toEqual(
      s.repo.tv.requestedEpisodes(s.request.requestId).slice(2).map(ep => ep.id).sort());
    expect(s.repo.tv.acquisitions(s.request.targetId)).toHaveLength(2);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toHaveLength(2);
    expect(await assertOwnedViews(s)).toHaveLength(2);
  } finally { await s.close(); }
});

test("season fan-out is transactional and splits large seasons without losing episode intent", async () => {
  const entry = seasonCatalog(130), s = await setup(entry.episodes.map(ep => ep.key), entry);
  try {
    const queued = queueTvSeasons(s.repo, s.request.requestId);
    expect(queued.map(q => JSON.parse(q.acquisition.decision_json!).batchEpisodeIds.length)).toEqual([64,64,2]);
    const scopes = queued.flatMap(q => JSON.parse(q.acquisition.decision_json!).batchEpisodeIds);
    expect(new Set(scopes).size).toBe(130);
    expect(queueTvSeasons(s.repo, s.request.requestId).every(q => q.shared)).toBe(true);
    expect(s.repo.tv.requestedEpisodes(s.request.requestId)).toHaveLength(130);
  } finally { await s.close(); }
});

test("SQLite starts another season while the first download is pending, then verifies both publications", async () => {
  const entry = seasonCatalog(2);
  entry.episodes.forEach((ep,i) => { ep.numbering[0]!.season=i+1; ep.numbering[0]!.episode=1; });
  const s=await setup(entry.episodes.map(ep=>ep.key),entry);
  let runtime: Runtime | undefined;
  try {
    s.fixture.addPack("season-one",[entry.episodes[0]!.key]);
    s.fixture.addPack("season-two",[entry.episodes[1]!.key]);
    const inspect=s.fixture.services.client.inspect;
    s.fixture.services.client.inspect=async ref=>{
      const observed=await inspect(ref);
      return s.fixture.stats.snatches<2 ? {...observed,complete:false,state:"downloading",bytesDone:0} : observed;
    };
    const queued=queueTvSeasons(s.repo,s.request.requestId);
    let searches=0;
    const search=s.fixture.services.search;
    s.fixture.services.search=async(...args)=>{ searches++; return search(...args); };
    runtime=await testWorker(s.context);
    await until(runtime,()=>queued.every(q=>s.repo.getJob(q.acquisition.job_id!)?.status==="succeeded"),
      ()=>JSON.stringify(queued.map(q=>s.repo.getJob(q.acquisition.job_id!))), publicationWaitMs);
    expect(s.fixture.stats.snatches).toBe(2);
    expect(searches).toBe(1); // Siblings share one persisted title-search wave, not one query per season.
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(2);
    expect(s.repo.tv.publications()).toEqual([]);
    expect(await assertOwnedViews(s)).toHaveLength(2);
  } finally { await runtime?.stop(); await s.close(); }
}, publicationTestTimeoutMs);

test("parallel batches wait for a shared large pack and reuse all remaining members without a second download or title search",async()=>{
  const entry=seasonCatalog(130),s=await setup(entry.episodes.map(ep=>ep.key),entry);
  let runtime:Runtime|undefined;
  try{
    s.fixture.addPack("whole-large-season",entry.episodes.map(ep=>ep.key));
    let hasWaited = false;
    const inspect=s.fixture.services.client.inspect;
    s.fixture.services.client.inspect=async ref=>{
      const value=await inspect(ref);
      hasWaited ||= s.repo.tv.acquisitions(s.request.targetId).some(a => JSON.parse(a.decision_json ?? "{}").waitingPack?.episodeCount > 0);
      return !hasWaited ? {...value,complete:false,state:"downloading",bytesDone:0,downloadBytesPerSecond:1}:value;
    };
    let searches=0;const search=s.fixture.services.search;
    s.fixture.services.search=async(...args)=>{searches++;return search(...args);};
    const queued=queueTvSeasons(s.repo,s.request.requestId);
    runtime=await testWorker(s.context);
    await until(runtime,()=>queued.every(q=>s.repo.getJob(q.acquisition.job_id!)?.status==="succeeded"),
      ()=>JSON.stringify(queued.map(q=>s.repo.getJob(q.acquisition.job_id!))), publicationWaitMs);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(130);
    expect(s.fixture.stats.snatches).toBe(1);expect(searches).toBe(1);
    expect(await assertOwnedViews(s)).toHaveLength(130);
    expect(hasWaited).toBe(true);
  }finally{await runtime?.stop();await s.close();}
}, publicationTestTimeoutMs);

test("simultaneous TV batches with stale directory intents register one canonical pack layout", async () => {
  const entry = seasonCatalog(2);
  entry.episodes.forEach((ep, i) => { ep.numbering[0]!.season = i + 1; ep.numbering[0]!.episode = 1; });
  const s = await setup(entry.episodes.map(ep => ep.key), entry);
  try {
    await prepareVideoStorage(s.repo, s.roots.contentRoot);
    s.fixture.services.client.capabilities.canonicalDownloads = true;
    const offer = s.fixture.addPack("shared-racing-pack", entry.episodes.map(ep => ep.key));
    let selections = 0;
    let release!: () => void;
    const bothSelected = new Promise<void>(resolve => { release = resolve; });
    s.fixture.services.decider = () => ({
      select: async () => { if (++selections === 2) release(); await bothSelected; return { offer, reason: "Same pack covers both batches." }; },
      inspect: async () => { throw new Error("Unexpected import"); },
    });
    const locations: DownloadLocation[] = [];
    const add = s.fixture.services.client.ensureAdded;
    s.fixture.services.client.ensureAdded = async input => {
      locations.push(input.location);
      if (locations.length > 1 && JSON.stringify(locations[0]) !== JSON.stringify(input.location))
        throw new Error("Existing torrent uses another layout");
      await Bun.sleep(20); // Let the sibling save its different early directory intent.
      return add(input);
    };
    const inspect = s.fixture.services.client.inspect;
    let observations = 0;
    s.fixture.services.client.inspect = async ref => {
      if (++observations === 2) return inspect(ref); // The follower checks the owned pack before polling.
      throw new Error("Fixture stop after registration");
    };
    const queued = queueTvSeasons(s.repo, s.request.requestId);
    const results = await Promise.allSettled(queued.map(q => acquireTv(s.context, s.repo.getJob(q.acquisition.job_id!)!, s.fixture.services)));
    expect(results.every(r => r.status === "rejected" && r.reason.message === "Fixture stop after registration")).toBe(true);
    expect(locations).toHaveLength(2);
    expect(locations[1]).toEqual(locations[0]);
    expect(s.fixture.stats.snatches).toBe(1);
    const downloads = queued.map(q => s.repo.tv.acquisitionDownloads(q.acquisition.id));
    expect(downloads.map(rows => rows.length)).toEqual([1, 1]);
    expect(downloads[0]![0]!.id).toBe(downloads[1]![0]!.id);
    const source = path.join(s.root, "downloads", locations[0]!.relativePath);
    const plan = (await readCanonicalDownload(s.roots.contentRoot, source))!;
    expect(plan.files).toHaveLength(2);
    for (const file of plan.files) expect((await fs.lstat(path.join(source, file.path))).isSymbolicLink()).toBe(true);
    expect(await fs.readdir(path.join(s.root, "downloads"))).toEqual([locations[0]!.relativePath]);
  } finally { await s.close(); }
});

test("SQLite keeps one writer when two batches share a canonical pack across restart", async () => {
  const entry = seasonCatalog(2);
  entry.episodes.forEach((ep,i) => { ep.numbering[0]!.season = i + 1; });
  const s = await setup(entry.episodes.map(ep => ep.key),entry);
  try {
    const {client} = s.fixture.services;
    client.capabilities.canonicalDownloads = true;
    s.fixture.addPack("one-writer",entry.episodes.map(ep => ep.key));
    let state: TorrentSnapshot["state"] = "checking";
    let starts = 0, seals = 0, sealedReads = 0;
    const inspect = client.inspect;
    client.inspect = async ref => {
      const seen = await inspect(ref);
      if (state !== "seeding") return {...seen,complete:false,state,bytesDone:0};
      if (seals) sealedReads++;
      return {...seen,seedOnly:seals > 0};
    };
    client.resumeWhenStable = undefined;
    client.resume = async () => { starts++; };
    client.sealDownload = async () => { seals++; };
    const jobs = queueTvSeasons(s.repo,s.request.requestId).map(q => q.acquisition.job_id!);
    const runs = jobs.map(job => s.repo.getJobExecution(job)!.run_id);
    const tick = () => operationDispatcher(s.context)();
    for (let i=0; i<4; i++) await tick();
    for (const run of runs) expect(s.repo.operations.get(run)).toMatchObject({status:"waiting",stage:"observe-transfer"});
    expect(s.fixture.stats.snatches).toBe(1);
    s.reopen();
    const wake = async (i:number) => { s.repo.operations.wake(runs[i]!); await tick(); };
    state = "inactive";
    await wake(1);
    expect(starts).toBe(0);
    expect(s.repo.operations.get(runs[1]!)).toMatchObject({status:"waiting",stage:"observe-transfer"});
    await wake(0);
    expect(starts).toBe(1);
    state = "seeding";
    await wake(1);
    expect(seals).toBe(0);
    expect(s.repo.operations.get(runs[1]!)).toMatchObject({status:"waiting",stage:"observe-transfer"});
    await wake(0);
    expect(seals).toBe(1);
    for (let i=0; i<10 && jobs.some(id => s.repo.getJobStatus(id)==="queued"); i++) {
      s.repo.operations.signalTransfers();
      await tick();
    }
    expect(jobs.map(id => s.repo.getJobStatus(id))).toEqual(["succeeded","succeeded"]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(2);
    expect(seals).toBe(1);
    expect(sealedReads).toBeGreaterThan(0);
    expect(s.fixture.stats.quiesces).toBe(0);
  } finally { await s.close(); }
});

test.each(["complete","stalled","withdrawn","removed","cancel-during-match"] as const)("SQLite waits on an existing pack across restart: %s", async outcome => {
  const entry = seasonCatalog(2);
  entry.episodes.forEach((ep,i) => { ep.numbering[0]!.season = i + 1; });
  const s = await setup(entry.episodes.map(ep => ep.key),entry);
  try {
    const [first,second] = queueTvSeasons(s.repo,s.request.requestId);
    const {services} = s.fixture;
    const offer = s.fixture.addPack("in-flight",entry.episodes.map(ep => ep.key));
    const bytes = await services.fetchMetainfo(offer);
    const location = {rootId:"tv",relativePath:"owned-sibling"};
    const ref = await services.client.ensureAdded({metainfo:bytes,location});
    const id = s.repo.tv.bindDownload(first!.acquisition.id,ref,location,offer.key);
    s.repo.tv.recordPackEvidence(id,{ref,location,title:offer.title,offerKey:offer.key,
      provider:offer.provider,manifest:inspectMetainfo(bytes)});
    const owner = s.repo.operations.claim("tv_acquire",{leaseMs:30000,concurrency:1})!;
    s.repo.operations.advance(owner,() => ({to:"waiting",stage:"wait-provider",deadline:Date.now()+60_000}));
    const job = second!.acquisition.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    const fallback = s.fixture.addPack("alternative",[entry.episodes[1]!.key]);
    let searches = 0, matches = 0, resumed = false;
    const decider = services.decider;
    services.decider = current => {
      const original = decider(current);
      return {...original,matchPack:async input => {
        matches++;
        if (outcome === "cancel-during-match") s.repo.markJobCancelled(first!.acquisition.job_id!);
        return original.matchPack!(input);
      }};
    };
    services.search = async (_entry,_query,episodes) => {
      searches++;
      return {offers:episodes?.length ? [fallback] : [],warnings:[]};
    };
    const inspect = services.client.inspect;
    services.client.inspect = async current => {
      const seen = await inspect(current);
      if (current.nativeId !== ref.nativeId || (resumed && outcome === "complete")) return seen;
      if (resumed && outcome === "removed") throw new TorrentNotFoundError();
      return {...seen,complete:false,state:"downloading",bytesDone:0,downloadBytesPerSecond:0,
        observedAt:new Date(1_800_000_000_000 + (resumed ? 2000 : 0)).toISOString()};
    };
    const tick = () => operationDispatcher(s.context)();
    await tick();
    await tick();
    const linked = s.repo.tv.acquisitionDownloads(second!.acquisition.id).map(d => d.id);
    if (outcome === "cancel-during-match") {
      expect(linked).not.toContain(id);
    } else {
      expect(s.repo.operations.get(run)).toMatchObject({stage:"observe-transfer",status:"waiting"});
      expect(searches).toBe(1);
      expect(s.fixture.stats.snatches).toBe(1);
      expect(linked).toEqual([id]);
    }
    s.reopen();
    resumed = true;
    if (outcome === "withdrawn") withdrawTvRequest(s.repo,s.request.requestId);
    for (let i=0; i<8 && s.repo.getJobStatus(job)==="queued"; i++) {
      s.repo.operations.signalTransfers("torrent:" + ref.nativeId);
      await tick();
    }
    expect(s.repo.getJobStatus(job)).toBe(outcome === "withdrawn" ? "cancelled" : "succeeded");
    const needsFallback = ["stalled","removed","cancel-during-match"].includes(outcome);
    expect(searches).toBe(needsFallback ? 2 : 1);
    expect(matches).toBe(1);
    expect(s.fixture.stats.snatches).toBe(needsFallback ? 2 : 1);
    expect(s.fixture.stats.quiesces).toBe(0);
    expect(s.repo.tv.activeEpisodes(s.request.targetId).map(ep => ep.episode_id))
      .toEqual(outcome === "withdrawn" ? [] : [s.request.episodeIds[1]!]);
  } finally { await s.close(); }
});

test.each(["unrelated", "stalled", "stops", "matching"] as const)("sibling pack wait and scoped fallback: %s", async (kind) => {
  const entry = seasonCatalog(2);
  entry.episodes.forEach((ep, i) => { ep.numbering[0]!.season = i + 1; });
  const s = await setup(entry.episodes.map(ep => ep.key), entry);
  try {
    const [first, second] = queueTvSeasons(s.repo, s.request.requestId);
    const siblingOffer = s.fixture.addPack("owned-sibling", [entry.episodes[kind === "unrelated" ? 0 : 1]!.key]);
    const bytes = await s.fixture.services.fetchMetainfo(siblingOffer);
    const location = { rootId: "tv", relativePath: "owned-sibling" };
    const ref = await s.fixture.services.client.ensureAdded({ metainfo: bytes, location });
    const id = s.repo.tv.bindDownload(first!.acquisition.id, ref, location, siblingOffer.key);
    s.repo.tv.recordPackEvidence(id, { ref, location, title: siblingOffer.title, offerKey: siblingOffer.key,
      provider: siblingOffer.provider, manifest: inspectMetainfo(bytes) });
    const sleeps: string[] = [];
    let pending: { title: string; episodeCount: number } | undefined;
    const inspect = s.fixture.services.client.inspect;
    s.fixture.services.client.inspect = async current => {
      const seen = await inspect(current);
      if (current.nativeId !== ref.nativeId || (kind === "matching" && sleeps.length)) return seen;
      return { ...seen, complete: false, bytesDone: 0, state: "downloading",
        observedAt: new Date(1_800_000_000_000 + sleeps.length * 1000).toISOString(),
        downloadBytesPerSecond: kind === "stalled" || (kind === "stops" && sleeps.length) ? 0 : 100 };
    };
    const fallback = s.fixture.addPack("scoped-alternative", [entry.episodes[1]!.key]);
    const queries: string[][] = [];
    s.fixture.services.search = async (_entry, _query, episodes) => {
      queries.push(episodes?.map(episode => episode.key) ?? []);
      return { offers: episodes?.length ? [fallback] : [], warnings: [] };
    };
    await acquireTv({ ...s.context, execution: { key: "fixture", assertActive() {}, run: async (_name, fn) => fn(),
      sleep: async name => {
        sleeps.push(name);
        pending = JSON.parse(s.repo.tv.acquisition(second!.acquisition.id)!.decision_json!).waitingPack;
      } } }, s.repo.getJob(second!.acquisition.job_id!)!, s.fixture.services);
    expect(queries).toEqual(kind === "matching" ? [[]] : [[], [entry.episodes[1]!.key]]);
    expect(s.fixture.stats.snatches).toBe(kind === "matching" ? 1 : 2);
    const waited = kind !== "unrelated";
    // The fixture advances one second per observation. One idle sample isn't a 1.5s stall.
    expect(sleeps.filter(name => name.includes("pack"))).toHaveLength(kind === "matching" ? 1 : waited ? 2 : 0);
    expect(pending).toEqual(waited ? { title: siblingOffer.title, episodeCount: 1 } : undefined);
    expect(s.repo.tv.activeEpisodes(s.request.targetId).map(episode => episode.episode_id)).toEqual([s.request.episodeIds[1]!]);
  } finally { await s.close(); }
});

test.each(["resume","tamper"] as const)("TV uses only reviewed fallback downloads after a restart: %s", async scenario => {
  const s = await setup(["tvdb:201"]);
  try {
    const bad = s.fixture.addRelease("bad",["tvdb:201"],{invalid:true});
    const copy = s.fixture.addRelease("cross-seed-only",["tvdb:201"]);
    const good = s.fixture.addRelease("second",["tvdb:201"]);
    const {services} = s.fixture;
    const decider = services.decider;
    services.decider = entry => ({...decider(entry),select:async () => ({
      offer:bad,reason:"First",matchingOffers:[copy],alternatives:[{offer:good,review:{reason:"Second"}}],
    })});
    const job = s.enqueue().job_id!;
    expect(await operationDispatcher(s.context)()).toBe(true);
    s.reopen();
    services.search = async () => { throw new Error("Repeated search"); };
    services.decider = entry => ({...decider(entry),select:async () => { throw new Error("Repeated selection"); }});
    const tick = operationDispatcher(s.context);
    if (scenario === "tamper") expect(s.db.query(`UPDATE app_state SET value_json=json_set(value_json,
      '$.attempts[1].offer.url','https://changed.invalid/') WHERE key GLOB 'acquisition:ranking:*'`).run().changes).toBe(1);
    const finish = async () => {
      for (let i=0; i<10 && s.repo.getJobStatus(job)==="queued"; i++) {
        s.repo.operations.signalTransfers();
        await tick();
      }
    };
    if (scenario === "tamper") {
      await expect(finish()).rejects.toThrow("Mismatched selection checkpoint");
      expect(s.fixture.stats.snatches).toBe(1);
      return;
    }
    await finish();
    expect(s.repo.getJobStatus(job)).toBe("succeeded");
    expect(s.fixture.inspections.map(i => i.key)).toEqual([bad.key,good.key]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
    expect(s.fixture.stats.snatches).toBe(2);
  } finally { await s.close(); }
});

test("a rejected TV torrent remains eligible for a different episode range and is not downloaded twice", async () => {
  const entry = seasonCatalog(2);
  entry.episodes.forEach((ep, i) => { ep.numbering[0]!.season = i + 1; });
  const s = await setup(entry.episodes.map(ep => ep.key), entry);
  try {
    const offer = s.fixture.addPack("different-season", [entry.episodes[1]!.key]);
    const decider = s.fixture.services.decider;
    s.fixture.services.decider = current => ({ ...decider(current), select: async input => ({
      offer: input.excludedOfferKeys?.includes(offer.key) ? null : offer,
      reason: "Fixture simulates selecting a misleading release",
    }) });
    const [first, second] = queueTvSeasons(s.repo, s.request.requestId);
    await acquireTv(s.context, s.repo.getJob(first!.acquisition.job_id!)!, s.fixture.services);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
    expect(s.repo.tv.episodeRejections(s.request.targetId, [s.request.episodeIds[0]!])).toEqual([{ offer_key: offer.key, native_id: offer.infoHash! }]);
    expect(s.repo.tv.episodeRejections(s.request.targetId, [s.request.episodeIds[1]!])).toEqual([]);
    s.reopen();
    await acquireTv(s.context, s.repo.getJob(second!.acquisition.job_id!)!, s.fixture.services);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.repo.tv.activeEpisodes(s.request.targetId).map(episode => episode.episode_id)).toEqual([s.request.episodeIds[1]!]);
  } finally { await s.close(); }
});

test("lost TV snatch checkpoint reconciles a sibling registration instead of replaying its stale directory", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const offer = s.fixture.addPack("already-registered", ["tvdb:201"]);
    const metadata = inspectMetainfo(s.fixture.packs.get(offer.infoHash!)!.metainfo);
    const acquisition = s.enqueue(), job = s.repo.getJob(acquisition.job_id!)!;
    const intendedLocation = { rootId: "tv", relativePath: "stale-early-intent" };
    const effectiveLocation = { rootId: "tv", relativePath: "sibling-winner" };
    const saved = new Map<string, unknown>();
    const context: WorkerContext = { ...s.context, execution: {
      key: "lost-snatch-fixture", assertActive() {}, sleep: async () => {},
      async run<T>(name: string, handler: () => T | Promise<T>): Promise<T> {
        if (saved.has(name)) return saved.get(name) as T;
        if (name === "tv:attempt:0:snatch") {
          // Another execution bound the same hash after this execution saved its intent.
          await fs.mkdir(path.join(s.root, "downloads", effectiveLocation.relativePath), { recursive: true });
          await s.fixture.services.client.ensureAdded({ metainfo: metadataBytes, location: effectiveLocation });
          s.repo.tv.bindDownload(acquisition.id, { clientId: s.fixture.services.client.id, nativeId: metadata.infoHash }, effectiveLocation, offer.key);
        }
        const value = name === "tv:attempt:0:download-intent" ? { location: intendedLocation, canonicalDownload: true } : await handler();
        saved.set(name, value); return value as T;
      },
    } };
    const metadataBytes = s.fixture.packs.get(offer.infoHash!)!.metainfo;
    await acquireTv(context, job, s.fixture.services);
    expect(saved.get("tv:attempt:0:snatch")).toMatchObject({ location: effectiveLocation });
    expect(await fs.stat(path.join(s.root, "downloads", intendedLocation.relativePath)).catch(() => null)).toBeNull();
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(1);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(await readCanonicalDownload(s.roots.contentRoot, path.join(s.root, "downloads", effectiveLocation.relativePath))).toBeNull();
  } finally { await s.close(); }
});

test("large-series execution is bounded by season without truncating durable requested coverage", async () => {
  const entry = seasonCatalog(130);
  for (const [index, episode] of entry.episodes.entries()) {
    episode.numbering[0]!.season = index < 65 ? 2 : 3;
    episode.numbering[0]!.episode = index % 65 + 1;
  }
  const s = await setup(entry.episodes.map(ep => ep.key), entry);
  try {
    const primary = s.fixture.addPack("large-series", entry.episodes.map(ep => ep.key));
    const copy = { ...primary, key: "same-pack-other-tracker", provider: "Other" };
    const decider = s.fixture.services.decider;
    s.fixture.services.decider = entry => {
      const original = decider(entry);
      return { ...original, select: async input => ({ ...await original.select(input), matchingOffers: [copy] }) };
    };
    const batches = queueTvSeasons(s.repo, s.request.requestId);
    expect(batches.map(({ acquisition }) => JSON.parse(acquisition.decision_json!).batchEpisodeIds)).toEqual([
      s.request.episodeIds.slice(0, 64), s.request.episodeIds.slice(64, 65),
      s.request.episodeIds.slice(65, 129), s.request.episodeIds.slice(129),
    ]);
    for (const publishedCount of [64, 65, 129, 130]) {
      const next = s.repo.tv.acquisitions(s.request.targetId).filter(a => !a.finished_at).at(-1)!;
      await acquireTv(s.context, s.repo.getJob(next.job_id!)!, s.fixture.services);
      expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(publishedCount);
      const receipts = s.repo.crossSeed.receipts();
      expect(receipts).toHaveLength(1);
      expect(crossSeedOffer(s.repo, receipts[0]!.command).key).toBe(copy.key);
    }
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toHaveLength(0);
    expect(s.repo.tv.requestedEpisodes(s.request.requestId)).toHaveLength(130);
    expect(s.fixture.selections).toHaveLength(1);
    expect(s.fixture.selections[0]!.ids).toHaveLength(64);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.fixture.inspections.every(call => call.ids.length <= 64)).toBe(true);
    expect(await assertOwnedViews(s)).toHaveLength(130);
    expect(tvAcquisitionBatch([])).toEqual([]);
    const all = s.repo.tv.requestedEpisodes(s.request.requestId);
    expect(tvAcquisitionBatch([...all].reverse()).map(ep => ep.id)).toEqual(all.slice(0, 64).map(ep => ep.id));
  } finally { await s.close(); }
}, 20_000);

test("canonical loss invalidates only its exact TV file coverage and reimports a retained pack without replacing surviving episodes", async () => {
  const entry = seasonCatalog(3), s = await setup(entry.episodes.map(ep => ep.key), entry);
  let runtime: Runtime | undefined;
  try {
    const key = { namespace: "tv-target" as const, id: String(s.request.targetId) };
    s.repo.retention.request(key, { expectedRevision: 0, reason: "Explicit recovery test demand" });
    s.fixture.addPack("loss-season", entry.episodes.map(ep => ep.key));
    const first = s.enqueue();
    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJob(first.job_id!)?.status === "succeeded", () => "Initial TV publication");
    const version = s.repo.tv.versionSources(s.request.targetId)[0]!.version, missing = version.files[1]!;
    const survivor = path.join(s.roots.contentRoot, version.files[0]!.relativePath), before = await fs.stat(survivor);
    await fs.unlink(path.join(s.roots.contentRoot, missing.relativePath));
    const recovery = new RecoveryService(s.repo), resource = recovery.preview({ targets: [key] }).resources[0]!;
    expect(resource.action, JSON.stringify(resource.reasons)).toBe("queue-acquisition");
    const result = recovery.recover({ operationId: randomUUID(), targets: [{ key, expectedRevision: resource.revision, action: "queue-acquisition" }] });
    expect(result.results[0]!.status).toBe("queued");
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(2);
    expect(s.repo.tv.missingEpisodes(s.request.requestId).map(ep => ep.id)).toEqual(missing.episodeIds);
    expect(JSON.parse(s.repo.tv.acquisitions(s.request.targetId)[0]!.decision_json!).batchEpisodeIds).toEqual(missing.episodeIds);
    await until(runtime, () => result.results[0]!.jobIds.every(id => s.repo.getJob(id)?.status === "succeeded"), () => "TV loss recovery");
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(3);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toHaveLength(0);
    const after = await fs.stat(survivor);
    expect([after.ino, after.mtimeMs]).toEqual([before.ino, before.mtimeMs]);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.fixture.stats.searches).toBe(1);
    await assertOwnedViews(s);
    expect(() => s.repo.tv.stagePublication(s.request.targetId, version.id)).toThrow("confirmed missing");
    expect(s.db.query(`SELECT count(*),count(DISTINCT version_id) FROM lifecycle_publications
      WHERE status='active' AND item_id GLOB 'tv:*'`).values()).toEqual([[3,2]]);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { await runtime?.stop(); await s.close(); }
});

test("a successful season pack among failed sibling bindings supplies all newly approved aired episodes without another search or snatch", async () => {
  const input = seasonCatalog(53, true), keys = input.episodes.map((episode) => episode.key);
  const s = await setup([keys[0]!], input);
  try {
    s.fixture.addRelease("wrong-pack", [keys[0]!], { invalid: true });
    s.fixture.addRelease("stalled-pack", [keys[0]!], { stalled: true });
    const offer = s.fixture.addPack("complete-season", keys);
    await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    const first = s.repo.tv.versionSources(s.request.targetId)[0]!.version;
    const source = tvSourceSchema.parse((first.facts as { source: unknown }).source);
    expect(source.ref.nativeId).toBe(offer.infoHash!);
    expect(source.manifest.files).toHaveLength(53);
    expect(JSON.stringify(source)).not.toContain("private-passkey");
    const original = (await assertOwnedViews(s))[0]!;
    const counters = { searches: s.fixture.stats.searches, snatches: s.fixture.stats.snatches, adds: s.fixture.sourceAdds, resumes: s.fixture.resumes };
    expect(counters.snatches).toBe(3);
    extendRequest(s, keys);
    s.fixture.inspectedHashes.length = 0;
    await acquireTv(s.context, s.repo.getJob(s.enqueue("recovery").job_id!)!, s.fixture.services);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(52);
    expect(s.repo.tv.missingEpisodes(s.request.requestId).map((episode) => episode.key)).toEqual([keys[52]!]);
    expect(s.fixture.inspections.at(-1)!.ids).toHaveLength(51);
    expect(s.fixture.inspectedHashes.every((hash) => hash === offer.infoHash)).toBe(true);
    expect({ searches: s.fixture.stats.searches, snatches: s.fixture.stats.snatches, adds: s.fixture.sourceAdds, resumes: s.fixture.resumes }).toEqual(counters);
    const views = await assertOwnedViews(s);
    expect(views.find((view) => view.relativePath === original.relativePath)?.contentPath).toBe(original.contentPath);
    expect(s.repo.tv.versionSources(s.request.targetId)).toHaveLength(2);
  } finally { await s.close(); }
});

test("nine fully accounted single-file sources do not cause probe or agent passes when episode ten is missing", async () => {
  const input = seasonCatalog(10), keys = input.episodes.map((episode) => episode.key);
  const s = await setup([keys[0]!], input);
  try {
    for (let index = 0; index < 9; index++) {
      extendRequest(s, keys.slice(0, index + 1));
      s.fixture.addRelease(`single-${index}`, [keys[index]!]);
      await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    }
    const before = { probes: s.fixture.stats.probes, inspections: s.fixture.inspections.length };
    extendRequest(s, keys);
    s.fixture.addRelease("single-ten", [keys[9]!]);
    s.fixture.inspectedHashes.length = 0;
    await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    expect(s.fixture.stats.probes - before.probes).toBe(1);
    expect(s.fixture.inspections.length - before.inspections).toBe(1);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
    expect(s.repo.tv.events(s.request.targetId).some((event) => event.message.includes("Skipped 9 verified source(s)"))).toBe(true);
    expect(new Set(s.fixture.inspectedHashes)).toHaveLength(1);
  } finally { await s.close(); }
});

test("a confirmed missing retained pack permits a fresh download", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    s.fixture.addPack("retained", ["tvdb:201", "tvdb:202"]);
    await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    extendRequest(s, ["tvdb:201", "tvdb:202"]);
    s.fixture.addRelease("fresh-second", ["tvdb:202"]);
    const client = s.fixture.services.client;
    const inspect = client.inspect.bind(client);
    const missing = s.fixture.inspectedHashes.at(-1)!;
    client.inspect = async ref => {
      if (ref.nativeId === missing) throw new TorrentNotFoundError();
      return inspect(ref);
    };
    await acquireTv(s.context, s.repo.getJob(s.enqueue("recovery").job_id!)!, s.fixture.services);
    expect(s.fixture.sourceAdds).toBe(2);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
  } finally { await s.close(); }
});

test("a client outage reading a retained pack is not evidence to download another release", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    s.fixture.addPack("retained", ["tvdb:201", "tvdb:202"]);
    await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    extendRequest(s, ["tvdb:201", "tvdb:202"]);
    s.fixture.addRelease("fresh-second", ["tvdb:202"]);
    const job = s.repo.getJob(s.enqueue("recovery").job_id!)!;
    const client = s.fixture.services.client;
    const files = client.files.bind(client);
    client.files = async () => { throw new Error("temporary client outage"); };
    await expect(acquireTv(s.context, job, s.fixture.services)).rejects.toThrow("temporary client outage");
    expect(s.fixture.sourceAdds).toBe(1);
    client.files = files;
    await acquireTv(s.context, job, s.fixture.services);
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
  } finally { await s.close(); }
});

test.each(["probe:1", "adopt:1"])("a replaced pack source cannot replay cached %s evidence and falls back without replacing active links", async (checkpoint) => {
  const s = await setup(["tvdb:201"]);
  try {
    const offer = s.fixture.addPack("changed-pack", ["tvdb:201", "tvdb:202"]);
    await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    const original = (await assertOwnedViews(s))[0]!;
    extendRequest(s, ["tvdb:201", "tvdb:202"]);
    const recovery = s.enqueue("recovery"), job = s.repo.getJob(recovery.job_id!)!;
    const saved = new Map<string, unknown>(); let crash = true;
    const execution: NonNullable<WorkerContext["execution"]> = { key: "source-replay", assertActive() {}, sleep: async () => {},
      run: async <T>(name: string, action: () => T | Promise<T>) => {
        if (saved.has(name)) return saved.get(name) as T;
        const value = await action(); saved.set(name, value);
        if (crash && name === `tv:reuse:0:${checkpoint}`) { crash = false; throw new Error("fixture stopped after receipt"); }
        return value;
      } };
    await expect(acquireTv({ ...s.context, execution }, job, s.fixture.services)).rejects.toThrow("fixture stopped after receipt");
    expect(saved.has("tv:reuse:0:source-evidence")).toBe(true);
    const files = await s.fixture.services.client.files({ clientId: s.fixture.services.client.id, nativeId: offer.infoHash! });
    const changed = files[1]!.path, bytes = await fs.readFile(changed);
    await fs.writeFile(changed, Buffer.alloc(bytes.length, "x"));
    s.fixture.addRelease("fresh-second", ["tvdb:202"]);
    await acquireTv({ ...s.context, execution }, job, s.fixture.services);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
    const views = await assertOwnedViews(s);
    expect(views.find((view) => view.relativePath === original.relativePath)?.contentPath).toBe(original.contentPath);
    expect((await fs.readFile(views.find((view) => view.contentPath !== original.contentPath)!.contentPath, "utf8"))).toContain("fresh-second");
    expect(s.fixture.sourceAdds).toBe(2);
    expect(s.repo.tv.versionSources(s.request.targetId)).toHaveLength(2);
    expect(s.repo.tv.events(s.request.targetId).some((event) => event.message.includes("no longer safely reusable"))).toBe(true);
  } finally { await s.close(); }
});

test("a failed operation retries delayed Plex without regenerating its plan, then season recovery proves the exact legacy pack", async () => {
  const s = await setup(["tvdb:201"]);
  let runtime: Runtime | undefined;
  try {
    const offer = s.fixture.addPack("legacy-season", ["tvdb:201", "tvdb:202"]);
    const decider = s.fixture.services.decider;
    let explanations = 0;
    s.fixture.services.decider = (entry) => ({ ...decider(entry), inspect: async (input) => {
      const plan = await decider(entry).inspect(input);
      return { ...plan, reason: `Nondeterministic explanation ${++explanations}` };
    } });
    s.fixture.setPlexVerified(false);
    const initial = s.enqueue();
    const inspect = s.fixture.services.client.inspect; let crash = true;
    s.fixture.services.client.inspect = async (ref) => { if (crash) { crash = false; throw new Error("legacy interruption after snatch"); } return inspect(ref); };
    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJob(initial.job_id!)?.status === "failed", () => "waiting for legacy interruption");
    await runtime.stop(); runtime = undefined;
    const runId = s.repo.getJobExecution(initial.job_id!)!.run_id;
    extendRequest(s, ["tvdb:201", "tvdb:202"]);
    s.fixture.clearOffers();
    s.repo.retryJob(initial.job_id!);
    runtime = await testWorker(s.context);
    await runtime.reconcile();
    await until(runtime, () => s.repo.getJob(initial.job_id!)?.status === "failed", () => "waiting for legacy delayed Plex");
    expect(s.repo.getJob(initial.job_id!)?.error).toBe("publication-failed");
    expect(explanations).toBe(1);
    const recordedVersion = s.repo.tv.publications()[0]!.version_id;
    await runtime.stop(); runtime = undefined;
    s.fixture.setPlexVerified(true);
    s.repo.retryJob(initial.job_id!);
    runtime = await testWorker(s.context);
    await runtime.reconcile();
    await until(runtime, () => s.repo.getJobStatus(initial.job_id!) === "succeeded", () => "waiting for recorded-version replay");
    const missing = s.repo.tv.missingEpisodes(s.request.requestId);
    expect(missing.map(ep => ep.key)).toEqual(["tvdb:202"]);
    const recovery = queueTvSeasons(s.repo, s.request.requestId, "recovery");
    expect(recovery).toHaveLength(1);
    expect(JSON.parse(recovery[0]!.acquisition.decision_json!).batchEpisodeIds).toEqual([missing[0]!.id]);
    await until(runtime, () => {
      const failed = s.repo.tv.acquisitions(s.request.targetId).find((row) => row.job_id && s.repo.getJob(row.job_id)?.status === "failed");
      if (failed) throw new Error(`Legacy recovery failed: ${s.repo.getJob(failed.job_id!)?.error}`);
      return s.repo.tv.missingEpisodes(s.request.requestId).length === 0 && s.repo.tv.acquisitions(s.request.targetId).every((row) => !!row.finished_at);
    }, () => "waiting for legacy pack continuation");
    const versions = s.repo.tv.versionSources(s.request.targetId);
    expect(versions).toHaveLength(2);
    expect(versions[1]!.version.id).toBe(recordedVersion);
    expect(explanations).toBe(2); // One initial inspection, one for the new missing episode; none for recorded-version replay.
    expect(versions[1]!.version.facts).toHaveProperty("source");
    expect(tvSourceSchema.parse((versions[0]!.version.facts as { source: unknown }).source).ref.nativeId).toBe(offer.infoHash!);
    expect(s.repo.operations.get(runId)?.status).toBe("done");
    expect(s.fixture.stats.searches).toBe(1);
    expect(s.fixture.sourceAdds).toBe(1);
    await assertOwnedViews(s);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test.each(["before-adopt","after-adopt"])("a SQLite inspection cannot authorize replaced bytes after interruption %s", async checkpoint => {
  const s = await setup(["tvdb:201"]);
  try {
    const offer = s.fixture.addRelease(checkpoint,["tvdb:201"]);
    const job = s.enqueue().job_id!;
    const run = async (interrupt:boolean) => {
      const tick = operationDispatcher(s.context,{
        afterBatch:async phase => {
          if (interrupt && checkpoint === "before-adopt" && phase === "probes")
            throw new Error("Interrupted before adoption");
        },
      });
      for (let i=0; i<10 && s.repo.getJobStatus(job)==="queued"; i++) {
        s.repo.operations.signalTransfers();
        await tick();
      }
    };
    if (checkpoint === "after-adopt") {
      s.db.exec(`CREATE TEMP TRIGGER interrupt_version BEFORE INSERT ON lifecycle_versions
        BEGIN SELECT RAISE(ABORT,'Interrupted after adoption'); END`);
    }
    await expect(run(true)).rejects.toThrow("Interrupted");
    const client = s.fixture.services.client;
    const source = (await client.files({clientId:client.id,nativeId:offer.infoHash!}))[0]!.path;
    const oldBytes = await fs.readFile(source);
    await fs.rename(source,source + ".old");
    await fs.writeFile(source,Buffer.alloc(oldBytes.length,88));
    s.reopen();
    s.repo.retryJob(job);
    await expect(run(false)).rejects.toThrow("changed");
    expect(await fs.readFile(source + ".old")).toEqual(oldBytes);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
    expect(s.repo.tv.versionSources(s.request.targetId)).toEqual([]);
    expect(s.fixture.sourceAdds).toBe(1);
  } finally { await s.close(); }
});

test.each(["replaced-copies", "missing-receipt"])("recorded publication requires intact source evidence: %s", async (failure) => {
  const s = await setup(["tvdb:201"]);
  let runtime: Runtime | undefined;
  try {
    const offer = s.fixture.addPack(`legacy-proof-${failure}`, ["tvdb:201", "tvdb:202"]);
    s.fixture.setPlexVerified(false);
    const initial = s.enqueue();
    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJobStatus(initial.job_id!) === "failed", () => "staging publication");
    expect(s.repo.getJob(initial.job_id!)?.error).toBe("publication-failed");
    const staged = s.repo.tv.publications()[0]!, version = s.repo.tv.version(staged.version_id)!;
    const runId = s.repo.getJobExecution(initial.job_id!)!.run_id;
    await runtime.stop(); runtime = undefined;
    const counters = { probes: s.fixture.stats.probes, inspections: s.fixture.inspections.length, adds: s.fixture.sourceAdds };
    if (failure === "replaced-copies") {
      const source = (await s.fixture.services.client.files({ clientId: s.fixture.services.client.id, nativeId: offer.infoHash! }))[0]!.path;
      const replacement = Buffer.alloc((await fs.stat(source)).size, "x");
      await fs.writeFile(source, replacement);
      const canonical = path.join(s.roots.contentRoot, version.files[0]!.relativePath);
      await fs.chmod(canonical, 0o600);
      await fs.writeFile(canonical, replacement);
      await fs.chmod(canonical, 0o444);
    } else {
      s.db.query("UPDATE tv_version_keys SET facts_json=json_remove(facts_json,'$.source') WHERE id=?").run(version.id);
    }
    s.fixture.setPlexVerified(true);
    s.repo.retryJob(initial.job_id!);
    runtime = await testWorker(s.context);
    await runtime.reconcile();
    await until(runtime, () => s.repo.getJob(initial.job_id!)?.status === "failed", () => "waiting for publication evidence rejection");
    expect(s.repo.getJob(initial.job_id!)?.error).toBe("publication-failed");
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
    expect(s.repo.tv.publications()).toEqual([staged]);
    expect({ probes: s.fixture.stats.probes, inspections: s.fixture.inspections.length, adds: s.fixture.sourceAdds }).toEqual(counters);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test.each([false, true])("SQLite restart publishes a recorded reused pack without extra work, tracker error=%s", async (trackerError) => {
  const s = await setup(["tvdb:201"]);
  let runtime: Runtime | undefined;
  try {
    s.fixture.addPack("replayed-season", ["tvdb:201", "tvdb:202"]);
    const initial = s.enqueue();
    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJob(initial.job_id!)?.status === "succeeded", () => "waiting for first episode");
    const original = (await assertOwnedViews(s))[0]!;
    extendRequest(s, ["tvdb:201", "tvdb:202"]);
    s.fixture.setPlexVerified(false);
    const recovery = s.enqueue("recovery");
    await until(runtime, () => s.repo.getJob(recovery.job_id!)?.status === "failed", () => "waiting for staged reused version");
    const staged = s.repo.tv.publications()[0]!;
    const before = { searches: s.fixture.stats.searches, probes: s.fixture.stats.probes, adds: s.fixture.sourceAdds, versions: s.repo.tv.versionSources(s.request.targetId).length };
    expect((s.repo.tv.version(staged.version_id)!.facts as { attemptKey: string }).attemptKey).toBe("tv:reuse:0");
    await runtime.stop(); runtime = undefined;
    s.reopen(); s.fixture.setPlexVerified(true); s.repo.retryJob(recovery.job_id!);
    if (trackerError) {
      const inspect = s.fixture.services.client.inspect;
      s.fixture.services.client.inspect = async ref => ({ ...await inspect(ref), errorKind: "tracker", message: "Tracker unavailable" });
    }
    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJob(recovery.job_id!)?.status === "succeeded", () => "waiting for recorded-source replay");
    expect({ searches: s.fixture.stats.searches, probes: s.fixture.stats.probes, adds: s.fixture.sourceAdds, versions: s.repo.tv.versionSources(s.request.targetId).length }).toEqual(before);
    expect(s.repo.tv.publications()).toEqual([]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId).some((episode) => episode.version_id === staged.version_id)).toBe(true);
    expect((await assertOwnedViews(s)).find((view) => view.relativePath === original.relativePath)?.contentPath).toBe(original.contentPath);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test("ordinary TV partial-pack settlement survives lease loss after Plex publication without replaying effects", async () => {
  const s = await setup();
  try {
    const {targetId, requestId, episodeIds} = s.request;
    s.fixture.addRelease("partial", ["tvdb:201", "tvdb:202"]);
    const initial = s.enqueue();
    const job = initial.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    const revision = s.repo.tv.target(targetId)!.revision;
    let verifications = 0;
    const {library} = s.fixture.services;
    const verify = library.verify;
    library.verify = async (...args) => { verifications++; return verify(...args); };
    // Unsubscribe runs after publication returns, before the worker acknowledges the operation.
    s.context.onPlexChange = () => () => {
      expect(s.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [run]).changes).toBe(1);
    };
    await expect(finishTvJob(s, job)).rejects.toBeInstanceOf(LostLease);
    delete s.context.onPlexChange;
    s.reopen();
    expect(s.repo.operations.get(run)?.status).toBe("running");
    const version = s.repo.tv.attemptVersionId(initial.id)!;
    const active = episodeIds.slice(0, 2).map(episode_id => ({episode_id, version_id:version}));
    expect(s.repo.tv.publishedItems(initial).map(row => row.episodeId)).toEqual(episodeIds.slice(0,2));
    s.db.run("UPDATE tv_attempt_keys SET decision_json=? WHERE id=?", [JSON.stringify({seasonPromotion:"invalid"}),initial.id]);
    const settled = () => {
      expect(s.repo.tv.activeEpisodes(targetId)).toEqual(active);
      expect(s.repo.tv.target(targetId)!.revision).toBe(revision + 1);
      const successors = s.repo.tv.acquisitions(targetId).filter(row => row.id !== initial.id);
      expect({finished: s.repo.tv.acquisition(initial.id)!.finished_at !== null, successors: successors.length})
        .toEqual({finished:true, successors:1});
      expect(s.repo.tv.publications()).toEqual([]);
      expect(s.repo.tv.missingEpisodes(requestId).map(ep => ep.id)).toEqual(episodeIds.slice(2));
      const next = successors[0]!;
      expect(next.reason).toBe("recovery");
      expect(JSON.parse(next.decision_json!).batchEpisodeIds).toEqual([episodeIds[2]]);
      const nextJob = next.job_id!;
      expect(s.repo.getJobStatus(nextJob)).toBe("queued");
      expect(s.db.query("SELECT job_id,item_id FROM lifecycle_job_handoffs WHERE previous_job_id=?").values(job))
        .toEqual([[nextJob, `tv:${targetId}:${episodeIds[2]}`]]);
      return nextJob;
    };
    const successor = settled();
    const effects = () => ({...s.fixture.stats, verifications, adds:s.fixture.sourceAdds,
      observations:s.fixture.inspectedHashes.length, inspections:s.fixture.inspections.length});
    const before = effects();
    expect(before).toMatchObject({scans:1, verifications:1, adds:1});
    expect(await operationDispatcher(s.context)()).toBe(true);
    expect(s.repo.operations.get(run)?.status).toBe("done");
    expect(s.repo.getJobStatus(job)).toBe("succeeded");
    expect(settled()).toBe(successor);
    expect(effects()).toEqual(before);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test("ordinary TV partial-pack settlement rolls back promotion when finishing the acquisition fails", async () => {
  const s = await setup();
  try {
    s.fixture.addRelease("partial", ["tvdb:201", "tvdb:202"]);
    const initial = s.enqueue();
    const revision = s.repo.tv.target(s.request.targetId)!.revision;
    s.db.exec(`CREATE TEMP TRIGGER fail_tv_finish AFTER UPDATE OF status ON lifecycle_acquisitions
      WHEN NEW.id='tv:${initial.id}' AND NEW.status='finished'
      BEGIN SELECT RAISE(ABORT,'Failed TV settlement'); END`);
    await expect(finishTvJob(s, initial.job_id!)).rejects.toThrow("Failed TV settlement");
    s.reopen();
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
    expect(s.repo.tv.target(s.request.targetId)!.revision).toBe(revision);
    expect(s.repo.tv.acquisition(initial.id)!.finished_at).toBeNull();
    expect(s.repo.tv.acquisitions(s.request.targetId)).toHaveLength(1);
    expect(s.db.query("SELECT job_id FROM lifecycle_job_handoffs WHERE previous_job_id=?").values(initial.job_id!)).toEqual([]);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test("SQLite publishes anime partial packs by stable IDs, continues only missing aired episodes and preserves future intent", async () => {
  const s = await setup();
  let runtime: Runtime | undefined;
  try {
    const firstOffer = s.fixture.addRelease("absolute-13-14", ["tvdb:201", "tvdb:202"]);
    s.fixture.addRelease("absolute-15", ["tvdb:203"]);
    const initial = s.enqueue();
    runtime = await testWorker(s.context);
    await until(runtime, () => {
      const failed = s.repo.tv.acquisitions(s.request.targetId).find((a) => a.job_id && s.repo.getJob(a.job_id)?.status === "failed");
      if (failed) throw new Error(`Native TV job failed: ${s.repo.getJob(failed.job_id!)?.error}`);
      return s.repo.tv.missingEpisodes(s.request.requestId).length === 1 &&
        s.repo.tv.acquisitions(s.request.targetId).every((a) => a.job_id && s.repo.getJob(a.job_id)?.status === "succeeded");
    }, () => JSON.stringify(s.repo.tv.acquisitions(s.request.targetId).map((a) => s.repo.getJob(a.job_id!))));
    expect(s.repo.getJob(initial.job_id!)!.status).toBe("succeeded");
    expect(s.fixture.selections.map((selection) => selection.keys)).toEqual([["tvdb:201", "tvdb:202", "tvdb:203"], ["tvdb:203"]]);
    expect(s.fixture.selections[0]!.absolute).toEqual([13, 14, 15]);
    expect(s.fixture.selections[0]!.ids).toEqual(s.request.episodeIds.slice(0, 3));
    expect(s.repo.tv.requestedEpisodeIds(s.request.requestId)).toEqual(s.request.episodeIds);
    expect(s.repo.tv.missingEpisodes(s.request.requestId).map((ep) => ep.key)).toEqual(["tvdb:204"]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toHaveLength(3);
    expect(s.repo.tv.acquisitions(s.request.targetId)).toHaveLength(2);
    expect(s.fixture.sourceAdds).toBe(2);
    const views = await assertOwnedViews(s);
    expect(views.map((view) => view.relativePath).some((name) => name.includes("S02E01-E02"))).toBe(true);
    expect(views.map((view) => view.relativePath).some((name) => name.includes("S02E03"))).toBe(true);
    const metainfo = await s.fixture.services.fetchMetainfo(firstOffer);
    const metadata = inspectMetainfo(metainfo);
    const download = s.fixture.downloads.get(metadata.infoHash)!;
    const source = await fs.readFile(path.join(s.root, "downloads", download.location.relativePath, metadata.name));
    const decoded = bencode.decode(Buffer.from(metainfo)) as { info: { pieces: Buffer } };
    expect(source.length).toBe(metadata.size);
    expect(createHash("sha1").update(source).digest()).toEqual(Buffer.from(decoded.info.pieces));
    expect(await fs.readFile(path.join(s.roots.contentRoot, s.repo.tv.version(s.repo.tv.activeEpisodes(s.request.targetId)[0]!.version_id)!.files[0]!.relativePath))).toEqual(source);
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test("a second acquisition joining a stalled pack after registration prevents the original owner pausing it", async () => {
  const s = await setup(["tvdb:201", "tvdb:202"]);
  try {
    const stalled = s.fixture.addRelease("stalled-pack", ["tvdb:201", "tvdb:202"], { stalled: true });
    s.fixture.addRelease("replacement", ["tvdb:201", "tvdb:202"]);
    const acquisition = s.enqueue();
    const { client } = s.fixture.services;
    const inspect = client.inspect.bind(client);
    let joined = false;
    client.inspect = async ref => {
      const snapshot = await inspect(ref);
      if (!joined && ref.nativeId === stalled.infoHash && snapshot.state === "downloading") {
        const sibling = s.repo.tv.startAcquisition(s.request.targetId, "initial", id =>
          s.repo.createJob({ type: "tv_acquire", payload: { acquisitionId: id } }).id).acquisition;
        expect(sibling.id).not.toBe(acquisition.id);
        s.repo.tv.bindDownload(sibling.id, ref, snapshot.location, stalled.key);
        joined = true;
      }
      return snapshot;
    };
    await acquireTv(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services);
    expect(joined).toBe(true);
    expect(s.fixture.stats.quiesces).toBe(0);
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

async function finishTvJob(s: Awaited<ReturnType<typeof setup>>, job: number) {
  const tick = operationDispatcher(s.context);
  for (let i = 0; i < 10 && s.repo.getJobStatus(job) === "queued"; i++) {
    s.repo.operations.signalTransfers();
    expect(await tick()).toBe(true);
  }
  expect(s.repo.getJobStatus(job)).toBe("succeeded");
}

test("a second retained TV pack gets its own probes when a blocked pack leaves the same reuse slot", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    // Both packs leave episode 203 at file index 1, so a stale probe looks usable.
    const first = s.fixture.addPack("first-pack", ["tvdb:201", "tvdb:203"]);
    await finishTvJob(s, s.enqueue().job_id!);
    extendRequest(s, ["tvdb:201", "tvdb:202"]);
    s.fixture.clearOffers();
    const second = s.fixture.addPack("second-pack", ["tvdb:202", "tvdb:203"]);
    await finishTvJob(s, s.enqueue("recovery").job_id!);
    s.fixture.clearOffers();
    extendRequest(s, ["tvdb:201", "tvdb:202", "tvdb:203"]);
    const recovery = s.enqueue("recovery");
    const job = recovery.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    const { searches, probes } = s.fixture.stats;
    const interrupt = async () => {
      await expect(operationDispatcher(s.context, {
        afterBatch: async phase => {
          if (phase === "probes") throw new Error("Interrupted retained inspection");
        },
      })()).rejects.toThrow("Interrupted retained inspection");
      const saved = s.repo.operations.get(run)!;
      expect(saved.stage).toBe("inspect");
      const state = JSON.parse(saved.state_json!);
      expect(state.reusable).toBe(true);
      expect(Object.keys(state.probes)).toEqual(["1"]);
      return tvSourceSchema.parse(state.source);
    };
    const blocked = await interrupt();
    expect([first.infoHash, second.infoHash]).toContain(blocked.ref.nativeId);
    const other = [first, second].find(pack => pack.infoHash !== blocked.ref.nativeId)!;
    expect(s.fixture.stats.probes).toBe(probes + 1);
    s.reopen();
    const admin = s.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
    const sourceTorrentId = s.repo.tv.torrent(blocked.ref.clientId, blocked.ref.nativeId)!.id;
    s.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId,reason:"Bad pack"},admin.id);
    s.repo.retryJob(job);
    const replacement = await interrupt();
    expect(replacement.ref.nativeId).toBe(other.infoHash);
    expect(s.fixture.stats.probes).toBe(probes + 2);

    s.reopen();
    s.repo.retryJob(job);
    await finishTvJob(s, job);
    expect(s.fixture.stats.probes).toBe(probes + 2);
    expect(s.fixture.inspections.at(-1)?.key).toBe(other.key);
    expect(s.fixture.stats.searches).toBe(searches);
    expect(s.fixture.sourceAdds).toBe(2);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test("a blocked retained TV pack missing from rediscovery resumes at search position zero", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const pack = s.fixture.addPack("retained", ["tvdb:201", "tvdb:202"]);
    const initial = s.enqueue();
    await finishTvJob(s, initial.job_id!);
    const sourceTorrentId = s.repo.tv.acquisitionDownloads(initial.id)[0]!.id;
    extendRequest(s, ["tvdb:201", "tvdb:202"]);
    s.fixture.clearOffers();
    const replacement = s.fixture.addRelease("replacement", ["tvdb:202"]);
    const recovery = s.enqueue("recovery");
    const job = recovery.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    const searches = s.fixture.stats.searches;
    await expect(operationDispatcher(s.context, {
      afterBatch: async phase => {
        if (phase === "probes") throw new Error("Interrupted retained inspection");
      },
    })()).rejects.toThrow("Interrupted retained inspection");
    const saved = s.repo.operations.get(run)!;
    expect(saved.stage).toBe("inspect");
    expect(JSON.parse(saved.state_json!).reusable).toBe(true);
    expect(JSON.parse(saved.state_json!).source.offerKey).toBe(pack.key);
    expect(s.fixture.stats.searches).toBe(searches);

    s.reopen();
    const admin = s.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
    s.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId,reason:"Bad pack"},admin.id);
    s.repo.retryJob(job);
    await finishTvJob(s, job);
    expect(s.fixture.stats.searches).toBe(searches + 1);
    expect(s.fixture.inspections.map(row => row.key)).toEqual([pack.key, replacement.key]);
    expect(s.db.query(`SELECT reference ->> '$.position' FROM lifecycle_events
      WHERE event='candidate-selected' AND reference ->> '$.acquisitionId'=?`).values("tv:" + recovery.id)).toEqual([[0]]);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test("a TV download blocked after binding skips further observations and waits on restart", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    const first = s.fixture.addRelease("first", ["tvdb:201"], { stalled:true });
    const replacement = s.fixture.addRelease("replacement", ["tvdb:201"]);
    const acquisition = s.enqueue();
    const job = acquisition.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    const tick = operationDispatcher(s.context);
    expect(await tick()).toBe(true);
    const waiting = s.repo.operations.get(run)!;
    expect(waiting.status).toBe("waiting");
    expect(waiting.stage).toBe("observe-transfer");
    expect(JSON.parse(waiting.state_json!).members[0].source).toBe("torrent:" + first.infoHash);
    const sourceTorrentId = s.repo.tv.acquisitionDownloads(acquisition.id)[0]!.id;
    const before = s.fixture.inspectedHashes.length;

    s.reopen();
    const admin = s.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
    s.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId,reason:"Bad download"},admin.id);
    s.repo.operations.wake(run);
    const resume = operationDispatcher(s.context);
    expect(await resume()).toBe(true);
    expect(s.fixture.inspectedHashes.slice(before)).not.toContain(first.infoHash);
    expect(s.fixture.sourceAdds).toBe(2);
    expect(JSON.parse(s.repo.operations.get(run)!.state_json!).members[0].source).toBe("torrent:" + replacement.infoHash);
    for (let i = 0; i < 10 && s.repo.getJobStatus(job) === "queued"; i++) {
      s.repo.operations.signalTransfers();
      expect(await resume()).toBe(true);
    }
    expect(s.repo.getJobStatus(job)).toBe("succeeded");
    expect(s.fixture.inspectedHashes.slice(before)).not.toContain(first.infoHash);
    expect(s.fixture.inspections.map(row => row.key)).toEqual([replacement.key]);
  } finally { await s.close(); }
}, publicationTestTimeoutMs);

test("a rejected TV inspection after restart advances exactly once and never lends its probes to the replacement", async () => {
  const s = await setup(["tvdb:201","tvdb:202"]);
  try {
    s.fixture.addRelease("wrong-episodes",["tvdb:201","tvdb:202"],{ invalid:true });
    const valid = s.fixture.addRelease("valid-pack",["tvdb:201","tvdb:202"]);
    const fetch = s.fixture.services.fetchMetainfo;
    let interruptReplacement = true;
    s.fixture.services.fetchMetainfo = async offer => {
      if (offer.key === valid.key && interruptReplacement) {
        interruptReplacement = false;
        throw new Error("Shutdown before replacement");
      }
      return fetch(offer);
    };
    const probed: string[] = [];
    const probe = s.fixture.services.probe;
    s.fixture.services.probe = async file => {
      probed.push(path.basename(file));
      return probe(file);
    };
    const acquisition = s.enqueue();
    const job = acquisition.job_id!;
    const run = async (interrupt: boolean) => {
      const tick = operationDispatcher({repo:s.repo,getSettings:s.context.getSettings,tvServices:s.fixture.services}, {
        afterBatch:async phase => {
          if (interrupt && phase === "probes") throw new Error("Simulated shutdown after probing");
        },
      });
      for (let i=0; i<12 && s.repo.getJobStatus(job)==="queued"; i++) {
        s.repo.operations.signalTransfers();
        expect(await tick()).toBe(true);
      }
    };
    await expect(run(true)).rejects.toThrow("Simulated shutdown");
    s.reopen();
    s.repo.retryJob(job);
    await expect(run(false)).rejects.toThrow("Shutdown before replacement");
    s.reopen();
    s.repo.retryJob(job);
    s.fixture.services.search = async () => { throw new Error("Restart repeated search"); };
    const decider = s.fixture.services.decider;
    s.fixture.services.decider = entry => ({ ...decider(entry),
      select:async () => { throw new Error("Restart repeated selection"); } });
    await run(false);
    expect(s.repo.getJobStatus(job)).toBe("succeeded");
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
    expect(s.fixture.sourceAdds).toBe(2);
    expect(probed).toEqual(["wrong-episodes.mkv","valid-pack.mkv"]);
    expect(s.db.query(`SELECT count(*),count(DISTINCT reference) FROM lifecycle_events
      WHERE event='candidate-rejected'`).values()).toEqual([[2,1]]);
    expect(await fs.readFile((await assertOwnedViews(s))[0]!.contentPath,"utf8")).toContain("valid-pack");
  } finally { await s.close(); }
});

test("invalid TV import and stalled source are retained while a different complete release is reacquired", async () => {
  const s = await setup(["tvdb:201", "tvdb:202"]);
  try {
    s.fixture.addRelease("wrong-episodes", ["tvdb:201", "tvdb:202"], { invalid: true });
    s.fixture.addRelease("stalled-pack", ["tvdb:201", "tvdb:202"], { stalled: true });
    s.fixture.addRelease("valid-pack", ["tvdb:201", "tvdb:202"]);
    const acquisition = s.enqueue();
    await acquireTv(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
    expect(s.fixture.sourceAdds).toBe(3);
    expect(s.fixture.stats.quiesces).toBe(1);
    expect(s.fixture.stats.removals).toBe(0);
    expect(s.fixture.downloads.size).toBe(3);
    const invalid = [...s.fixture.downloads.values()][0]!;
    expect(await fs.readFile(path.join(s.root, "downloads", invalid.location.relativePath, "wrong-episodes.mkv"), "utf8")).toContain("wrong-episodes");
    const views = await assertOwnedViews(s);
    expect(await fs.readFile(views[0]!.contentPath, "utf8")).toContain("valid-pack");
    const events = s.repo.tv.events(s.request.targetId);
    expect(events.some((event) => event.stage === "replacing" && event.message.includes("not the requested"))).toBe(true);
    expect(events.some((event) => event.stage === "replacing" && event.message.includes("stalled"))).toBe(true);
    expect(s.db.query("SELECT COUNT(*) AS n FROM tv_version_keys").get()).toEqual({ n: 1 });
  } finally { await s.close(); }
});

test("archive-only TV metainfo is rejected before snatch and its durable exclusion survives a failed-job retry", async () => {
  const s = await setup(["tvdb:201"]);
  let runtime: Runtime | undefined;
  try {
    const archive = s.fixture.addRelease("archive-only", ["tvdb:201"]);
    const alias = s.fixture.addRelease("same-archive", ["tvdb:201"]);
    const alternate = s.fixture.addRelease("playable-alternate", ["tvdb:201"]);
    const bytes = Buffer.from("synthetic archive bytes");
    const metainfo = bencode.encode({ info: { name: "scene.rar", length: bytes.length,
      "piece length": 16384, pieces: createHash("sha1").update(bytes).digest() } });
    archive.infoHash = inspectMetainfo(metainfo).infoHash;
    alias.infoHash = archive.infoHash;
    const fetchMetainfo = s.fixture.services.fetchMetainfo;
    let archiveFetches = 0, interrupt = true;
    s.fixture.services.fetchMetainfo = async (offer) => {
      if (offer.key === archive.key) { archiveFetches++; return metainfo; }
      expect(offer.key).toBe(alternate.key);
      if (interrupt) { interrupt = false; throw new Error("Fixture interruption after archive rejection"); }
      return fetchMetainfo(offer);
    };
    const acquisition = s.enqueue();

    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJob(acquisition.job_id!)?.status === "failed", () => "archive admission interruption");
    expect(s.fixture.sourceAdds).toBe(0);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
    expect(s.repo.tv.acquisitions(s.request.targetId)).toHaveLength(1);
    await runtime.stop(); runtime = undefined;
    s.reopen(); s.repo.retryJob(acquisition.job_id!);
    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJob(acquisition.job_id!)?.status === "succeeded", () => "archive admission replay");
    expect(archiveFetches).toBe(1);
    expect(s.db.query(`SELECT reference ->> '$.reason' FROM lifecycle_events WHERE event='candidate-rejected'
      AND reference ->> '$.acquisitionId'=?`).values("tv:"+acquisition.id)).toEqual([["unsupported"]]);
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
    expect(s.repo.tv.acquisitions(s.request.targetId)).toHaveLength(1);
    expect(s.repo.tv.acquisitionDownloads(acquisition.id).map(download => download.native_id)).toEqual([alternate.infoHash!]);
    expect(s.repo.tv.events(s.request.targetId).some(event => event.message.includes("no directly playable video"))).toBe(true);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test("archive-only TV searches finish bounded without downloads or periodic recovery jobs", async () => {
  const s = await setup(["tvdb:201"]);
  try {
    s.fixture.addRelease("archive-only", ["tvdb:201"]);
    const bytes = Buffer.from("synthetic archive bytes");
    const metainfo = bencode.encode({ info: { name: "scene.rar", length: bytes.length,
      "piece length": 16384, pieces: createHash("sha1").update(bytes).digest() } });
    s.fixture.services.fetchMetainfo = async () => metainfo;
    const acquisition = s.enqueue();
    await acquireTv(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services);
    expect(s.fixture.sourceAdds).toBe(0);
    expect(s.fixture.stats.probes).toBe(0);
    expect(s.repo.tv.acquisition(acquisition.id)!.finished_at).not.toBeNull();
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toHaveLength(1);
    expect(s.repo.tv.acquisitions(s.request.targetId)).toHaveLength(1);
    expect(s.fixture.selections).toHaveLength(2);
    expect(JSON.parse(s.repo.tv.acquisition(acquisition.id)!.decision_json!).blockedCode).toBe("no-match");
  } finally { await s.close(); }
});

test.each(["capacity","invalid-files"])("a restart after a stalled batch preserves the decision to split or wait for space: %s", async reason => {
  const capacity = reason === "capacity";
  const keys = ["tvdb:201","tvdb:202"];
  const s = await setup(keys);
  try {
    const { services } = s.fixture;
    const stalled = s.fixture.addRelease("stalled-group",keys,{stalled:true});
    const second = s.fixture.addRelease("unusable-group",keys,{invalid:true});
    if (capacity) {
      const length = 1024 ** 5;
      const descriptor = bencode.encode({ info: {name:"large.mkv",length,"piece length":length,pieces:Buffer.alloc(20)} });
      second.infoHash = inspectMetainfo(descriptor).infoHash;
      const fetch = services.fetchMetainfo;
      services.fetchMetainfo = async offer => offer.key === second.key ? descriptor : fetch(offer);
    }
    const search = services.search;
    let searches = 0;
    services.search = async (...args) => {
      if (++searches === 3) throw new Error("Interrupted after both rejections");
      return search(...args);
    };
    const parent = s.enqueue(), id = parent.job_id!;
    const run = async () => {
      const tick = operationDispatcher({...s.context,downloadNetworkAvailable:async () => true});
      for (let i=0;i<6 && s.repo.getJobStatus(id)==="queued";i++) {
        s.repo.operations.signalTransfers();
        await tick();
      }
    };
    await expect(run()).rejects.toThrow("Interrupted after both rejections");
    s.reopen();
    const reasons = () => s.repo.activityReads.decisions([id]).get(id)?.flatMap(d => d.reason ?? []);
    expect(reasons()).toEqual([reason,"stalled"]);
    s.repo.retryJob(id);
    expect(await operationDispatcher(s.context)()).toBe(true);
    expect(s.repo.getJobStatus(id)).toBe("succeeded");
    const children = s.repo.tv.acquisitions(s.request.targetId).filter(row => !row.finished_at);
    expect(children).toHaveLength(capacity ? 0 : 2);
    if (capacity) {
      expect(JSON.parse(s.repo.tv.acquisition(parent.id)!.decision_json!).blockedCode).toBe("stopped");
      expect(s.repo.tv.events(s.request.targetId).at(-1)?.message).toContain("disk space");
      const overview = await createAdminWebRouter({transmission:null}).routes.ops.handler({
        repo:s.repo,startTime:Date.now(),request:new Request("http://localhost/ops"),session:{user_id:1} as never,
      },{includeJobs:false});
      expect(overview.summary.waiting).toBe(0);
    }
    for (const child of children)
      expect(JSON.parse(child.decision_json!).stalledPacks).toEqual([{key:stalled.key,hash:stalled.infoHash}]);
    expect(reasons()).toEqual([reason,"stalled"]);
    expect(s.fixture.stats.snatches).toBe(capacity ? 1 : 2);
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

test("exhausted stalled packs hand off once to smaller missing-only searches", async () => {
  const s = await setup();
  try {
    s.fixture.addRelease("already-ready", ["tvdb:201"]);
    await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    // The successful batch may already have queued recovery for the other episodes.
    const parent = s.repo.tv.acquisitions(s.request.targetId).find(row => !row.finished_at)!;
    expect(parent).toBeDefined();
    const before = s.repo.tv.activeEpisodes(s.request.targetId);
    s.fixture.clearOffers();
    const stalled = s.fixture.addRelease("stalled-whole-pack", ["tvdb:202", "tvdb:203"], { stalled: true });
    const second = s.fixture.addRelease("scoped-second", ["tvdb:202"]);
    const third = s.fixture.addRelease("scoped-third", ["tvdb:203"], { stalled: true });
    const searches: string[][] = [];
    const search = s.fixture.services.search;
    s.fixture.services.search = async (entry, query, episodes) => {
      const keys = episodes?.map(episode => episode.key) ?? [];
      searches.push(keys);
      const offers = (await search(entry, query, episodes)).offers;
      return { warnings: [], offers: offers.filter(offer => offer.key === stalled.key ||
        (keys.length === 1 && offer.key === (keys[0] === "tvdb:202" ? second.key : third.key))) };
    };
    const parentJob = s.repo.getJob(parent.job_id!)!;
    await acquireTv(s.context, parentJob, s.fixture.services);
    const children = s.repo.tv.acquisitions(s.request.targetId).filter(row => !row.finished_at);
    expect(children).toHaveLength(2);
    expect(children.every(row => JSON.parse(row.decision_json!).batchEpisodeIds.length === 1)).toBe(true);
    const history = s.repo.activityReads.decisions(children.map(child => child.job_id!));
    for (const child of children)
      expect(history.get(child.job_id!)?.some(d => d.reason === "stalled" && d.items === 1)).toBe(true);
    expect(s.repo.activityReads.decisionCounts(Date.now())?.filter(d => d.reason === "stalled"))
      .toEqual([{outcome:"next",reason:"stalled",count:1}]);
    await acquireTv(s.context, parentJob, s.fixture.services);
    expect(s.repo.tv.acquisitions(s.request.targetId).filter(row => !row.finished_at)).toEqual(children);
    const step = operationDispatcher({...s.context,downloadNetworkAvailable:async()=>true});
    for (let i=0;i<10;i++) {
      s.repo.operations.signalTransfers();
      await step();
    }
    expect(searches).toContainEqual(["tvdb:202"]);
    expect(searches).toContainEqual(["tvdb:203"]);
    const remaining = s.repo.tv.acquisitions(s.request.targetId).filter(row => !row.finished_at);
    expect(remaining).toHaveLength(1);
    expect(s.repo.operations.get(s.repo.getJobExecution(remaining[0]!.job_id!)!.run_id)?.status).toBe("waiting");
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toContainEqual(before[0]);
    expect(s.repo.tv.missingEpisodes(s.request.requestId).map(episode => episode.key)).toEqual(["tvdb:203", "tvdb:204"]);
    expect(s.fixture.stats.quiesces).toBe(1);
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

test("a stalled pack stays live when one episode has no other source", async () => {
  const input = catalog();
  input.episodes[3]!.airDate = "2019-01-01";
  const keys = input.episodes.map(episode => episode.key);
  const s = await setup(keys, input);
  try {
    const stalled = s.fixture.addRelease("stalled-large-pack", keys, { stalled: true });
    const partial = s.fixture.addRelease("partial",keys.slice(0,-1));
    const probes: string[] = [];
    s.fixture.services.search = async (_entry, _query, episodes) => {
      if (episodes?.length === 1) probes.push(episodes[0]!.key);
      return { warnings: [], offers: [stalled,partial] };
    };
    const parent = s.enqueue();
    const step = operationDispatcher({...s.context,downloadNetworkAvailable:async()=>true});
    for (let i=0;i<6 && !probes.length;i++) {
      s.repo.operations.signalTransfers();
      expect(await step()).toBe(true);
    }
    expect(probes).toContain(keys.at(-1)!);
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.fixture.stats.quiesces).toBe(0);
    expect(s.repo.tv.acquisitions(s.request.targetId).filter(row => !row.finished_at).map(row=>row.id)).toEqual([parent.id]);
  } finally { await s.close(); }
});

test("wrong Plex episode GUID blocks activation despite correct aired ordinals and retains old playable links", async () => {
  const s = await setup(["tvdb:201", "tvdb:202"]);
  try {
    s.fixture.addRelease("old-first-episode", ["tvdb:201"]);
    await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
    const before = s.repo.tv.activeEpisodes(s.request.targetId);
    const original = (await assertOwnedViews(s))[0]!;
    const oldLink = path.join(s.roots.viewRoot, original.relativePath);
    const bytes = await fs.readFile(oldLink);
    s.fixture.addRelease("new-second-episode", ["tvdb:202"]);
    let stagedFiles: TvPublishedFile[] = [];
    const plex = new PlexTvLibrary({ url: "http://plex.invalid", token: "fixture-only", sectionId: "9" }, (async (input) => {
      const url = new URL(String(input));
      if (url.pathname === "/library/sections") return Response.json({ MediaContainer: { Directory: [{ key: "9", type: "show" }] } });
      if (url.pathname.endsWith("/refresh")) return new Response("{}");
      if (url.pathname === "/library/sections/9/all")
        return Response.json({ MediaContainer: { Metadata: [{ ratingKey: "show", Guid: [{ id: "tvdb://307375" }] }] } });
      if (url.pathname === "/library/metadata/show/allLeaves")
        return Response.json({ MediaContainer: { Metadata: stagedFiles.flatMap((file) => file.episodes.map((ep) => ({
          ratingKey: `wrong-${ep.id}`, parentIndex: 2, index: 2,
          Guid: [{ id: "tvdb://999999" }], Media: [{ Part: [{ file: file.serverPath }] }],
        }))) } });
      throw new Error(`Unexpected Plex request ${url.pathname}`);
    }) as typeof fetch);
    s.fixture.services.library = { scan: () => plex.scan(), verify: (entry, files) => { stagedFiles = files; return plex.verify(entry, files); } };
    const recovery = s.enqueue("recovery");
    await expect(acquireTv(s.context, s.repo.getJob(recovery.job_id!)!, s.fixture.services)).rejects.toThrow("Plex did not verify");
    expect(stagedFiles.flatMap((file) => file.episodes.map((ep) => ep.key))).toEqual(["tvdb:202"]);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual(before);
    expect(s.repo.tv.missingEpisodes(s.request.requestId).map((ep) => ep.key)).toEqual(["tvdb:202"]);
    expect(s.repo.tv.publications()).toHaveLength(1);
    expect(await fs.readFile(oldLink)).toEqual(bytes);
    expect(await fs.realpath(oldLink)).toBe(original.contentPath);
    expect(s.fixture.sourceAdds).toBe(2);
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

for (const blocked of [false,true]) test("SQLite restart replays a checkpointed TV snatch: " +
    (blocked ? "replace a newly reported defect" : "no extra source adds or content versions"), async () => {
  const s = await setup(["tvdb:201"]);
  let runtime: Runtime | undefined;
  try {
    s.fixture.addRelease("replayed", ["tvdb:201"]);
    if (blocked) s.fixture.addPack("replacement",["tvdb:201"]);
    const acquisition = s.enqueue();
    const jobId = acquisition.job_id!;
    const inspect = s.fixture.services.client.inspect;
    let interrupted = false;
    s.fixture.services.client.inspect = async (ref) => {
      if (!interrupted) { interrupted = true; throw new Error("fixture process lost after saved snatch"); }
      return inspect(ref);
    };

    runtime = await testWorker(s.context);
    await until(runtime, () => s.repo.getJob(jobId)?.status === "failed", () => JSON.stringify(s.repo.getJob(jobId)));
    expect(s.repo.getJob(jobId)!.error).toBe("tv-acquisition-failed");
    const runId = s.repo.getJobExecution(jobId)!.run_id;
    expect(s.repo.operations.get(runId)?.state_json).toBeTruthy();
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.db.query("SELECT COUNT(*) AS n FROM tv_version_keys").get()).toEqual({ n: 0 });
    await runtime.stop(); runtime = undefined;
    s.reopen();
    if (blocked) {
      const admin = s.repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
      const sourceTorrentId = s.repo.tv.acquisitionDownloads(acquisition.id)[0]!.id;
      s.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId,reason:"Bad release"},admin.id);
    }
    s.repo.retryJob(jobId);
    runtime = await testWorker(s.context);
    await runtime.reconcile();
    await until(runtime, () => {
      const current = s.repo.getJob(jobId);
      if (current?.status === "failed") throw new Error(`Replayed native TV job failed: ${current.error}`);
      return current?.status === "succeeded";
    }, () => JSON.stringify(s.repo.getJob(jobId)));
    expect(s.repo.getJobExecution(jobId)!.run_id).toBe(runId);
    const expectedAdds = blocked ? 2 : 1;
    expect(s.fixture.sourceAdds).toBe(expectedAdds);
    expect(s.fixture.stats.snatches).toBe(expectedAdds);
    if (blocked) expect(s.fixture.inspections.map(row => row.key)).toEqual(["replacement"]);
    expect(s.repo.tv.missingEpisodes(s.request.requestId)).toEqual([]);
    expect(s.db.query("SELECT COUNT(*) AS n FROM tv_version_keys").get()).toEqual({ n: 1 });
    expect(s.db.query("SELECT COUNT(*) AS n FROM managed_content_file_keys").get()).toEqual({ n: 1 });
    await assertOwnedViews(s);
    await runtime.stop(); runtime = undefined;
    runtime = await testWorker(s.context);
    await runtime.reconcile();
    expect(s.fixture.sourceAdds).toBe(expectedAdds);
    expect(s.db.query("SELECT COUNT(*) AS n FROM tv_version_keys").get()).toEqual({ n: 1 });
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

for (const moved of [false,true]) test(moved
  ? "SQLite retry cannot substitute a new file path for a staged TV version"
  : "SQLite retry rechecks caught-up Plex using the same staged TV version without another source add", async () => {
  const s = await setup(["tvdb:201"]);
  let runtime: Runtime | undefined;
  try {
    s.fixture.addRelease("plex-catching-up", ["tvdb:201"]);
    s.fixture.setPlexVerified(false);
    Object.assign(s.fixture.services.timing!, { plexAttempts: 2, plexRetryMs: 100 });
    const verify = s.fixture.services.library.verify;
    let reads = 0;
    s.fixture.services.library.verify = async (...args) => { reads++; return verify(...args); };
    const acquisition = s.enqueue();
    const jobId = acquisition.job_id!;

    // A synthetic transfer wake during the running lease can legitimately
    // cause an early Plex check. This test measures the timer-only path.
    runtime = await testWorker(s.context, { signalTransfers: false });
    await until(runtime, () => s.repo.getJob(jobId)?.status === "failed", () => JSON.stringify(s.repo.getJob(jobId)));
    expect(s.repo.getJob(jobId)!.error).toBe("publication-failed");
    expect(reads).toBe(2); // Initial check and a final catalog read at the deadline.
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
    const staged = s.repo.tv.publications()[0]!;
    expect(staged).toBeDefined();
    const runId = s.repo.getJobExecution(jobId)!.run_id;
    const scansBeforeRetry = s.fixture.stats.scans;
    await runtime.stop(); runtime = undefined;
    s.reopen();
    // The download client can be down while Plex catches up. A sealed
    // publication checks the adopted files, not the original pack.
    let transferReads = 0;
    const offline = async () => { transferReads++; throw new Error("Transfer client offline"); };
    s.fixture.services.client.inspect = offline;
    s.fixture.services.client.files = offline;
    if (moved) {
      const file = s.repo.tv.version(staged.version_id)!.files[0]!;
      const other = "substitute-" + path.basename(file.relativePath);
      await fs.link(path.join(s.roots.contentRoot, file.relativePath), path.join(s.roots.contentRoot, other));
      expect(s.db.run("UPDATE lifecycle_files SET path=? WHERE id=?", [other, "managed:" + file.id]).changes).toBe(1);
    }
    s.fixture.setPlexVerified(true);
    s.repo.retryJob(jobId);
    runtime = await testWorker(s.context, { signalTransfers: false });
    await runtime.reconcile();
    if (moved) {
      await until(runtime, () => ["failed","succeeded"].includes(s.repo.getJob(jobId)!.status), () => "retry pending");
      expect(s.repo.getJob(jobId)!.status).toBe("failed");
      expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([]);
      expect(reads).toBe(2);
      expect(transferReads).toBe(0);
      expect(s.fixture.sourceAdds).toBe(1);
      return;
    }
    await until(runtime, () => {
      const current = s.repo.getJob(jobId);
      if (current?.status === "failed")
        throw new Error(`Caught-up Plex was not rechecked (scans ${scansBeforeRetry} -> ${s.fixture.stats.scans}): ${current.error}`);
      return current?.status === "succeeded";
    }, () => JSON.stringify(s.repo.getJob(jobId)));
    expect(s.fixture.stats.scans).toBeGreaterThan(scansBeforeRetry);
    expect(transferReads).toBe(0);
    expect(reads).toBe(3);
    expect(s.repo.getJobExecution(jobId)!.run_id).toBe(runId);
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([{ episode_id: s.request.episodeIds[0]!, version_id: staged.version_id }]);
    expect(s.repo.tv.publications()).toEqual([]);
    expect(s.fixture.sourceAdds).toBe(1);
    expect(s.db.query("SELECT COUNT(*) AS n FROM tv_version_keys").get()).toEqual({ n: 1 });
    await assertOwnedViews(s);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test("withdrawal and intentional eviction fence queued recovery without repairing missing links or snatching again", async () => {
  for (const intent of ["withdrawn", "evicted"] as const) {
    const s = await setup(["tvdb:201", "tvdb:202"]);
    try {
      s.fixture.addRelease(`initial-${intent}`, ["tvdb:201"]);
      await acquireTv(s.context, s.repo.getJob(s.enqueue().job_id!)!, s.fixture.services);
      const view = (await assertOwnedViews(s))[0]!;
      const before = s.repo.tv.activeEpisodes(s.request.targetId);
      const recovery = s.enqueue("recovery");
      await fs.unlink(path.join(s.roots.viewRoot, view.relativePath));
      if (intent === "withdrawn") s.repo.tv.withdrawRequest(s.request.requestId);
      else s.repo.retention.evict({ namespace: "tv-target", id: String(s.request.targetId) }, { expectedRevision: 0, reason: "User intentionally evicted TV content" });
      s.fixture.addRelease(`repair-${intent}`, ["tvdb:202"]);
      await expect(acquireTv(s.context, s.repo.getJob(recovery.job_id!)!, s.fixture.services)).rejects.toThrow(intent === "withdrawn" ? "withdrawn" : "intentionally evicted");
      expect(s.fixture.sourceAdds).toBe(1);
      expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual(before);
      await expect(fs.lstat(path.join(s.roots.viewRoot, view.relativePath))).rejects.toMatchObject({ code: "ENOENT" });
      expect((await fs.stat(view.contentPath)).isFile()).toBe(true);
      expect(s.fixture.stats.removals).toBe(0);
    } finally { await s.close(); }
  }
});
