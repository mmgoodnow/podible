import { expect } from "bun:test";
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import bencode from "bencode";
import { inspectMetainfo } from "../../src/media/metainfo";
import type { TvServices } from "../../src/tv/runtime";
import type { TvCatalogEntry } from "../../src/tv/types";
import { TorrentNotFoundError, type DownloadLocation, type TorrentRef, type TorrentSnapshot } from "../../src/media/torrent-client";
import { createFixtureMovieServices, fixtureMovie } from "./movie-services";

export function catalog(): TvCatalogEntry {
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

export const fixturePieceBytes = 16 * 1024;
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

export function fixtureServices(root: string, clientId?:string) {
  const base = createFixtureMovieServices(root,clientId);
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
    timing: { stallMs: 1500, plexAttempts: 2, plexRetryMs: 1 },
    decider: () => ({
      matchPack: async ({ title, episodes }) => {
        const pack = [...packs.values()].find(pack => pack.offer.title === title);
        return episodes.filter(episode => pack?.keys.includes(episode.key)).map(episode => episode.id);
      },
      select: async ({ episodes, offers, excludedOfferKeys = [], maximumReleaseBytes = Infinity }) => {
        selections.push({ ids: episodes.map((ep) => ep.id), keys: episodes.map((ep) => ep.key),
          absolute: episodes.map((ep) => ep.numbering.find((n) => n.scheme === "tvdb:aired")!.absolute) });
        return { offer: offers.find((offer) => !excludedOfferKeys.includes(offer.key) && (offer.sizeBytes === null || offer.sizeBytes <= maximumReleaseBytes) &&
          (coverage.get(offer.key) ?? packs.get(offer.infoHash ?? "")?.keys)?.some((key) => episodes.some((ep) => ep.key === key))) ?? null,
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
