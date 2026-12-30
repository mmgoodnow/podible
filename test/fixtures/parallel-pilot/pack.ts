import bencode from "bencode";
import { createHash } from "node:crypto";
import path from "node:path";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import type { TestStores } from "../stores";
import { TorrentNotFoundError } from "../../../src/media/torrent-client";
import { inspectMetainfo } from "../../../src/media/metainfo";
import { torrentLocation } from "@podible/lifecycle/registration";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import type { TvCatalogEntry } from "../../../src/tv/types";
import type { TvServices } from "../../../src/tv/runtime";
import { createFixtureMovieServices } from "../movie-services";
import type { Lab } from "./lab";

const entry: TvCatalogEntry = {
  key: "tvdb:48001",
  tvdbId: 48001,
  tmdbId: null,
  title: "Pilot Season",
  aliases: [],
  year: 2020,
  anime: false,
  source: "fixture",
  relations: [],
  episodes: Array.from({ length: 9 }, (_, i) => ({
    key: "tvdb:" + (901 + i),
    title: "Episode " + (i + 1),
    airDate: "2020-01-01",
    runtimeMinutes: 24,
    numbering: [{ scheme: "tvdb:aired", season: 1, episode: i + 1, absolute: i + 1, source: "fixture" }],
  })),
};
export function createPackJob(repo: TestStores) {
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "pilot", username: "pilot", isAdmin: false });
  const request = repo.tv.request(
    user.id,
    entry,
    defaultVideoQualityPolicy,
    entry.episodes.slice(0, 8).map((e) => e.key),
  );
  const { acquisition } = repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", seasons: true }).primary!;
  return repo.jobs.getJob(repo.jobs.acquisitionReceipt(acquisition.id))!;
}
export function packServices(lab: Lab): TvServices {
  const { root, trace } = lab;
  const bytes = entry.episodes.map((e) => Buffer.from(e.key));
  const metainfo = bencode.encode({
    info: {
      name: "Pilot.Season.S01",
      files: bytes.map((b, i) => ({ length: b.length, path: [`Pilot Season S01E0${i + 1} 720p WEB.mkv`] })),
      "piece length": 16384,
      pieces: createHash("sha1").update(Buffer.concat(bytes)).digest(),
    },
  });
  const metadata = inspectMetainfo(metainfo);
  const client = createFixtureMovieServices(root).services.client;
  const binding = path.join(root, "daemon.json");
  const sealed = path.join(root, "daemon.sealed");
  const location = () => torrentLocation(JSON.parse(readFileSync(binding, "utf8")));
  const files = () =>
    metadata.files.map((file, index) => ({
      index,
      path: path.join(root, "downloads", location().relativePath, file.path),
    }));
  const offer = {
    key: "season",
    title: "Pilot Season S01E01-E09 720p WEB",
    provider: "Fixture",
    url: "https://fixture.invalid/pack",
    seeders: 1,
    sizeBytes: metadata.size,
    infoHash: metadata.infoHash,
    attributes: {},
  };
  let probes = 0;
  return {
    search: async () => {
      trace("search");
      return { offers: [offer], warnings: [] };
    },
    fetchMetainfo: async () => {
      trace("metainfo");
      return metainfo;
    },
    client: {
      ...client,
      capabilities: { ...client.capabilities, canonicalDownloads: true },
      async ensureAdded(input) {
        if (input.seedOnly || inspectMetainfo(input.metainfo).infoHash !== metadata.infoHash)
          throw new Error("Invalid add");
        trace("ensure");
        if (!existsSync(binding)) {
          trace("add");
          writeFileSync(binding, JSON.stringify(input.location));
          for (const file of files()) {
            await mkdir(path.dirname(file.path), { recursive: true });
            await writeFile(file.path, bytes[file.index]!);
          }
        }
        await lab.checkpoint("adding");
        if (location().relativePath !== input.location.relativePath) throw new Error("Duplicate layout");
        return { clientId: client.id, nativeId: metadata.infoHash };
      },
      async inspect(ref) {
        if (ref.nativeId !== metadata.infoHash || !existsSync(binding)) throw new TorrentNotFoundError();
        const bytesDone = lab.fault === "transfer" ? Math.floor(metadata.size / 2) : metadata.size;
        trace("received:" + bytesDone);
        return {
          ref,
          location: location(),
          registrationDigest: createHash("sha256").update(readFileSync(binding)).digest("hex"),
          verifiedBytes: bytesDone, uncheckedBytes: 0,
          seedOnly: existsSync(sealed),
          state: lab.fault === "transfer" ? "downloading" : "seeding",
          complete: lab.fault !== "transfer",
          bytesDone,
          sizeBytes: metadata.size,
          downloadBytesPerSecond: 0,
          message: null,
          observedAt: new Date().toISOString(),
        };
      },
      async files() {
        return files();
      },
      async sealDownload(ref, guard) {
        guard?.(await this.inspect(ref));
        writeFileSync(sealed, ref.nativeId, {flag:"wx"});
        trace("seal");
      },
    },
    async probe(file) {
      const i = files().find((f) => f.path === file)!.index;
      // A completed group has returned to the real worker. Interrupt
      // before the next external read, or while one sibling is in flight.
      if (probes === 4) await lab.checkpoint("probes");
      probes++;
      trace("probe:" + i);
      await Bun.sleep(12);
      trace("probed:" + i);
      if (i === 3) await lab.checkpoint("probing");
      return {
        format: { duration: "1440" },
        streams: [
          { codec_type: "video", codec_name: "h264", width: 1280, height: 720, color_transfer: "bt709" },
          { codec_type: "audio", codec_name: "aac", tags: { language: "eng" } },
        ],
      };
    },
    decider() { throw Error("TV selection belongs to the engine"); },
    library: {
      async scan() {
        trace("scan");
      },
      async verify(_, published) {
        if (!published.length) throw new Error("Expected published episodes");
        for (const file of published) {
          if (file.episodes.length !== 1 || (await readFile(file.serverPath, "utf8")) !== file.episodes[0]!.key)
            throw new Error("Wrong Plex episode bytes");
          trace("verify:" + file.episodes[0]!.key);
        }
        return true;
      },
    },
    timing: { plexAttempts: 2, plexRetryMs: 1 },
  };
}
