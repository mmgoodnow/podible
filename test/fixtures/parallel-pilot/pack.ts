import { forTvAdmission } from "../inputs";
import { admittedJob } from "../jobs";
import { queueTvAcquisition } from "../../../src/tv/acquisition-input";
import bencode from "bencode";
import { createHash } from "node:crypto";
import path from "node:path";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { z } from "zod";
import type { JobRow } from "../../../src/app-types";
import type { TestStores } from "../stores";
import { inspectMetainfo } from "../../../src/media/metainfo";
import { finalizeCanonicalDownloadFile, sealCanonicalDownload } from "../../../src/media/canonical-download";
import { torrentLocation } from "@podible/lifecycle/registration";
import { videoProbeSchema, factsFromVideoProbe } from "@podible/video/facts";
import {
  defaultVideoQualityPolicy,
  evaluateVideoQuality,
  videoQualityPolicySchema,
} from "@podible/video/quality";
import { assertVideoStorage, prepareVideoStorage } from "../../../src/media/video-storage";
import { tvImportPlanSchema, validateTvImportPlan } from "@podible/tv/import";
import { publishTvVersion, tvRoots } from "../../../src/tv/publication";
import { completeTvSource, tvSourceFiles, tvSourceSchema } from "../../../src/tv/source-reuse";
import { tvContentFileSchema, type TvCatalogEntry } from "../../../src/tv/types";
import type { TvServices } from "../../../src/tv/runtime";
import { attachDownload } from "../../../src/worker/attach-download";
import { createFixtureMovieServices } from "../movie-services";
import type { Lab, Parts } from "./lab";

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
  const { acquisition } = admittedJob(repo.jobs, queueTvAcquisition(forTvAdmission(repo), request.requestId, "initial"), { maxAttempts: 1 });
  return repo.jobs.getJob(acquisition.job_id!)!;
}
export function packServices(lab: Lab): TvServices {
  const { root, trace } = lab;
  const bytes = entry.episodes.map((e) => Buffer.from(e.key));
  const metainfo = bencode.encode({
    info: {
      name: "Pilot.S01",
      files: bytes.map((b, i) => ({ length: b.length, path: ["E" + (i + 1) + ".mkv"] })),
      "piece length": 16384,
      pieces: createHash("sha1").update(Buffer.concat(bytes)).digest(),
    },
  });
  const metadata = inspectMetainfo(metainfo);
  const client = createFixtureMovieServices(root).services.client;
  const binding = path.join(root, "daemon.json");
  const location = () => torrentLocation(JSON.parse(readFileSync(binding, "utf8")));
  const files = () =>
    metadata.files.map((file, index) => ({
      index,
      path: path.join(root, "downloads", location().relativePath, file.path),
    }));
  const offer = {
    key: "season",
    title: "Pilot S01",
    provider: "Fixture",
    url: "https://fixture.invalid/pack",
    seeders: 1,
    sizeBytes: metadata.size,
    infoHash: metadata.infoHash,
    attributes: {},
  };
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
        if (ref.nativeId !== metadata.infoHash) throw new Error("Unknown torrent");
        return {
          ref,
          location: location(),
          state: lab.fault === "transfer" ? "downloading" : "seeding",
          complete: lab.fault !== "transfer",
          bytesDone: lab.fault === "transfer" ? Math.floor(metadata.size / 2) : metadata.size,
          sizeBytes: metadata.size,
          downloadBytesPerSecond: 0,
          message: null,
          observedAt: new Date().toISOString(),
        };
      },
      async files() {
        return files();
      },
      async sealDownload() {
        trace("seal");
      },
    },
    async probe(file) {
      const i = files().find((f) => f.path === file)!.index;
      trace("probe:" + i);
      await Bun.sleep(12);
      trace("probed:" + i);
      return {
        format: { duration: "1440" },
        streams: [
          { codec_type: "video", codec_name: "h264", width: 1280, height: 720, color_transfer: "bt709" },
          { codec_type: "audio", codec_name: "aac", tags: { language: "eng" } },
        ],
      };
    },
    decider: () => ({
      async select({ offers }) {
        trace("select");
        return { offer: offers[0] ?? null, reason: "Season pack" };
      },
      async inspect({ episodes, files }) {
        trace("map");
        return {
          files: files.flatMap((f) => {
            const episode = episodes.find((e) => e.key === entry.episodes[f.index]!.key);
            return episode
              ? [
                  {
                    fileIndex: f.index,
                    episodeIds: [episode.id],
                    reason: "Fixture identity",
                    facts: { identityVerified: true, source: "web" as const, cut: null, proper: false },
                  },
                ]
              : [];
          }),
          reason: "Requested members only",
        };
      },
    }),
    library: {
      async scan() {
        trace("scan");
      },
      async verify(_, published) {
        if (published.length !== 8) throw new Error("Wrong number of published files");
        for (const file of published) {
          if (file.episodes.length !== 1 || (await readFile(file.serverPath, "utf8")) !== file.episodes[0]!.key)
            throw new Error("Wrong Plex episode bytes");
        }
        trace("verify");
        return true;
      },
    },
    timing: { plexAttempts: 2, plexRetryMs: 1 },
  };
}
