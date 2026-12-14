import bencode from "bencode";
import { createHash } from "node:crypto";
import path from "node:path";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { z } from "zod";
import type { JobRow } from "../../../src/app-types";
import type { BooksRepo } from "../../../src/repo";
import { inspectMetainfo } from "../../../src/media/metainfo";
import { finalizeCanonicalDownloadFile, sealCanonicalDownload } from "../../../src/media/canonical-download";
import { torrentLocation } from "../../../src/media/torrent-records-schema";
import { videoProbeSchema, factsFromVideoProbe } from "@podible/video/probe";
import {
  defaultVideoQualityPolicy,
  evaluateVideoQuality,
  videoQualityPolicySchema,
} from "@podible/video/quality";
import { assertVideoStorage, prepareVideoStorage } from "../../../src/media/video-storage";
import { tvImportPlanSchema, validateTvImportPlan } from "../../../src/tv/agents";
import { publishTvVersion, tvRoots } from "../../../src/tv/publication";
import { completeTvSource, tvSourceFiles, tvSourceSchema } from "../../../src/tv/source-reuse";
import { tvContentFileSchema, type TvCatalogEntry } from "../../../src/tv/types";
import type { TvServices } from "../../../src/tv/runtime";
import { attachDownload } from "../../../src/worker/attach-download";
import { createFixtureMovieServices } from "../movie-services";
import type { Transition } from "../movie-machine/scheduler";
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
export function createPackJob(repo: BooksRepo) {
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "pilot", username: "pilot", isAdmin: false });
  const request = repo.tv.request(
    user.id,
    entry,
    defaultVideoQualityPolicy,
    entry.episodes.slice(0, 8).map((e) => e.key),
  );
  const { acquisition } = repo.tv.startAcquisition(
    request.targetId,
    "initial",
    (id) => repo.createJob({ type: "tv_acquire", payload: { acquisitionId: id }, maxAttempts: 1 }).id,
    request.requestId,
  );
  return repo.getJob(acquisition.job_id!)!;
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
        return { offer: offers[0]!, reason: "Season pack" };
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
    timing: { pollMs: 1, plexAttempts: 2, plexRetryMs: 1 },
  };
}

const scope = z.object({ ids: z.array(z.number()), revision: z.number() });
const captured = scope.extend({ source: tvSourceSchema });
const candidate = z.object({
  index: z.number(),
  name: z.string(),
  sizeBytes: z.number(),
  probe: videoProbeSchema,
});
export const packState = z.discriminatedUnion("stage", [
  z.object({ stage: z.literal("start") }),
  scope.extend({ stage: z.literal("attach"), encoded: z.string() }),
  captured.extend({ stage: z.literal("inspect") }),
  captured.extend({ stage: z.literal("adopt"), plan: tvImportPlanSchema, files: z.array(candidate) }),
  scope.extend({ stage: z.literal("publish"), versionId: z.number() }),
  z.object({ stage: z.literal("done") }),
]);
export async function advancePack(
  services: TvServices,
  repo: BooksRepo,
  job: JobRow,
  state: z.infer<typeof packState>,
  parts: Parts,
  lab: Lab,
  guard: () => void,
): Promise<Transition<z.infer<typeof packState>>> {
  const tv = repo.tv;
  const a = tv.acquisition(JSON.parse(job.payload_json!).acquisitionId)!;
  if (!a.request_id || a.job_id !== job.id || state.stage === "done") throw new Error("Invalid acquisition");
  const target = tv.target(a.target_id)!;
  const work = tv.entry(target.entry_id)!;
  const requestId = a.request_id;
  const roots = tvRoots(lab.root, repo.getSettings().tv.plexViewPath);
  const active = () => {
    guard();
    if (
      tv.requestById(requestId)?.withdrawn_at !== null ||
      repo.retention.get({ namespace: "tv-target", id: String(target.id) })?.desiredPresence === "evicted"
    )
      throw new Error("Demand withdrawn");
  };
  active();
  const policy = videoQualityPolicySchema.parse(JSON.parse(target.policy_json));
  const { client } = services;
  if (state.stage === "start") {
    await prepareVideoStorage(repo, roots.contentRoot);
    const episodes = tv.missingEpisodes(requestId);
    const { offers } = await services.search(work);
    const { offer } = await services.decider(work).select({ entry: work, episodes, policy, offers });
    if (offer?.key !== "season") throw new Error("No fixture pack");
    const encoded = Buffer.from(await services.fetchMetainfo(offer)).toString("base64");
    return {
      commit: () => ({ stage: "attach", ids: episodes.map((e) => e.id), revision: target.revision, encoded }),
    };
  }
  await assertVideoStorage(repo, roots.contentRoot);
  const { ids, revision } = state;
  const episodes = ids.map((id) => tv.episode(id, work.id)!);
  if (state.stage === "publish") {
    const published = await publishTvVersion({
      repo: tv,
      roots,
      library: services.library,
      targetId: target.id,
      versionId: state.versionId,
      assertActive: active,
    });
    if (!published) throw new Error("Pending Plex verification");
    return {
      commit() {
        active();
        tv.finishAcquisition(a.id);
        return { stage: "done" };
      },
    };
  }
  if (target.revision !== revision) throw new Error("Season changed");
  if (state.stage === "attach") {
    const metainfo = Buffer.from(state.encoded, "base64"),
      metadata = inspectMetainfo(metainfo);
    const result = await attachDownload(
      { repo },
      {
        client,
        records: tv,
        layout: {
          rootId: "tv",
          owner: "Podible TV",
          contentRoot: roots.contentRoot,
          downloadRoot: path.join(lab.root, "downloads"),
        },
        prefix: "pilot",
        attempt: 0,
        acquisitionId: a.id,
        offerKey: "season",
        metadata,
        metainfo,
        checkStorage: () => assertVideoStorage(repo, roots.contentRoot),
        currentMetainfo: () => metainfo,
        recordPick: () => {},
        assertActive: active,
      },
    );
    if (!("ref" in result)) throw new Error("Registration failed");
    const source = tvSourceSchema.parse({
      ref: result.ref,
      location: result.location,
      offerKey: "season",
      title: "Pilot S01",
      provider: "Fixture",
      manifest: metadata,
    });
    const observed = await client.inspect(result.ref);
    if (!completeTvSource(source, observed)) throw new Error("Fixture pack incomplete");
    tv.observeDownload(result.control.downloadId, observed);
    await sealCanonicalDownload(roots.contentRoot, result.sourceRoot, client, result.ref, active);
    const prepared = await tvSourceFiles(source, client, lab.root);
    return { commit: () => ({ stage: "inspect", source: prepared.source, ids, revision }) };
  }
  const { source } = state;
  const observed = await client.inspect(source.ref);
  if (observed.integrityError || !completeTvSource(source, observed)) throw new Error("Pack changed");
  const prepared = await tvSourceFiles(source, client, lab.root);
  if (state.stage === "inspect") {
    const files = await parts.map(
      "probe",
      prepared.files,
      (f) => f.index,
      4,
      candidate,
      async (file) => ({
        index: file.index,
        name: source.manifest.files[file.index]!.path,
        sizeBytes: source.manifest.files[file.index]!.size,
        probe: await services.probe(file.path),
      }),
      async (n) => {
        if (n === 4) await lab.checkpoint("probes");
      },
    );
    const plan = validateTvImportPlan(
      await services
        .decider(work)
        .inspect({
          entry: work,
          episodes,
          policy,
          files,
          offer: { key: source.offerKey, title: source.title, provider: source.provider },
        }),
      files,
      episodes,
      work,
    );
    const covered = new Set(plan.files.flatMap((f) => f.episodeIds));
    if (covered.size !== ids.length || ids.some((id) => !covered.has(id))) throw new Error("Incomplete coverage");
    return {
      commit() {
        active();
        parts.clear("probe");
        tv.decision(a.id, { plan });
        return { stage: "adopt", plan, files, source, ids, revision };
      },
    };
  }
  const { files, plan } = state;
  const content = await parts.map(
    "adopt",
    plan.files,
    (f) => f.fileIndex,
    4,
    tvContentFileSchema,
    async (mapping) => {
      const file = files.find((f) => f.index === mapping.fileIndex)!;
      if (evaluateVideoQuality(policy, factsFromVideoProbe(file.probe, mapping.facts)).eligibility !== "eligible")
        throw new Error("Rejected episode quality");
      const selected = prepared.files.find((f) => f.index === file.index)!;
      const result = await finalizeCanonicalDownloadFile(
        roots.contentRoot,
        prepared.sourceRoot,
        selected.path,
        file.sizeBytes,
        active,
      );
      if (!result) throw new Error("Lost canonical reservation");
      return { ...result, episodeIds: mapping.episodeIds, probe: file.probe };
    },
    async (n) => {
      if (n === 4) await lab.checkpoint("adopt");
    },
  );
  await tvSourceFiles(source, client, lab.root);
  return {
    commit() {
      active();
      const versionId = tv.recordVersion(
        a.id,
        {
          identityVerified: true,
          plan,
          provider: source.provider,
          releaseTitle: source.title,
          selectedOfferKey: source.offerKey,
          source,
          attemptKey: "tv:attempt:0",
        },
        content,
      );
      parts.clear("adopt");
      return { stage: "publish", ids, revision, versionId };
    },
  };
}
