import { stat } from "node:fs/promises";
import path from "node:path";
import { z } from "zod";
import type { JobRow } from "../../../src/app-types";
import type { BooksRepo } from "../../../src/repo";
import { sealCanonicalDownload, resolveDownloadFile } from "../../../src/media/canonical-download";
import { adoptContentFile } from "../../../src/media/content-store";
import {
  advanceDownloadProgress,
  downloadComplete,
  downloadDeadline,
  matchesTorrent,
} from "../../../src/media/download-lifecycle";
import { inspectMetainfo } from "../../../src/media/metainfo";
import { torrentLocation } from "../../../src/media/torrent-records-schema";
import { pauseIfUnneeded, resumeDownload } from "../../../src/media/transfer-controls";
import { downloadDirectory, registerLibraryDownload } from "../../../src/media/transfer-manager";
import {
  movieAcquisitionPayloadSchema,
  movieConfigurationIdentity,
  movieRoots,
} from "../../../src/movies/acquisition";
import { reconcileMovies } from "../../../src/movies/maintenance";
import type { MovieServices } from "../../../src/movies/operations";
import { factsFromMovieProbe, movieProbeSchema } from "../../../src/movies/probe";
import { publishMovieVersion, reconcileMovieView } from "../../../src/movies/publication";
import {
  assessMovieUpgrade,
  evaluateMovieQuality,
  movieFactsSchema,
  movieQualityPolicySchema,
} from "../../../src/movies/quality";
import { assertMovieStorage, prepareMovieStorage } from "../../../src/movies/storage";
import type { Transition } from "./scheduler";

// Only the data needed by the next handler survives. In particular neither the
// search results nor the metainfo are retained for the lifetime of a download.
const offer = z.object({
  key: z.string(),
  title: z.string(),
  provider: z.string(),
  url: z.string(),
  sizeBytes: z.number().nullable(),
  seeders: z.number().nullable(),
  infoHash: z.string().nullable(),
  attributes: z.record(z.string(), z.unknown()),
  inboxId: z.number().optional(),
});
const attempt = z.object({
  configuration: z.string(),
  previous: z.number().nullable(),
  policy: movieQualityPolicySchema,
  index: z.int().nonnegative(),
  excluded: z.array(z.string()),
});
const selected = attempt.extend({
  offer,
  selection: z.object({ offerKey: z.string(), facts: movieFactsSchema, reason: z.string() }),
});
const transfer = selected.extend({
  downloadId: z.number(),
  hash: z.string(),
  location: z.object({ rootId: z.string(), relativePath: z.string() }),
  files: z.array(z.object({ path: z.string(), size: z.number() })),
});
const candidate = z.object({
  index: z.number(),
  name: z.string(),
  sizeBytes: z.number(),
  probe: movieProbeSchema,
});
export const cursor = z.discriminatedUnion("stage", [
  z.object({ stage: z.literal("start") }),
  attempt.extend({ stage: z.literal("search") }),
  attempt.extend({ stage: z.literal("select"), offers: z.array(offer) }),
  selected.extend({ stage: z.literal("prepare") }),
  selected.extend({ stage: z.literal("attach"), encoded: z.string() }),
  transfer.extend({
    stage: z.literal("download"),
    polls: z.number(),
    progress: z.object({ lastBytes: z.number(), progressedAt: z.number(), startedAt: z.number() }).optional(),
  }),
  transfer.extend({ stage: z.literal("inspect") }),
  transfer.extend({ stage: z.literal("import"), chosen: candidate, facts: movieFactsSchema, fileId: z.string() }),
  attempt.extend({ stage: z.literal("publish"), versionId: z.number(), checks: z.number() }),
  z.object({ stage: z.literal("done") }),
]);
type State = z.infer<typeof cursor>;
type Result = Transition<State>;
const done = (): State => ({ stage: "done" });
const next = (state: State, delay = 0, checkpoint?: string): Result => ({
  commit: () => state,
  delay,
  checkpoint,
});

// Synthetic services only. Use the same side-effect and policy boundaries as
// production, but never call acquireMovie or step.run to recover a cursor.
export async function advanceMovie(
  services: MovieServices,
  job: JobRow,
  state: State,
  repo: BooksRepo,
  guard: () => void,
  checkpoint: (id: number, name: string) => Promise<void>,
): Promise<Result> {
  if (services.client.id !== "fixture-client") throw new Error("Only synthetic transfers are supported");
  const ctx = { repo, getSettings: () => repo.getSettings(), movieServices: services };
  if (job.type === "movie_reconcile") {
    await reconcileMovies(ctx);
    return { commit: done };
  }
  if (job.type !== "movie_acquire" || state.stage === "done") throw new Error("Unexpected pilot job");
  const { acquisitionId } = movieAcquisitionPayloadSchema.parse(JSON.parse(job.payload_json!));
  const records = repo.movies;
  const acquisition = records.acquisition(acquisitionId);
  if (!acquisition || acquisition.job_id !== job.id) throw new Error("Wrong acquisition");
  const target = records.target(acquisition.target_id)!;
  const movie = records.movie(target.movie_id)!;
  const settings = repo.getSettings().movies;
  const roots = movieRoots(settings.managedRoot, settings.plexViewPath);
  const layout = {
    rootId: "movies",
    owner: "Podible Movies",
    contentRoot: roots.contentRoot,
    downloadRoot: path.join(settings.managedRoot, "downloads"),
  };
  const configuration = state.stage === "start" ? movieConfigurationIdentity(ctx) : state.configuration;
  const active = () => {
    guard();
    if (
      configuration !== movieConfigurationIdentity(ctx) ||
      !records.activeRequestCount(target.id) ||
      repo.retention.get({ namespace: "movie-target", id: String(target.id) })?.desiredPresence === "evicted"
    )
      throw new Error("Movie demand or configuration changed");
    const current = records.target(target.id)?.active_version_id;
    if (
      state.stage !== "start" &&
      current !== state.previous &&
      !(state.stage === "publish" && current === state.versionId)
    )
      throw new Error("Another version won the upgrade");
  };
  active();
  if (state.stage === "start") {
    if (acquisition.decision_json) throw new Error("Pilot supports automatic search only");
    await prepareMovieStorage(repo, roots.contentRoot);
    return next({
      stage: "search",
      index: 0,
      configuration,
      previous: target.active_version_id,
      policy: movieQualityPolicySchema.parse(JSON.parse(target.policy_json)),
      excluded: records.downloads(target.id).map((d) => d.offer_key),
    });
  }
  await assertMovieStorage(repo, roots.contentRoot);
  active();
  const { policy, index } = state;
  const current = state.previous === null ? null : records.version(state.previous)!.facts;
  const prefix = `movie:attempt:${index}`;
  const emit = (stage: Parameters<typeof records.event>[3], message: string) =>
    records.event(target.id, acquisitionId, `acquisition:${acquisitionId}:${index}:${stage}`, stage, message);
  const finish = () => {
    active();
    records.finishAcquisition(acquisitionId);
    return done();
  };
  const reject = (key: string, reason: string, replacing = false): Result => ({
    commit() {
      active();
      emit(replacing ? "replacing" : "retained", reason);
      if (index >= 2) return finish();
      return { ...state, stage: "search", index: index + 1, excluded: [...state.excluded, key] };
    },
  });
  const eligible = (facts: z.infer<typeof movieFactsSchema>) =>
    evaluateMovieQuality(policy, facts).eligibility === "eligible" &&
    (!current || assessMovieUpgrade(policy, current, facts).upgrade);
  const { client } = services;

  switch (state.stage) {
    case "search": {
      emit("searching", "Searching movie releases");
      const search = await services.search(movie);
      if (search.deferred?.length) throw new Error("Deferred searches outside pilot");
      const offers = search.offers.filter(
        (o) =>
          !state.excluded.includes(o.key) &&
          !repo.releaseHealth.isOfferBlocked(o) &&
          (o.sizeBytes ?? 0) <= (settings.maximumReleaseBytes ?? Infinity),
      );
      return next({ ...state, stage: "select", offers });
    }
    case "select": {
      emit("selecting", "Checking movie identity, cut and quality");
      const selection = await services.decider.select({ movie, policy, current, offers: state.offers });
      const key = selection.offerKey;
      if (!key)
        return {
          commit() {
            records.decision(acquisitionId, { selection, attempt: index });
            emit(current ? "retained" : "waiting", selection.reason);
            return finish();
          },
        };
      const release = state.offers.find((o) => o.key === key);
      if (!release) throw new Error("Unknown selected offer");
      if (!eligible(selection.facts)) return reject(key, "Release does not improve the current version");
      return {
        commit() {
          active();
          records.decision(acquisitionId, { selection, attempt: index });
          return { ...state, stage: "prepare", offer: release, selection: { ...selection, offerKey: key } };
        },
      };
    }
    case "prepare": {
      const metainfo = await services.fetchMetainfo(state.offer);
      return next({ ...state, stage: "attach", encoded: Buffer.from(metainfo).toString("base64") });
    }
    case "attach": {
      const metainfo = Buffer.from(state.encoded, "base64");
      const metadata = inspectMetainfo(metainfo);
      const hash = metadata.infoHash;
      const key = state.offer.key;
      if (state.offer.infoHash && state.offer.infoHash !== hash) throw new Error("Offer identity changed");
      if (
        repo.releaseHealth.isOfferBlocked({ key, infoHash: hash }) ||
        metadata.size > (settings.maximumReleaseBytes ?? Infinity)
      )
        return reject(key, "Blocked or oversized release");
      const registered = await registerLibraryDownload(repo, {
        client,
        records,
        layout,
        acquisitionId,
        offerKey: key,
        metainfo,
        metadata,
        assertActive: active,
        intent: { location: { rootId: layout.rootId, relativePath: `acquisition-${acquisitionId}-${index}` } },
        currentMetainfo: () => repo.trackerAnnounces.currentMetainfo(state.offer.provider, metainfo),
        checkStorage: () => assertMovieStorage(repo, roots.contentRoot),
        recordPick: () =>
          repo.releaseInbox.recordPick(state.offer.inboxId, "movie", target.id, acquisition.reason),
      });
      if ("noSpace" in registered) return reject(key, registered.noSpace);
      if ("skipped" in registered) throw new Error("Unexpected reuse");
      const downloadId = records.torrent(client.id, hash)!.id;
      return next(
        {
          ...state,
          stage: "download",
          hash,
          location: registered.location,
          downloadId,
          files: metadata.files,
          polls: 0,
        },
        0,
        prefix + ":snatch",
      );
    }
    case "publish": {
      const { versionId, checks } = state;
      const marker = prefix + ":publish:" + checks;
      if (target.active_version_id === versionId) {
        // Promotion and filesystem cleanup cannot share a transaction.
        records.clearPublication(target.id, versionId);
        await reconcileMovieView(records, roots, active);
        records.event(
          target.id,
          null,
          `published:${target.id}:${versionId}`,
          "available",
          "Verified in Plex and ready to watch",
        );
        return { commit: finish };
      }
      const published = await publishMovieVersion({
        repo: records,
        roots,
        library: services.library,
        targetId: target.id,
        versionId,
        assertActive: active,
        pendingIsExpected: true,
        afterPromotion: () => checkpoint(job.id, "promoted-before-cleanup"),
      });
      if (published) return { commit: finish, checkpoint: marker };
      if (checks + 1 >= (services.timing?.plexAttempts ?? 120))
        throw new Error("Plex did not verify the published movie");
      return next({ ...state, checks: checks + 1 }, services.timing?.plexRetryMs ?? 5000, marker);
    }
  }

  const { hash, location, downloadId, offer: release } = state;
  const ref = { clientId: client.id, nativeId: hash };
  const binding = records.torrent(client.id, hash);
  if (!binding || binding.id !== downloadId || binding.ownership_tag !== layout.owner)
    throw new Error("Lost download binding");
  const saved = torrentLocation(JSON.parse(binding.location_json));
  if (saved.rootId !== location.rootId || saved.relativePath !== location.relativePath)
    throw new Error("Changed download layout");
  const sourceRoot = downloadDirectory(layout, location);
  const claim = { ref, location, assertActive: active, records, owner: layout.owner, downloadId, acquisitionId };
  if (state.stage === "download") {
    emit("downloading", `Downloading ${release.title}`);
    const seen = await client.inspect(ref);
    active();
    if (
      !seen ||
      !matchesTorrent(seen, ref, location) ||
      seen.integrityError ||
      seen.seedOnly ||
      seen.errorKind === "storage"
    )
      throw new Error("Missing, invalid or protected download");
    records.observeDownload(downloadId, seen);
    await checkpoint(job.id, prefix + ":poll:" + state.polls);
    active();
    if (downloadComplete(seen)) {
      await sealCanonicalDownload(roots.contentRoot, sourceRoot, client, ref, active);
      return next({ ...state, stage: "inspect" });
    }
    const progress = advanceDownloadProgress(seen, state.progress);
    const remaining = downloadDeadline(progress, services.timing?.stallMs ?? 600000) - progress.now;
    const shared = records.hasOtherUnfinishedDownload(downloadId, acquisitionId);
    if (remaining <= 0) {
      if (!shared) await pauseIfUnneeded(client, { ...claim, observed: seen });
      return reject(release.key, "Download stalled; retained its data", true);
    }
    if (!shared && seen.state === "inactive") await resumeDownload(client, claim);
    return next(
      { ...state, progress, polls: state.polls + 1 },
      Math.min(remaining, services.timing?.pollMs ?? 5000),
    );
  }
  const clientFiles = await client.files(ref);
  const checkedPath = async (i: number) => {
    const file = clientFiles.find((f) => f.index === i);
    const expected = state.files[i];
    if (!file || !expected || path.resolve(file.path) !== path.resolve(sourceRoot, expected.path))
      throw new Error("Invalid movie file mapping");
    await resolveDownloadFile(roots.contentRoot, sourceRoot, file.path, expected.size);
    if ((await stat(file.path)).size !== expected.size) throw new Error("Wrong movie size");
    return file.path;
  };
  if (state.stage === "inspect") {
    emit("verifying", "Checking completed media");
    const files = [];
    for (const { index: i } of clientFiles) {
      const file = await checkedPath(i);
      if (!/\.(mkv|mp4|m4v|avi|mov|ts)$/i.test(file)) continue;
      const expected = state.files[i]!;
      files.push({ index: i, name: expected.path, sizeBytes: expected.size, probe: await services.probe(file) });
    }
    const inspection = await services.decider.inspect({
      movie,
      policy,
      offer: release,
      selection: state.selection,
      files,
    });
    const chosen = files.find((f) => f.index === inspection.fileIndex);
    if (!chosen) return reject(release.key, inspection.reason, true);
    const facts = factsFromMovieProbe(chosen.probe, inspection.facts);
    if (!eligible(facts)) return reject(release.key, "Probed release is not an improvement");
    return {
      commit() {
        active();
        records.decision(acquisitionId, {
          selection: state.selection,
          importDecision: inspection,
          attempt: index,
        });
        return { ...state, stage: "import", chosen, facts, fileId: crypto.randomUUID() };
      },
    };
  }
  const { chosen, fileId, facts } = state;
  if (repo.releaseHealth.isOfferBlocked({ key: release.key, infoHash: hash }))
    return reject(release.key, "Blocked release");
  const content = await adoptContentFile({
    contentRoot: roots.contentRoot,
    sourceRoot,
    sourcePath: await checkedPath(chosen.index),
    fileId,
    expectedSize: chosen.sizeBytes,
    assertActive: active,
  });
  return {
    commit() {
      active();
      const versionId = records.recordVersion(acquisitionId, facts, [{ ...content, probe: chosen.probe }]);
      if (!records.version(versionId)?.files.some((f) => f.id === content.id))
        throw new Error("Wrong import identity");
      repo.releaseHealth.bindMovieVersionSource(versionId, downloadId);
      emit("publishing", "Publishing to Plex");
      return { ...state, stage: "publish", versionId, checks: 0 };
    },
    checkpoint: "version-committed",
  };
}
