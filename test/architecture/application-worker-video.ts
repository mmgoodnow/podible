import { forMovieAdmission, forTvAdmission } from "../fixtures/inputs";
import { expect } from "bun:test";
import { lstatSync, mkdirSync, realpathSync, unlinkSync } from "node:fs";
import { join } from "node:path";
import { movieViewEntries } from "../../src/movies/publication";
import { queueMovieAcquisition } from "../../src/movies/service";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { tvViewEntries } from "../../src/tv/publication";
import { readAcquisition } from "../../src/worker/acquisition";
import type { MovieTask, TvTask } from "../../src/worker/video-attempt";
import { movieRequest, tvRequest } from "../../src/worker/video-input";
import { reconcileMovies, reconcileTv } from "../../src/worker/video-maintenance";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { tickJob } from "../fixtures/native-worker";
import { catalog, fixtureServices } from "../fixtures/tv-services";
import { emptyGetter, fixture, fn, methods, policy, selectionGrant, type Inspect, type workerSweep } from "./application-worker-probe";

const review = {
  generation: 0, ...selectionGrant,
  ...methods("assertOperationActive", "prepareStorage", "assertStorage", "onAcquisitionChange",
    "downloadNetworkAvailable", "deferProvider", "publication", "stagedVersion", "listen", "viewLatency",
    "publicationLatency", "rememberCopies", "approveCopies", "recordPick", "refreshOffers",
    "registrationReference", "currentMetainfo", "configuration", "publish"),
  transferWait: methods("location", "recovery"),
  publicationWait: { ...methods("assertSeal", "verify"), pending: undefined, sealed: false },
  repo: {
    transaction: fn,
    releaseHealth: methods("isOfferBlocked", "assertEligible"),
  },
};
const records = methods("torrent", "versionDownloads", "canInterruptDownload", "downloads", "bindDownload",
  "observeDownload", "finishAcquisition", "decision", "acquisition", "recordVersion", "event", "target", "version");
const progress = {
  adding: undefined, attachment: emptyGetter, resume: emptyGetter,
  ...methods("save", "clear", "beforeAdd", "clearRegistration", "bind"),
};
const providers = {
  ...methods("probe", "descriptor", "search"),
  timing: { stallMs: 1500, plexAttempts: 2, plexRetryMs: 1 },
};
const client = {
  capabilities: { pausedAdd: true, recheck: true, canonicalDownloads: undefined },
  ...methods("inspect", "ensureAdded", "files", "quiesce", "recheck", "resume"),
  resumeWhenStable: undefined,
};
const maintenance = {
  ...methods("hasTargets", "active", "roots", "prepareStorage", "assertStorage"),
  library: methods("scan", "verify"),
};
const recovery = methods("target", "version", "publications", "publicationRecovery", "transaction",
  "abortPublication", "clearPublication", "stagePublication", "event");

function videoGrant(task: object) {
  return { task: { ...review, ...task }, project: fn, register: fn };
}

function attempt(d: MovieTask | TvTask, check: Inspect, hostile: boolean,
  expected: { id: number; target_id: number }, hash: string, rootId: string) {
  expect(d).not.toHaveProperty("register");
  const { id, target_id: target } = expected;
  const { acquisition, finishAcquisition, downloads } = d.catalog;
  check(Reflect.apply(acquisition, { id: id + 1 }, [id]), expected, "bound acquisition");
  check(downloads(target, id), [], "initial downloads");
  check(d.history().entries, [], "fresh candidate history");
  const ref = { clientId: d.providers.client.id, nativeId: hash };
  check(d.transferWait.location("preview", ref, { rootId, relativePath: "preview" }),
    methods("subscribe", "park"), "transfer observation");
  if (hostile) {
    expect(() => acquisition(id + 1)).toThrow("outside this video acquisition");
    expect(() => downloads(target + 1, id)).toThrow("outside this video acquisition");
    expect(() => finishAcquisition(id + 1)).toThrow("outside this video acquisition");
  }
  return () => finishAcquisition(id);
}

function removeLink(viewRoot: string, entries: { relativePath: string; contentPath: string; versionId: number }[],
  versionId: number) {
  expect(entries).toHaveLength(1);
  const [entry] = entries;
  expect(entry.versionId).toBe(versionId);
  const link = join(viewRoot, entry.relativePath);
  const verify = () => {
    expect(lstatSync(link).isSymbolicLink()).toBe(true);
    expect(realpathSync(link)).toBe(entry.contentPath);
  };
  verify();
  unlinkSync(link);
  return verify;
}

export async function videoJobs(sweep: ReturnType<typeof workerSweep>) {
  using f = fixture();
  const { host, repo, settings } = f;
  const movieSettings = { managedRoot: join(f.root, "movies"), plexSectionId: "7", maximumReleaseBytes: 1_000_000 };
  const tvSettings = { managedRoot: join(f.root, "tv"), plexSectionId: "16", maximumReleaseBytes: 2_000_000 };
  Object.assign(settings.movies, movieSettings, { plexViewPath: "/server/movies" });
  Object.assign(settings.tv, tvSettings, { plexViewPath: "/server/tv" });
  repo.settings.updateSettings(settings);
  mkdirSync(movieSettings.managedRoot);
  mkdirSync(tvSettings.managedRoot);
  const movie = createFixtureMovieServices(movieSettings.managedRoot, "fixture-movies");
  const tv = fixtureServices(tvSettings.managedRoot, "fixture-tv");
  host.movieServices = movie.services;
  host.tvServices = tv.services;
  host.downloadNetworkAvailable = async () => true;
  host.onAcquisitionChange = () => {};
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer", isAdmin: false });

  {
    const roots = {
      contentRoot: join(movieSettings.managedRoot, "objects"),
      viewRoot: join(movieSettings.managedRoot, "views", "plex", "movies"),
      serverViewRoot: "/server/movies",
    };
    const { targetId } = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
    const offer = movie.addOffer("sweep-film", 1280);
    const hash = offer.infoHash;
    if (!hash) throw Error("Missing fixture movie hash");
    const { acquisition } = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial");
    const id = acquisition.job_id!;
    let expired!: () => void;
    await sweep.run<{ task: MovieTask; project: typeof movieRequest }>(f, {
      kind: "movie_acquire", id, operation: readAcquisition, input: { id, acquisitionId: acquisition.id },
      status: "waiting", stage: "observe-transfer",
      grants: videoGrant({
        family: policy("movie"), settings: movieSettings, roots, inspections: progress,
        catalog: { ...records, ...methods("movie", "demand", "publishedVersionsForMovie", "importedVersion") },
        providers: {
          ...providers, client: { ...client, id: "fixture-movies", sealDownload: undefined },
          decider: methods("select", "inspect"),
        },
        candidates: methods("retryKeys", "retiredDownloads", "nukedVersion"),
        bindVersionSource: fn,
      }),
      inspect({ task: d, project }, check, hostile) {
        expect(project).toBe(movieRequest);
        if (!("catalog" in d && "bindVersionSource" in d)) throw Error("Missing movie acquisition");
        expired = attempt(d, check, hostile, repo.movies.acquisition(acquisition.id)!, hash, "movies");
        check(d.candidates.retryKeys(), [], "movie retries");
        check(d.refreshOffers([offer]), [offer], "movie release");
      },
    });
    expect(expired).toThrow("exclusive ownership");
    expect(repo.movies.downloads(targetId, acquisition.id).map(row => row.native_id)).toEqual([hash]);
    expect(repo.operations.signalTransfers("torrent:" + hash)).toBe(1);
    await tickJob(host, id);
    expect(repo.jobs.getJobStatus(id)).toBe("succeeded");
    const target = repo.movies.target(targetId)!;
    expect(target.active_version_id).toBeGreaterThan(0);
    const restored = removeLink(roots.viewRoot, movieViewEntries(repo.movies, roots), target.active_version_id!);
    const scans = movie.stats.scans;
    await sweep.run(f, {
      kind: "movie_reconcile", id: repo.jobs.createJob({ type: "movie_reconcile" }).id, operation: reconcileMovies,
      grants: { ...maintenance, catalog: { ...recovery, ...methods("movie", "targets") } },
      inspect(d, check) {
        check(d.roots(), roots, "movie view roots");
        check(d.catalog.target(targetId), target, "published movie");
        check(d.catalog.publications(), [], "settled movie publications");
      },
    });
    restored();
    expect(movie.stats).toMatchObject({ scans: scans + 1, searches: 1, snatches: 1, probes: 1 });
  }

  {
    const roots = {
      contentRoot: join(tvSettings.managedRoot, "objects"),
      viewRoot: join(tvSettings.managedRoot, "views", "plex", "tv"),
      serverViewRoot: "/server/tv",
    };
    const request = repo.tv.request(user.id, catalog(), settings.movies.qualityPolicy, ["tvdb:201"]);
    const hash = tv.addRelease("sweep-episode", ["tvdb:201"]).infoHash;
    if (!hash) throw Error("Missing fixture episode hash");
    const { acquisition } = queueTvAcquisition(forTvAdmission(repo), request.requestId, "initial", request.episodeIds);
    const id = acquisition.job_id!;
    let expired!: () => void;
    await sweep.run<{ task: TvTask; project: typeof tvRequest }>(f, {
      kind: "tv_acquire", id, operation: readAcquisition, input: { id, acquisitionId: acquisition.id },
      status: "waiting", stage: "observe-transfer",
      grants: videoGrant({
        family: policy("tv"), settings: tvSettings, roots, inspections: { ...progress, prefill: fn, afterBatch: undefined },
        catalog: {
          ...records, ...methods("transaction", "entry", "requestById", "episode", "activeEpisodes",
            "missingEpisodes", "requestedEpisodeIds", "batchDemand", "episodeRejections", "acquisitionDownloads",
            "recordEpisodeRejection", "recordPackEvidence"),
        },
        providers: { ...providers, client: { ...client, id: "fixture-tv", sealDownload: fn }, decider: fn },
        promotion: methods("promotionAllowed", "seasonScope", "resolve"),
        sources: methods("reusableSources", "retryHashes"),
        searchCache: methods("fingerprint", "read", "save"),
        ...methods("destination", "evicted", "livePacks", "continueBatch", "saveProof", "isContentFileBlocked"),
      }),
      inspect({ task: d, project }, check, hostile) {
        expect(project).toBe(tvRequest);
        if (!("catalog" in d && "livePacks" in d)) throw Error("Missing TV acquisition");
        expired = attempt(d, check, hostile, repo.tv.acquisition(acquisition.id)!, hash, "tv");
        check(d.catalog.requestedEpisodeIds(request.requestId), request.episodeIds, "TV episode scope");
        check(d.livePacks(), [], "live packs");
        check(d.sources.retryHashes(), [], "TV retries");
        check(d.providers.decider(d.catalog.entry(request.entryId)!, "feed-only"),
          methods("select", "inspect", "matchPack"), "TV episode decider");
      },
    });
    expect(expired).toThrow("exclusive ownership");
    expect(repo.tv.downloads(request.targetId, acquisition.id).map(row => row.native_id)).toEqual([hash]);
    expect(repo.operations.signalTransfers("torrent:" + hash)).toBe(1);
    await tickJob(host, id);
    expect(repo.jobs.getJobStatus(id)).toBe("succeeded");
    const episodes = repo.tv.activeEpisodes(request.targetId);
    expect(episodes.map(row => row.episode_id)).toEqual(request.episodeIds);
    const restored = removeLink(roots.viewRoot, tvViewEntries(repo.tv, roots), episodes[0].version_id);
    const scans = tv.stats.scans;
    await sweep.run(f, {
      kind: "tv_reconcile", id: repo.jobs.createJob({ type: "tv_reconcile" }).id, operation: reconcileTv,
      grants: { ...maintenance, catalog: {
        ...recovery, ...methods("publicationViewRows", "entry", "stagedVersion", "activeEpisodes"),
      } },
      inspect(d, check) {
        check(d.roots(), roots, "TV view roots");
        check(d.catalog.activeEpisodes(request.targetId), episodes, "published TV episodes");
        check(d.catalog.publications(), [], "settled TV publications");
      },
    });
    restored();
    expect(tv.stats).toMatchObject({ scans: scans + 1, searches: 1, snatches: 1, probes: 1 });
  }
}
