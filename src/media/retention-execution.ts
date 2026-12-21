import type { RetentionRepo } from "./retention-repo";
import type { TvRetentionAdapters } from "./tv-retention";
import type { FamilyAdapter, FamilyIdentity } from "@podible/application/formats";
import { verifiedUsage } from "@podible/engine/retention";
import path from "node:path";
import { movieProjection, reconcileMovieView } from "../movies/publication";
import { RetentionService, movieHistory } from "./retention-service";
import { executeFileEviction, videoMount, type EvictionPolicy } from "./eviction";
import { retentionAdapters, retentionConfiguration, type RetentionAdapters } from "./retention-policy";
import { films, freshWatch, seasons } from "./library-pressure";
import { seasonPolicy } from "./season-policy";
import { editionEvidence, holdings, holdingPolicy, orderedEvidence, type HoldingEvidence } from "./book-pressure";

type Film = Parameters<typeof films>[0];
type MoviePolicy = Film["repo"] & {
  movies: Parameters<typeof movieProjection>[0];
  retention: Pick<RetentionRepo, "eviction" | "reconcileDemand" | "assertEviction" | "withEvictionFence" | "restoreMovie">;
};

function moviePolicy(repo: MoviePolicy, id: string, adapters: RetentionAdapters): EvictionPolicy {
  const eviction = repo.retention.eviction(id);
  if (!eviction) throw new Error("Unknown eviction plan");
  const { plan } = eviction, configuration = retentionConfiguration(repo);
  const root = path.join(configuration.movies.managedRoot, "objects");
  const roots = { contentRoot: root, viewRoot: path.join(configuration.movies.managedRoot, "views", "plex", "movies"),
    serverViewRoot: configuration.movies.plexViewPath };
  const actionAdapters = retentionAdapters({ ...adapters, watchHistory: adapters.watchHistory ?? freshWatch });
  const service = new RetentionService(repo, actionAdapters);
  const target = repo.movies.target(plan.targetId), movie = target && repo.movies.movie(target.movie_id);
  if (!movie) throw new Error("Movie identity is unavailable");
  return {
    reservation: eviction, intentRevision: plan.intentRevision, intent: () => repo.retention.reconcileDemand(plan.id),
    mount: videoMount(repo,configuration.movies.managedRoot,"movies",() => repo.readSettings()?.movies.managedRoot), checkpoint: "retention", directory: ".podible-retention",
    afterCheckpoint: adapters.afterCheckpoint, observeDisk: adapters.observeDisk,
    reclaimableAllocation: actionAdapters.reclaimableAllocation,
    assertCurrent: () => repo.retention.assertEviction(plan.id),
    removalFence: effect => repo.retention.withEvictionFence(plan.id, effect),
    async retireView(_fence, active) { await reconcileMovieView(repo.movies, roots, active); },
    selectedEntries() {
      const selected = repo.movies.target(plan.targetId)?.active_version_id;
      return selected === plan.activeVersionId ? movieProjection(repo.movies, roots, plan.targetId, selected).entries : [];
    },
    safety: {
      kind: "independent", scope: "set",
      inventory: () => service.assertInventory(plan.targetId),
      seeds: objects => service.seedEvidence(plan.targetId, configuration.movies.managedRoot, objects),
      async playback() {
        const watch = await movieHistory(configuration.movies, actionAdapters.watchHistory!, movie, true);
        return watch.state === "watched" && watch.activePlayback === "none" &&
          verifiedUsage({ ...watch, history:[watch], now:adapters.now?.() ?? Date.now() });
      },
    },
    resource:{namespace:"movie-target",id:String(plan.targetId)},
    restore:present => repo.retention.restoreMovie(plan,present),
  };
}

type Cleanup = {
  registrations: readonly FamilyIdentity[];
  journal: Parameters<typeof executeFileEviction>[0];
  seasons: Parameters<typeof seasons>[0];
  films: Film & { repo: MoviePolicy };
  holdings: Parameters<typeof holdings>[0];
  movies: RetentionAdapters;
  tv: TvRetentionAdapters;
};

export function runRetentionCleanup(work: Cleanup, job: Parameters<typeof executeFileEviction>[1]) {
  const { journal: ctx, movies: adapters } = work;
  type Source = Parameters<typeof executeFileEviction>[2]["sources"][number];
  // Several independent pressure sources can share one persisted namespace.
  // Resume by the exact family of the reservation, never by collection order.
  const items = new Map<string,HoldingEvidence>();
  const itemJournal:Source = {
    namespaces:["item"],
    pressure: () => [...items.values()].map(source => holdings(work.holdings,source,adapters)),
    load: id => holdingPolicy(work.holdings,id,adapters,items),
  };
  function bindHolding(source:HoldingEvidence) {
    if (items.has(source.family)) throw Error("Ambiguous removal family");
    items.set(source.family,source);
    return itemJournal;
  }
  const policy:Record<FamilyAdapter,(storageFamily:string) => Source> = {
    book: family => bindHolding(editionEvidence(work.holdings,family)),
    ordered: family => bindHolding(orderedEvidence(work.holdings,family)),
    tv: () => ({
      namespaces: ["tv-season", "tv-target"],
      pressure: () => seasons(work.seasons, job.id, work.tv),
      load: id => seasonPolicy(work.seasons.repo, id, work.tv),
    }),
    movie: () => ({
      namespaces: ["movie-target"],
      pressure: () => films(work.films, adapters),
      load: id => moviePolicy(work.films.repo, id, adapters),
    }),
  };
  const sources = new Set(work.registrations.map(entry => policy[entry.adapter](entry.storageFamily)));
  return executeFileEviction(ctx, job, {afterCheckpoint:adapters.afterCheckpoint, sources:[...sources]});
}
