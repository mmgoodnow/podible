import type { BooksRepo } from "../repo";
import path from "node:path";
import { type EvictionPolicy, retireLinks, videoMount } from "./eviction";
import { retentionDigest } from "./retention-filesystem";
import { exactSeason, verifiedEpisodeHistory, seasonBudget, seasonSeeds, TvRetentionService, type TvRetentionAdapters } from "./tv-retention";
import { observeIndependentSeeds } from "./retention-seeds";
import { createTvRetentionPlexReader } from "./tv-retention-plex";
import { tvEvictionKey } from "./tv-retention-repo";
import { tvRoots, tvViewEntries } from "../tv/publication";

const plex = createTvRetentionPlexReader();

export function seasonPolicy(repo: BooksRepo, id:string, adapters: TvRetentionAdapters = {}): EvictionPolicy {
  const repository = adapters.repository ?? repo.tvRetention;
  const eviction = repository.eviction(id);
  if (!eviction) throw new Error("TV eviction does not belong to this durable job");
  const plan = eviction.plan, root = repo.readSettings()?.tv.managedRoot;
  if (!root) throw new Error("TV storage configuration missing");
  const contentRoot = path.join(root, "objects");
  const budget = () => seasonBudget(adapters);
  return {
    reservation: eviction, intentRevision: plan.intentRevision, intent: () => repo.retention.get(tvEvictionKey(plan)),
    demandChanged: () => repository.demandChanged(plan),
    mount: videoMount(repo,root,"tv"), checkpoint: "tv-retention", directory: ".podible-tv-retention",
    afterCheckpoint: adapters.afterCheckpoint, reclaimableAllocation: adapters.reclaimableAllocation, observeDisk: adapters.observeDisk,
    digest: name => retentionDigest(name, budget()),
    checkProof(file, sha256) {
      if (!plan.seedProofs.some(proof => proof.fileId === file.id && proof.sha256 === sha256))
        throw new Error("TV object changed during durable proof");
    },
    assertCurrent: () => repository.assert(plan.id),
    removalFence: effect => repository.withFence(plan.id, effect),
    retireView: fence => retireLinks(plan,contentRoot,path.join(root,"views","plex","tv"),fence),
    safety: {
      kind: "independent", scope: "member",
      async inventory() {
        const membership = await new TvRetentionService(repo, adapters).membership(plan.work, plan.scope);
        if (!membership.fullyAired || !exactSeason(membership, plan.work.key, plan.episodes))
          throw new Error("Whole TV season membership changed");
      },
      seeds: (objects, file) => observeIndependentSeeds(seasonSeeds, { root, objects,
        downloads: plan.downloads.filter(d => d.fileIds.includes(file.id)).map(d => ({ ...d, fileIds: [file.id] })),
        memberProofs: plan.seedProofs.filter(proof => proof.fileId === file.id), budget: budget(), transmission: adapters.transmission }),
      async playback() {
        const settings = repo.readSettings()!;
        const watch = await (adapters.watchHistory ?? plex)({ tvdbId: plan.work.tvdbId ?? 0,
          episodes: plan.episodes.map(episode => ({ ...episode, providerId: /^tvdb:([1-9]\d*)$/.exec(episode.key)?.[1] ?? "" })),
          plexUrl: settings.movies.plexUrl, plexToken: settings.movies.plexToken, plexSectionId: settings.tv.plexSectionId });
        return watch.state === "watched" && watch.activePlayback === "none" && verifiedEpisodeHistory(watch, plan.episodes, Date.now());
      },
    },
    resource:tvEvictionKey(plan),
    restore:present => repository.restoreSelection(plan,present),
    selectedEntries() {
      const settings = repo.readSettings()!;
      return tvViewEntries(repo.tv, tvRoots(root, settings.tv.plexViewPath),
        { targetId: plan.scope.targetId, includeStaged: false });
    },
  };
}
