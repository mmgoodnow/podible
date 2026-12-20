import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import type { BooksRepo } from "../repo";
import type { TorrentClient } from "../media/torrent-client";
import { managedTvTransmission } from "../media/managed-transmission";
import { cachedReleaseMetainfo, type MetainfoFetcher, type ReleaseSearch } from "../media/offers";
import { probeVideo } from "../media/probe-video";
import { createTvDecider, type TvDecider } from "./agents";
import { searchTvReleases } from "./indexers";
import { PlexTvLibrary } from "./plex";
import type { TvLibrary } from "./publication";
import type { TvEntry, TvEpisode } from "./types";
import type { TvCatalog } from "./catalog";

export type TvServices = {
  search(entry: TvEntry, query?: string, episodes?: TvEpisode[]): Promise<ReleaseSearch>;
  decider(entry: TvEntry, mode?: "feed-only"): TvDecider;
  client: TorrentClient;
  library: TvLibrary;
  fetchMetainfo: MetainfoFetcher;
  probe: typeof probeVideo;
  seasonCatalog?: Pick<TvCatalog, "resolve">;
  timing?: { stallMs?: number; plexAttempts?: number; plexRetryMs?: number };
};
export function configuredTvServices(settings: AppSettings, modelProvider: ModelProvider | undefined, repo: BooksRepo): TvServices {
  return {
    search: (entry, query, episodes) => searchTvReleases(settings, entry, query, { repo, modelProvider, episodes }),
    decider: (entry, mode) => createTvDecider(settings, modelProvider,
      mode === "feed-only" ? undefined : (query) => searchTvReleases(settings, entry, query, { repo, modelProvider }),
      offer => cachedReleaseMetainfo(repo, offer, "inspection")),
    client: managedTvTransmission(settings.tv.managedRoot),
    library: new PlexTvLibrary({ url: settings.movies.plexUrl, token: settings.movies.plexToken, sectionId: settings.tv.plexSectionId }),
    fetchMetainfo: (offer, purpose = "acquisition") => cachedReleaseMetainfo(repo, offer, purpose),
    probe: probeVideo,
  };
}
