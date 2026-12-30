import type { TorrentClient } from "../media/torrent-client";
import type { MetainfoFetcher, ReleaseSearch } from "../media/offers";
import type { probeVideo } from "../media/probe-video";
import type { TvLibrary } from "./publication";
import type { TvEntry, TvEpisode } from "./types";
import type { TvCatalog } from "./catalog";

export type TvServices = {
  search(entry: TvEntry, query?: string, episodes?: TvEpisode[]): Promise<ReleaseSearch>;
  client: TorrentClient;
  library: TvLibrary;
  fetchMetainfo: MetainfoFetcher;
  probe: typeof probeVideo;
  seasonCatalog?: Pick<TvCatalog, "resolve">;
  timing?: { stallMs?: number; plexAttempts?: number; plexRetryMs?: number };
};
