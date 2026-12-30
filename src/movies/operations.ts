import type { MovieCatalog } from "./catalog";
import type { Movie } from "./types";
import type { MetainfoFetcher, ReleaseSearch } from "../media/offers";
import type { TorrentClient } from "../media/torrent-client";
import type { MovieLibrary } from "./publication";
import type { VideoProbe } from "@podible/video/facts";

/** Integration seams are server-only; never populated from RPC input. */
export type MovieServices = {
  catalog: MovieCatalog;
  search(movie: Movie, query?: string): Promise<ReleaseSearch>;
  client: TorrentClient;
  library: MovieLibrary;
  fetchMetainfo: MetainfoFetcher;
  probe(file: string): Promise<VideoProbe>;
  timing?: {
    stallMs?: number;
    plexAttempts?: number;
    plexRetryMs?: number;
  };
};
