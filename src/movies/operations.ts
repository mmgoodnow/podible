import type { MovieCatalog } from "./catalog";
import type { VideoFacts, VideoQualityPolicy } from "@podible/video/quality";
import type { Movie } from "./types";
import type { MetainfoFetcher, ReleaseOffer, ReleaseSearch } from "../media/offers";
import type { TorrentClient } from "../media/torrent-client";
import type { MovieLibrary } from "./publication";
import type { VideoProbe } from "@podible/video/probe";

export type MovieSelection = {
  offerKey: string | null;
  facts: VideoFacts;
  reason: string;
  matchingOffers?: ReleaseOffer[];
  alternatives?: { offer:ReleaseOffer; review:{facts:VideoFacts;reason:string} }[];
};
export type MovieFileCandidate = {
  index: number;
  name: string;
  sizeBytes: number;
  probe: VideoProbe;
};
export interface MovieDecider {
  select(input: {
    movie: Movie;
    policy: VideoQualityPolicy;
    offers: ReleaseOffer[];
    current: VideoFacts | null;
    allowDecisions?: boolean;
  }): Promise<MovieSelection>;
  inspect(input: {
    movie: Movie;
    policy: VideoQualityPolicy;
    offer: Pick<ReleaseOffer, "key" | "title">;
    files: MovieFileCandidate[];
    selection: MovieSelection;
    allowDecisions?: boolean;
  }): Promise<{
    fileIndex: number | null;
    facts: Pick<VideoFacts, "identityVerified" | "source" | "cut" | "proper">;
    reason: string;
  }>;
}
/** Integration seams are server-only; never populated from RPC input. */
export type MovieServices = {
  catalog: MovieCatalog;
  search(movie: Movie, query?: string): Promise<ReleaseSearch>;
  decider: MovieDecider;
  client: TorrentClient;
  library: MovieLibrary;
  fetchMetainfo: MetainfoFetcher;
  probe(file: string): Promise<VideoProbe>;
  timing?: {
    pollMs?: number;
    stallMs?: number;
    plexAttempts?: number;
    plexRetryMs?: number;
  };
};
