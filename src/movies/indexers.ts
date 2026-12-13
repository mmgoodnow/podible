import { ProwlarrDiscovery, type DiscoveredIndexer } from "../media/prowlarr";
import { IndexerGateway, indexerGateway, type SearchOptions } from "../media/indexer-gateway";
import type { Movie } from "./types";
import { videoSearchResult, ReleaseIndexerError, type ReleaseSearch } from "../media/offers";
/** Books, movies and RSS use the same transport, response bounds and provider cooldowns. */
export class MovieIndexers {
  private gateway: IndexerGateway;
  constructor(
    private sources: DiscoveredIndexer[],
    fetcher?: (url: string, init?: RequestInit) => Promise<Response>,
  ) {
    this.gateway = fetcher
      ? new IndexerGateway((url, init) => fetcher(url.href, init))
      : indexerGateway;
  }
  updateSources(sources: DiscoveredIndexer[]) {
    this.sources = sources;
  }
  async search(movie: Movie, query?: string, options?: SearchOptions): Promise<ReleaseSearch> {
    if (!this.sources.length)
      throw new ReleaseIndexerError("No indexers are configured", 60_000, false);
    const q = query?.trim() || (movie.title + (movie.year ? " " + movie.year : ""));
    const batch = await this.gateway.search(this.sources, q, "movie", { limit: 100, ...options });
    return videoSearchResult(batch, this.sources.length);
  }
}

export class DiscoveredMovieIndexers {
  private searcher: MovieIndexers;
  constructor(
    private discovery: Pick<ProwlarrDiscovery, "sources">,
    fetcher?: ConstructorParameters<typeof MovieIndexers>[1],
  ) {
    this.searcher = new MovieIndexers([], fetcher);
  }
  async search(movie: Movie, query?: string, options?: SearchOptions) {
    try {
      this.searcher.updateSources(await this.discovery.sources("movie"));
    } catch {
      throw new ReleaseIndexerError(
        "Prowlarr indexer discovery is temporarily unavailable",
        60_000,
      );
    }
    return this.searcher.search(movie, query, options);
  }
}
