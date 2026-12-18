import { IndexerGateway } from "../../src/media/indexer-gateway";
import { videoSearchResult } from "../../src/media/offers";
import type { DiscoveredIndexer } from "../../src/media/prowlarr";

export function movieSearch(sources: DiscoveredIndexer[] | (() => Promise<DiscoveredIndexer[]>),
  fetcher: (url:string, init?:RequestInit) => Promise<Response>) {
  const gateway = new IndexerGateway((url,init) => fetcher(url.href,init));
  return {
    async search(movie:{title:string}, query?:string) {
      const inventory = typeof sources === "function" ? await sources() : sources;
      return videoSearchResult(await gateway.search(inventory,query ?? movie.title,"movie"),inventory.length);
    },
  };
}
