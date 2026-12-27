import { bookFormats } from "@podible/application/formats";
import type { AutoAcquireOptions } from "@podible/application/book-search";
import type { AppSettings } from "@podible/application/settings-schema";
import { IndexerSearchError } from "@podible/application/providers";
import { rankSearchResults } from "@podible/books/selection";
import type { MediaType } from "../app-types";
import type { LibraryStore } from "../db/library-store";
import { searchInventory } from "../media/indexer-discovery";
import type { IndexerSearchBatch, SearchOptions } from "../media/indexer-gateway";

type SearchRequest = {
  query: string;
  media: MediaType;
};

export async function runSearch(settings: AppSettings, request: SearchRequest) {
  const batch = await runSearchBatch(settings, request);
  if (!batch.results.length && batch.failures.length) throw new IndexerSearchError(batch.failures);
  return rankSearchResults(request.query,request.media,batch.results).map(entry=>entry.result);
}

export async function runSearchBatch(settings: AppSettings, request: SearchRequest, options?: SearchOptions): Promise<IndexerSearchBatch> {
  return searchInventory(settings,request.media,request.query,options);
}

export function admitBookFormats(repo: Pick<LibraryStore,"admit">, bookId:number, media:MediaType[] = [...bookFormats],
  options:AutoAcquireOptions = {}, intent:"ensure" | "attempt" = "ensure") {
  const {primary,all} = repo.admit({kind:"book",bookId,formats:media,options,intent});
  return {acquisitionId:primary?.acquisition.id ?? null, acquisitionIds:all.map(row=>row.acquisition.id)};
}
