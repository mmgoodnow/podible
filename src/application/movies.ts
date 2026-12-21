import { policyForMovieVersion } from "@podible/movies/versions";
import type { VideoQualityPolicy } from "@podible/video/quality";
import type { MovieRequestView } from "../movies/contracts";
import type { AvailableMovie, CatalogMovie, MoviePageExtras } from "../movies/types";
import { ApplicationError } from "./error";

type MovieId = { tmdbId: number };
type Lookup = {
  saved(tmdbId: number): CatalogMovie | null;
  fetchMovie(tmdbId: number): Promise<CatalogMovie>;
};
type RequestId = { requestId: number };
type View = { view(): MovieRequestView };
type Transaction = { transaction(run: () => MovieRequestView): MovieRequestView };

export function movieStatus(d: {
  availability(): { injected: boolean; tmdb: boolean; seerr: boolean; library: boolean; agent: boolean; indexer: boolean };
}) {
  const s = d.availability();
  return {
    catalogConfigured: s.injected || s.tmdb || s.seerr,
    acquisitionConfigured: s.injected || (s.library && s.agent && s.indexer),
  };
}

export async function searchMovies(d: { search(query: string): Promise<CatalogMovie[]> }, { query }: { query: string }) {
  return { results: await d.search(query) };
}

export async function getMovie(d: Lookup & {
  myRequests(tmdbId: number): MovieRequestView[];
  available(tmdbId: number): AvailableMovie["availableCopies"];
}, { tmdbId }: MovieId) {
  const movie = d.saved(tmdbId) ?? await d.fetchMovie(tmdbId);
  const availableCopies = d.available(tmdbId);
  return { movie, requests: d.myRequests(tmdbId), availableInLibrary: availableCopies.length > 0, availableCopies };
}

export function moviePageExtras(d: { extras(tmdbId: number): Promise<MoviePageExtras | null> }, { tmdbId }: MovieId) {
  return d.extras(tmdbId);
}

export async function requestMovie(d: Lookup & Transaction & {
  qualityPolicy(): VideoQualityPolicy;
  claim(movie: CatalogMovie, policy: VideoQualityPolicy): View & { admitInitial(): void };
}, { tmdbId, version }: MovieId & { version?: Parameters<typeof policyForMovieVersion>[1] }) {
  const movie = d.saved(tmdbId) ?? await d.fetchMovie(tmdbId);
  const request = d.transaction(() => {
    const base = d.qualityPolicy();
    const claim = d.claim(movie, version ? policyForMovieVersion(base, version) : base);
    claim.admitInitial();
    return claim.view();
  });
  return { request };
}

export function listMovieRequests(d: { myRequests(): MovieRequestView[] }) {
  return { requests: d.myRequests() };
}

type Owned<T> = { mine(id: number): T | null };
function owned<T>(d: Owned<T>, id: number) {
  const request = d.mine(id);
  if (!request) throw new ApplicationError(-32003, "Movie request not found");
  return request;
}

export function getMovieRequest(d: Owned<View>, { requestId }: RequestId) {
  return { request: owned(d, requestId).view() };
}

type Active = View & { withdrawn: boolean };
export function retryMovieRequest(d: Owned<Active & { retry(): void }>, { requestId }: RequestId) {
  const request = owned(d, requestId);
  if (request.withdrawn)
    throw new ApplicationError(-32602, "Request was withdrawn; request the movie again to resume");
  request.retry();
  return { request: request.view() };
}

export function checkMovieUpgrade(d: Owned<Active & { checkUpgrade(): void }>, { requestId }: RequestId) {
  const request = owned(d, requestId);
  if (request.withdrawn) throw new ApplicationError(-32602, "Request was withdrawn");
  request.checkUpgrade();
  return { request: request.view() };
}

export function withdrawMovieRequest(d: Owned<View & { withdraw(): void }>, { requestId }: RequestId) {
  const request = owned(d, requestId);
  request.withdraw();
  return { request: request.view() };
}

type Search = {
  searchId: string;
  warnings: string[];
  offers: { title: string; provider: string; sizeBytes: number | null; seeders: number | null }[];
};
export async function searchMovieReleases(d: Owned<{
  searchAndReference(query?: string): Promise<Search>;
}>, { requestId, query }: RequestId & { query?: string }) {
  const { searchId, warnings, offers } = await owned(d, requestId).searchAndReference(query);
  return { searchId, warnings, results: offers.map((offer, index) => ({ index, ...offer })) };
}

export function selectMovieRelease(d: Transaction & Owned<Active & {
  selection(searchId: string, index: number): { admit(): { shared: boolean } } | null;
}>, { requestId, searchId, resultIndex }: RequestId & { searchId: string; resultIndex: number }) {
  const request = owned(d, requestId);
  if (request.withdrawn) throw new ApplicationError(-32602, "Request was withdrawn");
  const selection = request.selection(searchId, resultIndex);
  if (!selection)
    throw new ApplicationError(-32602, "Release search expired or is not accessible; search again");
  return { request: d.transaction(() => {
    if (selection.admit().shared)
      throw new ApplicationError(-32602, "An acquisition is already in progress for this movie");
    return request.view();
  }) };
}
