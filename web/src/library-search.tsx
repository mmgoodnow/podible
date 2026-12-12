import { useEffect, useState } from "react";
import { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import type { inferRouterOutputs } from "@trpc/server";
import type { AppRouter } from "../../src/trpc";
import { bookCoverSources, Failure, ResultArtwork, useAddBook, type BookCandidate } from "./books";
import { useAcquisitionEvents } from "./acquisition-events";
import { Link } from "./router";
import { useTRPC } from "./rpc";
import { movieBadge, tvBadge } from "./screen-status";
import { isExactTitle, matchesSearch, prepareSearch, rankSearchHits, type SearchHit, type SearchMedia } from "./search-relevance";
import "./library-search.css";

export type LibraryFilter = "all" | "books" | "movies" | "tv";
type Result = SearchHit & {
  byline?: string;
  status?: string;
  art: string[];
} & ({ href: string; candidate?: never } | { href?: never; candidate: BookCandidate });

const pageSize = 18;
const bookPageSize = 48;
const catalogOptions = { staleTime: 10 * 60_000, retry: false, trpc: { abortOnUnmount: true } } as const;
const labels: Record<SearchMedia, string> = { book: "Book", movie: "Movie", tv: "TV series" };
const bookYear = (date?: string | null) => date ? Number(date.slice(0, 4)) || null : null;
const art = (url?: string | null) => url ? [url] : [];

function ResultDetails({ result }: { result: Result }) {
  return <>
    <ResultArtwork className="library-search-art" sources={result.art}
      fallback={result.media === "book" ? [...result.title][0] ?? "B" : result.media === "movie" ? "Film" : "TV"} />
    <div className="library-search-copy">
      <p className="library-search-meta">{labels[result.media]}{result.year != null && <> &middot; {result.year}</>}</p>
      <h3>{result.title}</h3>
      {result.byline && <p className="library-search-byline">{result.byline}</p>}
      {result.status && <p className="library-search-status" data-local={result.local}>{result.status}</p>}
    </div>
  </>;
}

function CatalogBookResult({ result }: { result: Result & { candidate: BookCandidate } }) {
  const add = useAddBook();
  return <article className="library-search-card">
    <ResultDetails result={result} />
    <button className="secondary library-search-add" disabled={add.isPending || add.isSuccess}
      aria-label={`Add to library: ${result.title}`} onClick={() => add.mutate({ openLibraryKey: result.candidate.openLibraryKey })}>
      {add.isPending ? "Adding..." : add.isSuccess ? "Added" : "Add to library"}
    </button>
    {add.isError && <div className="library-search-action-note"><Failure error={add.error} /></div>}
    {add.isSuccess && !add.data.book && <p className="library-search-action-note" role="status">Added. Acquisition is queued.</p>}
  </article>;
}

export function LibrarySearch({ query, media, initialPage }: {
  query: string; media: LibraryFilter;
  initialPage?: inferRouterOutputs<AppRouter>["library"]["bootstrap"];
}) {
  const trpc = useTRPC();
  const cache = useQueryClient();
  const search = prepareSearch(query);
  const lookup = search.lookup;
  const booksShown = media === "all" || media === "books";
  const moviesShown = media === "all" || media === "movies";
  const tvShown = media === "all" || media === "tv";
  const screenShown = moviesShown || tvShown;
  const [settled, setSettled] = useState("");
  const [expanded, setExpanded] = useState({ key: "", count: pageSize });
  const viewKey = JSON.stringify([query, media]);
  const visible = expanded.key === viewKey ? expanded.count : pageSize;
  useEffect(() => {
    const timer = setTimeout(() => setSettled(lookup), 350);
    return () => clearTimeout(timer);
  }, [lookup]);
  const catalogEligible = lookup.length >= 2 && Boolean(search.words);
  const catalogReady = catalogEligible && settled === lookup;

  const listOptions = trpc.library.list.infiniteQueryOptions({ q: lookup, limit: bookPageSize }, {
    enabled: booksShown, getNextPageParam: page => page.nextCursor, trpc: { abortOnUnmount: true },
  });
  const books = useInfiniteQuery({
    ...listOptions,
    initialData: initialPage?.q === lookup ? {
      pages: [initialPage.library], pageParams: [listOptions.initialPageParam],
    } : undefined,
  });
  const movies = useQuery(trpc.requests.list.queryOptions({}, { enabled: moviesShown }));
  const tv = useQuery(trpc.tv.requestCards.queryOptions({}, { enabled: tvShown }));
  const published = useQuery(trpc.catalog.available.queryOptions({ query: lookup, limit: 50 },
    { enabled: screenShown, trpc: { abortOnUnmount: true } }));
  useAcquisitionEvents(screenShown, () => {
    if (moviesShown) void cache.invalidateQueries({ queryKey: trpc.requests.list.pathKey() });
    if (tvShown) void cache.invalidateQueries({ queryKey: trpc.tv.requestCards.pathKey() });
    void cache.invalidateQueries({ queryKey: trpc.catalog.available.pathKey() });
  });
  const movieStatus = useQuery(trpc.movies.status.queryOptions({}, { enabled: moviesShown && catalogReady, staleTime: 60_000 }));
  const remoteBooks = useQuery(trpc.openlibrary.search.queryOptions({ q: lookup, limit: 20 },
    { ...catalogOptions, enabled: booksShown && catalogReady }));
  const remoteMovies = useQuery(trpc.movies.search.queryOptions({ query: lookup },
    { ...catalogOptions, enabled: moviesShown && catalogReady && movieStatus.data?.catalogConfigured === true }));
  const remoteTv = useQuery(trpc.tv.search.queryOptions({ query: lookup },
    { ...catalogOptions, enabled: tvShown && catalogReady }));

  const hits: Result[] = [];
  if (booksShown) {
    for (const book of books.data?.pages.flatMap(page => page.items) ?? []) {
      hits.push({ key: `book:${book.id}`, media: "book", local: true, title: book.title, author: book.author,
        byline: book.author, year: bookYear(book.publishedAt), art: art(book.coverUrl), status: "In library", href: `/book/${book.id}` });
    }
    if (catalogReady) for (const book of remoteBooks.data?.results ?? []) {
      const hit = { media: "book" as const, title: book.title, author: book.author,
        aliases: book.editionTitle ? [book.editionTitle] : [], byline: book.editionTitle ? `${book.editionTitle} / ${book.author}` : book.author,
        year: bookYear(book.publishedAt), art: bookCoverSources(book) };
      hits.push(book.libraryBookId ? { ...hit, key: `book:${book.libraryBookId}`, local: true,
        status: "In library", href: `/book/${book.libraryBookId}` }
        : { ...hit, key: `book:${book.openLibraryKey}`, local: false, candidate: book });
    }
  }
  if (moviesShown) {
    const publishedMovies = published.data?.movies ?? [];
    const publishedIds = new Set(publishedMovies.map(movie => movie.tmdbId));
    const own = [...movies.data?.requests ?? []].sort((a, b) => Number(b.available) - Number(a.available));
    for (const request of own) {
      const movie = request.movie;
      if (request.state === "withdrawn" || (!request.available && publishedIds.has(movie.tmdbId)) ||
        !matchesSearch(search, { ...movie, aliases: [movie.originalTitle] })) continue;
      hits.push({ ...movie, key: `movie:${movie.tmdbId}`, media: "movie", local: true, aliases: [movie.originalTitle],
        art: art(movie.posterUrl), status: movieBadge(request).label, href: `/movies/${movie.tmdbId}` });
    }
    for (const movie of publishedMovies) {
      hits.push({ ...movie, key: `movie:${movie.tmdbId}`, media: "movie", local: true, aliases: [movie.originalTitle],
        art: art(movie.posterUrl), status: "Ready in Plex", href: `/movies/${movie.tmdbId}` });
    }
    if (catalogReady && movieStatus.data?.catalogConfigured) for (const movie of remoteMovies.data?.results ?? []) {
      hits.push({ ...movie, key: `movie:${movie.tmdbId}`, media: "movie", local: false, aliases: [movie.originalTitle],
        art: art(movie.posterUrl), href: `/movies/${movie.tmdbId}` });
    }
  }
  if (tvShown) {
    for (const entry of published.data?.tv ?? []) {
      hits.push({ ...entry, key: `tv:${entry.tmdbId ?? entry.key}`, media: "tv", local: true, art: art(entry.posterUrl),
        status: `${entry.availableEpisodes} episode${entry.availableEpisodes === 1 ? "" : "s"} ready in Plex`, href: `/tv/library/${entry.entryId}` });
    }
    const own = [...tv.data?.requests ?? []].sort((a, b) => b.availableEpisodes - a.availableEpisodes);
    for (const request of own) {
      const entry = request.entry;
      if (!matchesSearch(search, entry)) continue;
      hits.push({ ...entry, key: `tv:${entry.tmdbId ?? entry.key}`, media: "tv", local: true, art: art(entry.posterUrl),
        status: tvBadge(request).label, href: `/tv/library/${request.entryId}` });
    }
    if (catalogReady) for (const entry of remoteTv.data?.results ?? []) {
      hits.push({ ...entry, key: `tv:${entry.tmdbId}`, media: "tv", local: false, aliases: [entry.originalTitle],
        art: art(entry.posterUrl), href: `/tv/${entry.tmdbId}` });
    }
  }

  const results = rankSearchHits(search, hits, (preferred, duplicate) => ({
    ...preferred, art: [...new Set([...preferred.art, ...duplicate.art])],
  }));
  const pending: string[] = [];
  const notices = [];
  const report = (name: string, query: { isPending: boolean; error: { message: string } | null; refetch: () => unknown }) => {
    if (query.isPending) pending.push(name);
    if (query.error) notices.push(<Failure key={name} error={{ message: `${name}: ${query.error.message}` }} retry={() => void query.refetch()} />);
  };
  if (booksShown) report("library books", books);
  if (moviesShown) report("movie requests", movies);
  if (tvShown) report("TV requests", tv);
  if (screenShown) report("published movies and TV", published);
  if (catalogReady) {
    if (booksShown) report("book catalog", remoteBooks);
    if (moviesShown) {
      if (movieStatus.isPending || movieStatus.isError) report("movie catalog", movieStatus);
      else if (movieStatus.data?.catalogConfigured) report("movie catalog", remoteMovies);
      else notices.push(<p className="muted" key="movie-setup">Movie catalog is not configured.</p>);
    }
    if (tvShown) {
      report("TV catalog", remoteTv);
      if (remoteTv.data?.unavailableReason) notices.push(<p className="muted" key="tv-setup">{remoteTv.data.unavailableReason}</p>);
    }
  }
  const waiting = catalogEligible && !catalogReady;
  const exact = results[0] && isExactTitle(search, results[0]) &&
    !results.slice(1).some(hit => isExactTitle(search, hit)) ? results[0] : null;
  return <section className="library-search-results" aria-labelledby="library-search-title">
    <div className="library-search-heading">
      <h2 id="library-search-title">Search results</h2>
      <p role="status">
        {results.length > 0 && `${results.length} match${results.length === 1 ? "" : "es"}`}
        {pending.length > 0 && <>{results.length > 0 && " / "}Checking {pending.join(", ")}...</>}
        {waiting && <>{results.length > 0 || pending.length > 0 ? " / " : ""}Catalog search pending...</>}
        {!results.length && !pending.length && !waiting && (notices.length ? "No matches from available sources." : "No matches found.")}
      </p>
    </div>
    {notices}
    {!results.length && !waiting && !pending.length && !notices.length && <p className="muted">
      {media !== "all" ? "Try All to search across books, movies and TV." :
        catalogEligible ? "Try a shorter title, an author, or a different spelling." : "Type at least two characters to search catalogs."}
    </p>}
    {results.length > 0 && <ol className="library-search-list" role="list">
      {results.slice(0, visible).map(result => <li key={result.key} className={result === exact ? "exact-title" : undefined}>
        {result.href !== undefined ? <Link className="library-search-card library-search-link" href={result.href}>
          <ResultDetails result={result} />
          <span className="result-open" aria-hidden="true">
            {result === exact && <span>{result.media === "tv" && !result.local ? "Choose seasons" : "View details"}</span>}
            <svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" strokeWidth="1.6"><path d="m6 3 6 6-6 6"/></svg>
          </span>
        </Link> : <CatalogBookResult result={result} />}
      </li>)}
    </ol>}
    <div className="library-search-more">
      {results.length > visible && <button className="secondary" onClick={() => setExpanded({ key: viewKey, count: visible + pageSize })}>Show more results</button>}
      {booksShown && books.hasNextPage && <button className="secondary" disabled={books.isFetchingNextPage}
        onClick={() => { setExpanded({ key: viewKey, count: Math.max(visible, results.length + bookPageSize) }); void books.fetchNextPage(); }}>
        {books.isFetchingNextPage ? "Loading library books..." : "Load more library books"}
      </button>}
      {((moviesShown && published.data?.movieTruncated) || (tvShown && published.data?.tvTruncated)) &&
        <p className="muted">More library matches may exist. Refine your search to narrow the results.</p>}
    </div>
  </section>;
}
