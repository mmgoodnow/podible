import { useEffect, useState } from "react";
import { useIsFetching, useQuery, useQueryClient } from "@tanstack/react-query";
import type { inferRouterOutputs } from "@trpc/server";
import type { AppRouter } from "../../src/trpc";
import { AddCandidate, bookCoverSources, BookLabel, useBookPage, Failure, ResultArtwork, useAddBook, type BookCandidate } from "./books";
import { useViewer } from "./viewer";
import { Link, navigate, useLocation } from "./router";
import { useTRPC } from "./rpc";
import { isExactTitle, matchesSearch, prepareSearch, rankSearchHits, type LibraryFilter, type SearchHit, type SearchMedia } from "./search-relevance";
import "./library-search.css";

type Result = SearchHit & {
  byline?: string;
  status?: React.ReactNode;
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

export function Catalog({ movies = false }: { movies?: boolean }) {
  const trpc = useTRPC();
  const cache = useQueryClient();
  const q = new URLSearchParams(useLocation().split("?")[1]).get("q") ?? "";
  const [draft, setDraft] = useState(q);
  const books = useQuery(trpc.openlibrary.search.queryOptions({ q, limit: 30 }, { enabled: !movies && !!q }));
  const queryKey = movies ? trpc.movies.search.pathKey() : trpc.openlibrary.search.pathKey();
  const busy = useIsFetching({ queryKey }) > 0;
  return <>
    <div className="library-toolbar"><h1>{movies ? "Movies" : "Find books"}</h1></div>
    <form className="movie-search" onSubmit={event => {
      event.preventDefault();
      const query = draft.trim();
      if (query === q) void cache.invalidateQueries({ queryKey });
      else navigate((movies ? "/movies?" : "/add?") + new URLSearchParams({ q: query }), { replace: movies });
    }}>
      <label className="search">
        {movies ? "Search movies" : "Search the book catalog"}
        <input type="search" value={draft} required maxLength={200}
          placeholder={movies ? "Movie title" : "Title or author"}
          onChange={event => setDraft(event.target.value)} />
      </label>
      <button disabled={busy || !draft.trim()} aria-busy={busy}>
        {busy ? "Searching..." : movies ? "Search" : "Search books"}
      </button>
    </form>
    {movies ? q && <LibrarySearch query={q} media="movies" submitted /> :
      !q ? null : books.isPending ? <p role="status">Searching Open Library...</p> :
      books.isError ? <Failure error={books.error} retry={() => void books.refetch()} /> : <>
        <p className="results-label">{books.data.results.length} matches for <strong>{q}</strong></p>
        {books.data.results.length
          ? books.data.results.map(candidate => <AddCandidate key={candidate.openLibraryKey} candidate={candidate} />)
          : <p>No books found.</p>}
      </>}
  </>;
}

export function LibrarySearch({ query, media, initialPage, submitted }: {
  submitted?: boolean;
  query: string; media: LibraryFilter;
  initialPage?: inferRouterOutputs<AppRouter>["library"]["bootstrap"];
}) {
  const trpc = useTRPC();
  const search = prepareSearch(query);
  const lookup = submitted ? query : search.lookup;
  const { moviesShown, tvShown, booksShown, cards, claim, published, movies, tv, books: claims } = useViewer(media, lookup);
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
  const catalogReady = submitted || (catalogEligible && settled === lookup);

  const books = useBookPage(lookup, booksShown, initialPage);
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
        byline: book.author, year: bookYear(book.publishedAt), art: art(book.coverUrl),
        status: <BookLabel book={book} claim={claim} />, href: `/book/${book.id}` });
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
  for (const card of cards) {
    if (card.matchedCatalog || matchesSearch(search, card))
      hits.push({ ...card, local: true, art: art(card.posterUrl), status: card.badge.label });
  }
  if (moviesShown) {
    if (catalogReady && movieStatus.data?.catalogConfigured) for (const movie of remoteMovies.data?.results ?? []) {
      hits.push({ ...movie, key: `movie:${movie.tmdbId}`, media: "movie", local: false, aliases: [movie.originalTitle],
        art: art(movie.posterUrl), href: `/movies/${movie.tmdbId}` });
    }
  }
  if (tvShown) {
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
  if (booksShown) {
    report("library books", books);
    report("book requests", claims);
  }
  if (moviesShown) report("movie requests", movies);
  if (tvShown) report("TV requests", tv);
  if (screenShown) report("published movies and TV", published);
  if (catalogReady) {
    if (booksShown) report("book catalog", remoteBooks);
    if (moviesShown) {
      if (movieStatus.isPending || movieStatus.isError) report("movie catalog", movieStatus);
      else if (movieStatus.data?.catalogConfigured) report("movie catalog", remoteMovies);
      else notices.push(<p className="muted" key="movie-setup">Movie catalog is not configured. Ask an administrator to configure the TMDB credential.</p>);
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
