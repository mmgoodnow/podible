import { useEffect, useRef } from "react";
import { useQuery } from "@tanstack/react-query";
import { useViewer, videoCard } from "./viewer";
import type { inferRouterOutputs } from "@trpc/server";
import type { AppRouter } from "../../src/trpc";
import { useTRPC } from "./rpc";
import { Failure, Library } from "./books";
import { Link, navigate, useLocation } from "./router";
import { ScreenCard } from "./screen-card";
import { ContentRail, RailBook } from "./content-rail";
import { LibrarySearch } from "./library-search";
import type { LibraryFilter as Media } from "./search-relevance";

const mediaTypes: Media[] = ["all", "books", "movies", "tv"];

export function UnifiedLibrary({ initialPage }: {
  initialPage?: inferRouterOutputs<AppRouter>["library"]["bootstrap"];
}) {
  const route = useLocation();
  const params = new URLSearchParams(route.split("?")[1]);
  const initialMedia = params.get("media") as Media;
  const q = params.get("q") ?? "";
  const media = mediaTypes.includes(initialMedia) ? initialMedia : "all";
  const field = useRef<HTMLInputElement>(null);
  function change(key: "q" | "media", value: string) {
    if (!value || (key === "media" && value === "all")) params.delete(key);
    else params.set(key, value);
    navigate(location.pathname + (params.size ? "?" + params : ""), { replace: true, scroll: false });
  }
  useEffect(() => {
    function shortcut(event: KeyboardEvent) {
      if (event.key !== "/" || event.metaKey || event.ctrlKey || event.altKey || event.defaultPrevented ||
          (event.target instanceof Element && event.target.closest("input, textarea, select, [contenteditable]"))) return;
      event.preventDefault();
      field.current?.focus();
      field.current?.select();
    }
    document.addEventListener("keydown", shortcut);
    return () => document.removeEventListener("keydown", shortcut);
  }, []);
  const query = q.trim();
  return <>
    <div className="shelf-tools">
      <h1>Library</h1>
      <div className="shelf-search">
        <svg width="20" height="20" viewBox="0 0 20 20" stroke="currentColor" fill="none" strokeWidth="1.7" aria-hidden="true"><circle cx="8.5" cy="8.5" r="6"/><path d="m13 13 5 5"/></svg>
        <input type="search" ref={field} aria-label="Search library and catalogs" aria-keyshortcuts="/"
          placeholder={media === "all" ? "Search books, movies and TV" : media === "tv" ? "Search TV shows" : "Search " + media}
          value={q} maxLength={200} onChange={e => change("q", e.target.value)}
          onKeyDown={event => { if (event.key === "Escape" && q) { event.preventDefault(); change("q", ""); } }} />
        {q ? <button type="button" aria-label="Clear search" onClick={() => { change("q", ""); field.current?.focus(); }}>&times;</button>
          : <kbd aria-hidden="true">/</kbd>}
      </div>
      <div className="media-filters" role="group" aria-label="Media type">
        {mediaTypes.map(m => <button className="secondary" key={m} aria-pressed={media === m} onClick={() => change("media", m)}>
          {m === "all" ? "All" : m === "tv" ? "TV" : m === "books" ? "Books" : "Movies"}
        </button>)}
      </div>
      {!query && <Link className="find-book" href="/add">Find a book</Link>}
    </div>
    {query ? <LibrarySearch query={query} media={media} initialPage={initialPage} /> : <LibraryBrowse initialPage={initialPage} media={media} />}
  </>;
}

function LibraryBrowse({ initialPage, media }: {
  initialPage?: inferRouterOutputs<AppRouter>["library"]["bootstrap"];
  media: Media;
}) {
  const trpc = useTRPC();
  const { cards, requested, claim, sources, published } = useViewer(media);
  const homeRails = media === "all";
  const recent = useQuery(trpc.catalog.recent.queryOptions({ limit: 12 }, { enabled: homeRails, staleTime: 60_000 }));
  const discovery = useQuery(trpc.catalog.discovery.queryOptions({}, { enabled: homeRails, staleTime: 10 * 60_000, retry: false }));
  const errors = sources.map((source, index) => source.isError &&
    <Failure key={index} error={source.error} retry={() => void source.refetch()} />);
  const loading = sources.some(source => source.isPending);
  if (media === "books") return <section className="media-section library-books" aria-label="Your books">
    <h2 className="visually-hidden">Books</h2>
    {errors}
    <Library initialPage={initialPage} claim={claim} />
  </section>;
  if (!homeRails) {
    const movie = media === "movies";
    const label = movie ? "Movie requests" : "TV requests";
    const ready = cards.filter(card => card.viewer.playable);
    const pending = cards.filter(card => !card.viewer.playable);
    const truncated = movie ? published.data?.movieTruncated : published.data?.tvTruncated;
    return <section className="media-section screen-shelf" aria-label={movie ? "Your movies" : "TV"}>
      <div className="screen-shelf__heading"><h2>{movie ? "Movies" : "TV"}</h2><span>{ready.length} available</span></div>
      {errors}
      <div className="screen-grid">{ready.map(videoCard)}</div>
      {pending.length > 0 && <section className="screen-requests" aria-label={label}>
        <div className="screen-shelf__heading"><h3>{label}</h3><span>{pending.length} not available</span></div>
        <div className="screen-grid">{pending.slice(0, 6).map(videoCard)}</div>
        {pending.length > 6 && <details className="screen-requests__more">
          <summary>Show all requests <span>{pending.length - 6} more</span></summary>
          <div className="screen-grid">{pending.slice(6).map(videoCard)}</div>
        </details>}
      </section>}
      {truncated && <p className="muted">Showing the first 50 published titles. Refine your search for more.</p>}
      {loading ? <p role="status">Loading library...</p> : !cards.length && <p className="muted">Search above to find and request titles.</p>}
    </section>;
  }
  const pending = cards.filter(card => card.viewer.outstanding);
  const books = requested.filter(book => book.viewer.outstanding);
  return <div className="home-rails">
      {(loading || pending.length + books.length > 0) && <ContentRail title="Your requests" variant="requests"
        loading={loading} more={{ href: "/requests", label: "All requests" }}>
        {loading ? [0, 1, 2, 3].map(i => <div key={i} className="content-rail__placeholder" aria-hidden="true" />)
          : <>
            {(["movie", "tv"] as const).map(kind => pending.filter(card => card.media === kind).slice(0, 10).map(videoCard))}
            {books.slice(0, 10).map(book => <RailBook key={book.id} book={book} />)}
          </>}
      </ContentRail>}
      {errors}
      {recent.isPending && <p role="status">Loading library...</p>}
      {recent.isError && <Failure error={recent.error} retry={() => void recent.refetch()} />}
      <div className="recent-shelves">
        {!!recent.data?.books.length && <ContentRail title="Newly added books" more={{ href: "/library?media=books", label: "All books" }}>
          {recent.data.books.map(book => <RailBook key={book.id} book={book} />)}
        </ContentRail>}
        {!!recent.data?.movies.length && <ContentRail title="Newly added movies" more={{ href: "/library?media=movies", label: "All movies" }}>
          {recent.data.movies.map(movie => <ScreenCard key={movie.tmdbId} title={movie.title} year={movie.year} posterUrl={movie.posterUrl}
            href={`/movies/${movie.tmdbId}`} media="movie" />)}
        </ContentRail>}
        {!!recent.data?.tv.length && <ContentRail title="Newly added TV" more={{ href: "/library?media=tv", label: "All TV" }}>
          {recent.data.tv.map(entry => <ScreenCard key={entry.entryId} title={entry.title} year={entry.year} posterUrl={entry.posterUrl}
            href={`/tv/library/${entry.entryId}`} media="tv" />)}
        </ContentRail>}
      </div>
      {!!recent.data?.upcoming.length && <ContentRail title="Coming up" variant="upcoming">
        {recent.data.upcoming.map(item => {
          const date = new Date(`${item.date}T00:00:00Z`).toLocaleDateString(undefined, { month: "short", day: "numeric", timeZone: "UTC" });
          const tv = item.kind === "tv";
          return <ScreenCard key={tv ? `tv:${item.episodeId}` : `movie:${item.tmdbId}`} title={item.title} posterUrl={item.posterUrl}
            href={tv ? `/tv/library/${item.entryId}` : `/movies/${item.tmdbId}`} media={tv ? "tv" : "movie"}
            badge={{ label: tv ? "Upcoming episode" : "Upcoming movie", tone: "catalog" }}
            source={tv ? item.episodeTitle : undefined} detail={tv ? `Airs ${date}` : `Catalog release ${date}`} />;
        })}
      </ContentRail>}
      {!!recent.data?.episodes.length && <ContentRail title="Recently aired episodes" more={{ href: "/library?media=tv", label: "All TV" }}>
        {recent.data.episodes.map(ep => <ScreenCard key={`${ep.entryId}:${ep.episodeId}`} title={ep.title} posterUrl={ep.posterUrl}
          href={`/tv/library/${ep.entryId}`} media="tv" badge={{ label: "Available", tone: "available" }}
          source={ep.season != null && ep.episode != null ? `S${ep.season} E${ep.episode}` : ep.episodeTitle}
          detail={`Aired ${ep.airDate}`} />)}
      </ContentRail>}
      {!recent.isPending && !recent.isError && recent.data && !recent.data.books.length && !recent.data.movies.length && !recent.data.tv.length &&
        <p className="muted">No newly published titles yet. Browse a media tab or search above.</p>}
      {discovery.isPending && <p role="status">Loading trending titles...</p>}
      {discovery.isError && <p className="muted">Trending titles are unavailable right now.</p>}
      {(["movies", "tv"] as const).map(kind => {
        const section = discovery.data?.[kind];
        return section?.items.length ? <ContentRail key={kind} title={kind === "movies" ? "Trending movies" : "Trending TV"}>
          {section.items.map(item => <ScreenCard key={item.tmdbId} title={item.title} year={item.year} posterUrl={item.posterUrl}
            href={kind === "movies" ? `/movies/${item.tmdbId}` : `/tv/${item.tmdbId}`} media={kind === "movies" ? "movie" : "tv"}
            badge={{ label: kind === "movies" ? "Movie" : "TV series", tone: "catalog" }} detail={kind === "movies" ? "View movie" : "Choose seasons"} />)}
        </ContentRail> : section?.unavailable ? <p className="muted" key={kind}>Trending {kind === "movies" ? "movies" : "TV"} unavailable right now.</p> : null;
      })}
    </div>;
}

export function Requests() {
  const { cards, books, requested, sources, movies } = useViewer("all");
  const active = cards.filter(card => card.viewer.wantedByMe);
  const history = movies.data?.requests.filter(r => r.state === "withdrawn") ?? [];
  return <>
    <h1>Your requests</h1>
    {sources.map((source, i) => source.isError && <Failure key={i} error={source.error} retry={() => void source.refetch()} />)}
    {sources.some(source => source.isPending) ? <p role="status">Loading requests...</p> :
      !active.length && !requested.length && <p>No active requests. <Link href="/library">Find a title</Link>.</p>}
    <div className="screen-grid">
      {active.map(videoCard)}
      {requested.map(book => <RailBook key={book.id} book={book} />)}
    </div>
    {books.hasNextPage && <button disabled={books.isFetchingNextPage} onClick={() => void books.fetchNextPage()}>More book requests</button>}
    {!!history.length && <details><summary>Withdrawn movies</summary>
      {history.map(r => <Link className="request-row" key={r.id} href={`/movies/${r.movie.tmdbId}`}>{r.movie.title} ({r.versionLabel})</Link>)}
    </details>}
  </>;
}
