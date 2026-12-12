import { useEffect, useRef } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useAcquisitionEvents } from "./acquisition-events";
import type { inferRouterOutputs } from "@trpc/server";
import type { AppRouter } from "../../src/trpc";
import { useTRPC } from "./rpc";
import { Failure, Library } from "./books";
import { Link, navigate, useLocation } from "./router";
import { ScreenCard } from "./screen-card";
import { movieBadge, movieDetail, tvBadge, tvDetail } from "./screen-status";
import { ContentRail, RailBook } from "./content-rail";
import { LibrarySearch, type LibraryFilter } from "./library-search";

type Media = LibraryFilter;
const mediaTypes: Media[] = ["all", "books", "movies", "tv"];
type MovieRequest = inferRouterOutputs<AppRouter>["requests"]["list"]["requests"][number];
type TvRequest = inferRouterOutputs<AppRouter>["tv"]["requestCards"]["requests"][number];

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
  const cache = useQueryClient();
  const booksShown = media === "all" || media === "books";
  const moviesShown = media === "all" || media === "movies";
  const tvShown = media === "all" || media === "tv";
  const homeRails = media === "all";
  const recent = useQuery(trpc.catalog.recent.queryOptions({ limit: 12 }, { enabled: homeRails, staleTime: 60_000 }));
  const discovery = useQuery(trpc.catalog.discovery.queryOptions({}, { enabled: homeRails, staleTime: 10 * 60_000, retry: false }));
  const movies = useQuery(trpc.requests.list.queryOptions({}, { enabled: moviesShown }));
  const tv = useQuery(trpc.tv.requestCards.queryOptions({}, { enabled: tvShown }));
  const available = useQuery(trpc.catalog.available.queryOptions({ query: "", limit: 50 }, { enabled: !homeRails && (moviesShown || tvShown) }));
  useAcquisitionEvents(moviesShown || tvShown, () => {
    if (moviesShown) void cache.invalidateQueries({ queryKey: trpc.requests.list.pathKey() });
    if (tvShown) void cache.invalidateQueries({ queryKey: trpc.tv.requestCards.pathKey() });
    if (homeRails) void cache.invalidateQueries({ queryKey: trpc.catalog.recent.pathKey() });
    else void cache.invalidateQueries({ queryKey: trpc.catalog.available.pathKey() });
  });
  const movieItems = movies.data?.requests.filter(r => r.state !== "withdrawn") ?? [];
  const tvItems = tv.data?.requests ?? [];
  const requestedMovies = new Set(movieItems.map(r => r.movie.tmdbId));
  const requestedTv = new Set(tvItems.map(r => r.entry.key));
  const sharedMovies = available.data?.movies.filter(movie => !requestedMovies.has(movie.tmdbId)) ?? [];
  const publishedTv = available.data?.tv ?? [];
  const publishedTvKeys = new Set(publishedTv.map(entry => entry.key));
  const tvRequestByShow = new Map(tvItems.map(request => [request.entry.key, request]));
  const readyMovies = movieItems.filter(request => request.available);
  const pendingMovies = movieItems.filter(request => !request.available);
  const readyTv = tvItems.filter(request => request.availableEpisodes > 0 && !request.intentionallyAbsent && !publishedTvKeys.has(request.entry.key));
  const pendingTv = tvItems.filter(request => request.availableEpisodes === 0 || request.intentionallyAbsent);
  const outstandingTv = tvItems.filter(request => request.intentionallyAbsent || request.availableEpisodes < request.requestedEpisodes);
  const hasRequests = pendingMovies.length > 0 || outstandingTv.length > 0;
  const loadingRequests = !hasRequests && (movies.isPending || tv.isPending);
  const movieCard = (request: MovieRequest) => <ScreenCard key={`request:movie:${request.id}`} title={request.movie.title} year={request.movie.year}
    posterUrl={request.movie.posterUrl} href={`/movies/${request.movie.tmdbId}`} media="movie" badge={movieBadge(request)} source={homeRails ? "Movie" : "Your request"}
    detail={homeRails && request.movie.releaseDate && request.movie.releaseDate > new Date().toISOString().slice(0, 10)
      ? "Releases " + new Date(request.movie.releaseDate).toLocaleDateString(undefined, { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" })
      : homeRails ? undefined : movieDetail(request)}
    progress={!request.available && request.state === "running" && request.stage === "downloading" && request.download?.bytesDone != null && request.download.sizeBytes != null ? {
      value: request.download.bytesDone, max: request.download.sizeBytes, label: `${request.movie.title} download progress`,
    } : undefined} />;
  const tvCard = (request: TvRequest) => <ScreenCard key={`request:tv:${request.requestId}`} title={request.entry.title} year={request.entry.year} posterUrl={request.entry.posterUrl ?? null}
    href={`/tv/library/${request.entryId}`} media="tv" badge={tvBadge(request)} source={`Season${request.seasonNumbers.length === 1 ? "" : "s"} ${request.seasonNumbers.join(", ")}`}
    detail={tvDetail(request)}
    progress={request.intentionallyAbsent ? undefined : { value: request.availableEpisodes, max: request.requestedEpisodes, label: `${request.entry.title} available episodes` }} />;
  return homeRails ? <div className="home-rails">
      {(loadingRequests || hasRequests) && <ContentRail title="Your requests" variant="requests" loading={loadingRequests} more={[
        ...(pendingMovies.length ? [{ href: "/library?media=movies", label: `Movies (${pendingMovies.length})` }] : []),
        ...(outstandingTv.length ? [{ href: "/library?media=tv", label: `TV (${outstandingTv.length})` }] : []),
      ]}>
        {loadingRequests ? [0, 1, 2, 3].map(i => <div key={i} className="content-rail__placeholder" aria-hidden="true" />)
          : <>{pendingMovies.slice(0, 10).map(movieCard)}{outstandingTv.slice(0, 10).map(tvCard)}</>}
      </ContentRail>}
      {movies.isError && <Failure error={movies.error} retry={() => void movies.refetch()} />}
      {tv.isError && <Failure error={tv.error} retry={() => void tv.refetch()} />}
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
    </div> : <section aria-label="In the library">
      {booksShown && <section className="media-section library-books" aria-label="Your books">
        <h2 className="visually-hidden">Books</h2><Library initialPage={initialPage} query="" embedded />
      </section>}
      {moviesShown && <section className="media-section screen-shelf" aria-label="Your movies">
        <div className="screen-shelf__heading"><h2>Movies</h2><span>{readyMovies.length + sharedMovies.length} available</span></div>
        {available.isError && <Failure error={available.error} retry={() => void available.refetch()} />}
        <div className="screen-grid">
          {readyMovies.map(movieCard)}
          {sharedMovies.map(movie => <ScreenCard key={`shared:${movie.tmdbId}`} title={movie.title} year={movie.year} posterUrl={movie.posterUrl}
            href={`/movies/${movie.tmdbId}`} media="movie" badge={{ label: "Available", tone: "available" }} detail="Ready in Plex" />)}
        </div>
        {pendingMovies.length > 0 && <section className="screen-requests" aria-label="Movie requests">
          <div className="screen-shelf__heading"><h3>Movie requests</h3><span>{pendingMovies.length} not available</span></div>
          <div className="screen-grid">{pendingMovies.slice(0, 6).map(movieCard)}</div>
          {pendingMovies.length > 6 && <details className="screen-requests__more">
            <summary>Show all requests <span>{pendingMovies.length - 6} more</span></summary>
            <div className="screen-grid">{pendingMovies.slice(6).map(movieCard)}</div>
          </details>}
        </section>}
        {available.data?.movieTruncated && <p className="muted">Showing the first 50 published movies. Refine your search for more.</p>}
        {movies.isError ? <Failure error={movies.error} retry={() => void movies.refetch()} /> : movies.isPending ? <p role="status">Loading your movies...</p> : !movieItems.length && !sharedMovies.length ?
          <p className="muted">Search above to find and request a movie.</p> : null}
      </section>}
      {tvShown && <section className="media-section screen-shelf" aria-label="TV">
        <div className="screen-shelf__heading"><h2>TV</h2><span>{readyTv.length + publishedTv.length} available</span></div>
        {available.isError && <Failure error={available.error} retry={() => void available.refetch()} />}
        <div className="screen-grid">
          {readyTv.map(tvCard)}
          {publishedTv.map(entry => {
            const request = tvRequestByShow.get(entry.key);
            return <ScreenCard key={`show:${entry.entryId}`} title={entry.title} year={entry.year} posterUrl={entry.posterUrl}
              href={`/tv/library/${entry.entryId}`} media="tv" badge={{ label: "Available", tone: "available" }}
              progress={request && !request.intentionallyAbsent && request.availableEpisodes < request.requestedEpisodes ? {
                value: request.availableEpisodes, max: request.requestedEpisodes, label: `${entry.title} available episodes`,
              } : undefined}
              detail={`${entry.availableEpisodes} episode${entry.availableEpisodes === 1 ? "" : "s"} ready`} />;
          })}
        </div>
        {pendingTv.length > 0 && <section className="screen-requests" aria-label="TV requests">
          <div className="screen-shelf__heading"><h3>TV requests</h3><span>{pendingTv.length} not available</span></div>
          <div className="screen-grid">{pendingTv.slice(0, 6).map(tvCard)}</div>
          {pendingTv.length > 6 && <details className="screen-requests__more">
            <summary>Show all requests <span>{pendingTv.length - 6} more</span></summary>
            <div className="screen-grid">{pendingTv.slice(6).map(tvCard)}</div>
          </details>}
        </section>}
        {available.data?.tvTruncated && <p className="muted">Showing the first 50 published TV works. Refine your search for more.</p>}
        {tv.isError ? <Failure error={tv.error} retry={() => void tv.refetch()} /> : tv.isPending ? <p role="status">Loading TV requests...</p> : !tvItems.length && !publishedTv.length ?
          <p className="muted">Search above to find TV and choose seasons.</p> : null}
      </section>}
    </section>;
}
