import { bookViewer, movieViewer, tvViewer, works } from "../../src/application/viewer";
import type { inferRouterOutputs } from "@trpc/server";
import type { AppRouter } from "../../src/trpc";
import type { MovieRequestView } from "../../src/movies/contracts";

type RequestBadge = { label: string; tone: "available" | "active" | "waiting" | "paused" };

export type MovieStatusInput = Pick<MovieRequestView, "available" | "upgrading" | "state" | "stage">;
type TvRequest = inferRouterOutputs<AppRouter>["tv"]["myRequests"]["requests"][number];
export type TvStatusInput = Pick<TvRequest, "intentionallyAbsent" | "requestedEpisodes" | "availableEpisodes" | "futureEpisodes"> & {
  acquisitions: ReadonlyArray<Pick<TvRequest["acquisitions"][number], "status">>;
};

export function movieBadge(request: MovieStatusInput): RequestBadge {
  if (request.available) return { label: request.upgrading ? "Available · Upgrading" : "Available", tone: "available" };
  if (request.state === "blocked" || request.state === "withdrawn") return { label: "Request stopped", tone: "paused" };
  if (request.state === "waiting-for-release") return { label: "Waiting for release", tone: "waiting" };
  if (request.state === "running") return { label: request.stage === "downloading" ? "Downloading" : "In progress", tone: "active" };
  if (request.state === "queued") return { label: "Requested", tone: "active" };
  return { label: "Request status unknown", tone: "paused" };
}

export function movieDetail(request: MovieStatusInput): string {
  if (request.available) return "Ready in Plex";
  if (request.state === "blocked") return "Open request to resolve";
  if (request.state === "running" && request.stage === "downloading") return "Acquiring your movie";
  return "Track your request";
}

function tvStopped(request: TvStatusInput): boolean {
  // The request API orders acquisitions newest-first; older failures must not mask a retry.
  const latest = request.acquisitions[0]?.status;
  return request.availableEpisodes === 0 && !request.intentionallyAbsent && (latest === "failed" || latest === "cancelled");
}

export function tvBadge(request: TvStatusInput): RequestBadge {
  if (request.intentionallyAbsent) return { label: "Intentionally unavailable", tone: "paused" };
  if (request.requestedEpisodes > 0 && request.availableEpisodes >= request.requestedEpisodes) return { label: "Available", tone: "available" };
  if (request.availableEpisodes > 0) return { label: "Partly available", tone: "available" };
  if (tvStopped(request)) return { label: "Request stopped", tone: "paused" };
  const latest = request.acquisitions[0]?.status;
  if (latest === "queued" || latest === "running") return { label: "In progress", tone: "active" };
  return { label: request.futureEpisodes ? "Upcoming episodes" : "Waiting for release", tone: "waiting" };
}

export function tvDetail(request: TvStatusInput): string {
  if (tvStopped(request)) return `${request.availableEpisodes}/${request.requestedEpisodes} episodes ready · Open request to resolve`;
  return `${request.availableEpisodes}/${request.requestedEpisodes} episodes ready${request.futureEpisodes ? ` · ${request.futureEpisodes} upcoming` : ""}`;
}

type Wire = inferRouterOutputs<AppRouter>;
type Published = Wire["catalog"]["available"];
type BookClaim = Extract<Wire["requests"]["list"], { catalog: unknown }>["catalog"][number];
type Card = Wire["tv"]["requestCards"]["requests"][number];
const ready = { label: "Available", tone: "available" } as const;

export function videoCards(published: Published | undefined, movies: MovieRequestView[], tv: Card[]) {
  const films = works(published?.movies ?? [], movies, m => m.tmdbId, r => r.movie.tmdbId);
  const shows = works(published?.tv ?? [], tv, t => t.entryId, r => r.entryId);
  return [
    ...films.map(({ publication, mine }) => {
      const viewer = movieViewer(!!publication, mine);
      const r = viewer.primary;
      const movie = publication ?? mine[0]!.movie;
      const badge = r ? movieBadge(r) : ready;
      const download = r?.state === "running" && r.stage === "downloading" ? r.download : null;
      return {
        media: "movie" as const, key: "movie:" + movie.tmdbId, viewer, matchedCatalog: !!publication,
        aliases: [movie.originalTitle],
        title: movie.title, year: movie.year, posterUrl: movie.posterUrl, href: "/movies/" + movie.tmdbId,
        badge: viewer.playable && viewer.outstanding ? { ...ready, label: "Available · " + badge.label } : badge,
        detail: r ? movieDetail(r) : "Ready in Plex",
        progress: download?.bytesDone != null && download.sizeBytes != null
          ? { value: download.bytesDone, max: download.sizeBytes, label: movie.title + " download progress" } : undefined,
      };
    }),
    ...shows.map(({ publication, mine }) => {
      const entry = publication ?? mine[0]!.entry;
      const viewer = tvViewer(publication?.availableEpisodes ?? 0, mine);
      const request = { ...viewer, acquisitions: mine.flatMap(r => r.acquisitions) };
      const count = publication?.availableEpisodes;
      return {
        media: "tv" as const, key: "tv:" + (entry.tmdbId ?? entry.key), viewer, matchedCatalog: !!publication,
        title: entry.title, year: entry.year, posterUrl: entry.posterUrl ?? null,
        href: "/tv/library/" + (publication?.entryId ?? mine[0]!.entryId),
        badge: !mine.length || (viewer.playable && !viewer.availableEpisodes) ? ready : tvBadge(request),
        detail: mine.length ? tvDetail(request) : count + (count === 1 ? " episode ready" : " episodes ready"),
        source: mine.length ? "Seasons " + viewer.seasonNumbers.join(", ") : undefined,
        progress: viewer.outstanding && !viewer.intentionallyAbsent
          ? { value: viewer.availableEpisodes, max: viewer.requestedEpisodes, label: entry.title + " available episodes" } : undefined,
      };
    }),
  ].filter(card => card.viewer.playable || card.viewer.wantedByMe);
}

export function bookStatus(viewer: ReturnType<typeof bookViewer>) {
  return viewer.formats.filter(f => f.playable || f.wantedByMe)
    .map(f => f.label + (f.playable ? "" : " requested")).join(" + ");
}

// Absence proves non-ownership only after the final request page.
export function bookClaims(requested: { id: number }[], more: boolean) {
  const mine = new Set(requested.map(book => book.id));
  return (id: number) => mine.has(id) ? true : more ? undefined : false;
}

export function bookRequests(entries: BookClaim[]) {
  const books = works([], entries, () => 0, row => Number(row.workId.slice("book:".length)));
  return books.map(({ mine }) => {
    const { title, workId } = mine[0]!;
    const playback = Object.fromEntries(mine.filter(row => row.ready).map(row => [row.itemTitle, true]));
    const viewer = bookViewer({ audio: playback.audio, ebook: playback.ebook }, true);
    return { id: Number(workId.slice("book:".length)), title, author: bookStatus(viewer), posterUrl: null, viewer };
  });
}
