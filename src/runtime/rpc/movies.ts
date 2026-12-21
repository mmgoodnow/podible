import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { videoQualityPolicySchema } from "@podible/video/quality";
import * as operations from "../../application/movies";
import type { JobStore } from "../../db/job-store";
import { withdrawMediaRequest } from "../../media/request-lifecycle";
import type { MovieRepo } from "../../movies/repo";
import { movieCatalog, searchMovieReleases } from "../../movies/runtime";
import { movieRequestView } from "../../movies/service";
import { catalogMovieSchema, moviePageExtrasSchema } from "../../movies/types";
import { movieRequestsRouter, moviesRouter } from "../../rpc/movies-router";
import { bind, type RpcServices } from "./binding";

type Sources = Parameters<typeof movieRequestView>[0] & Parameters<typeof withdrawMediaRequest>[0]
  & Parameters<typeof searchMovieReleases>[0] & Pick<JobStore, "admit"> & {
    movies: Pick<MovieRepo, "availableByTmdb" | "movie" | "movieByTmdb" | "request" | "requestById"
      | "requests" | "requestsForMovie" | "saveReleaseSearch" | "searchedOffer" | "target">;
    getSettings(): AppSettings;
    readSettings(): AppSettings | null;
  };
type Claim = { id: number; target_id: number; withdrawn_at: string | null };

export function bindings(source: Sources, { movieServices }: RpcServices) {
  const { routes } = moviesRouter;
  const requests = movieRequestsRouter.routes;
  const { movies } = source;
  const settingsForRead = () => source.readSettings() ?? defaultSettings();
  const catalog = () => movieServices?.catalog ?? movieCatalog(settingsForRead());
  const view = (id: number) => movieRequestView(source, id);
  const lookup = () => ({
    saved: (id: number) => {
      const saved = movies.movieByTmdb(id);
      return saved && catalogMovieSchema.parse(saved);
    },
    fetchMovie: async (id: number) => catalogMovieSchema.parse(await catalog().get(id)),
  });

  // Only construct a request-specific capability after matching the authenticated viewer.
  function mine<T>(userId: number, project: (claim: Claim) => T) {
    return (id: number) => {
      const claim = movies.requestById(id);
      return claim?.user_id === userId ? project(claim) : null;
    };
  }

  return [
    bind(routes.status, operations.movieStatus, () => ({
      availability: () => {
        const { movies: m, agents, prowlarr, torznab } = settingsForRead();
        return {
          injected: Boolean(movieServices), tmdb: Boolean(m.tmdbAccessToken), seerr: Boolean(m.seerr.url && m.seerr.apiKey),
          library: Boolean(m.managedRoot && m.plexUrl && m.plexSectionId && m.plexViewPath),
          agent: Boolean(agents.apiKey), indexer: Boolean(prowlarr.url ? prowlarr.apiKey : torznab.length),
        };
      },
    })),
    bind(routes.search, operations.searchMovies, () => ({
      search: async query => catalogMovieSchema.array().parse(await catalog().search(query)),
    })),
    bind(routes.get, operations.getMovie, ({ userId }) => ({
      ...lookup(),
      myRequests: id => movies.requestsForMovie(userId, id).map(row => view(row.id)),
      available: id => movies.availableByTmdb(id),
    })),
    bind(routes.pageExtras, operations.moviePageExtras, () => ({
      extras: async id => {
        const settings = source.readSettings();
        const provider = movieServices?.catalog ?? (settings?.movies.tmdbAccessToken.trim() ? movieCatalog(settings) : null);
        const extras = await provider?.pageExtras?.(id);
        return extras ? moviePageExtrasSchema.parse(extras) : null;
      },
    })),
    bind(routes.request, operations.requestMovie, ({ userId }) => ({
      ...lookup(),
      transaction: run => source.transaction(run),
      qualityPolicy: () => videoQualityPolicySchema.parse(source.getSettings().movies.qualityPolicy),
      claim: (movie, policy) => {
        const { requestId, targetId } = movies.request(userId, movie, policy);
        return {
          admitInitial: () => { source.admit({ kind: "movie", targetId, requestId, reason: "initial" }); },
          view: () => view(requestId),
        };
      },
    })),
    bind(requests.list, operations.listMovieRequests, ({ userId }) => ({
      myRequests: () => movies.requests(userId).map(row => view(row.id)),
    })),
    bind(requests.get, operations.getMovieRequest, ({ userId }) => ({
      mine: mine(userId, ({ id }) => ({ view: () => view(id) })),
    })),
    bind(requests.retry, operations.retryMovieRequest, ({ userId }) => ({
      mine: mine(userId, ({ id, target_id, withdrawn_at }) => ({
        withdrawn: Boolean(withdrawn_at), view: () => view(id),
        retry: () => { source.admit({ kind: "movie", targetId: target_id, requestId: id, reason: "recovery" }); },
      })),
    })),
    bind(requests.checkUpgrade, operations.checkMovieUpgrade, ({ userId }) => ({
      mine: mine(userId, ({ id, target_id, withdrawn_at }) => ({
        withdrawn: Boolean(withdrawn_at), view: () => view(id),
        checkUpgrade: () => { source.admit({ kind: "movie", targetId: target_id, requestId: id, reason: "upgrade" }); },
      })),
    })),
    bind(requests.withdraw, operations.withdrawMovieRequest, ({ userId }) => ({
      mine: mine(userId, ({ id }) => ({
        withdraw: () => { withdrawMediaRequest(source, "movies", id); },
        view: () => view(id),
      })),
    })),
    bind(requests.searchReleases, operations.searchMovieReleases, ({ userId }) => ({
      mine: mine(userId, ({ target_id }) => ({
        searchAndReference: async (query?: string) => {
          const target = movies.target(target_id)!;
          const movie = movies.movie(target.movie_id)!;
          const found = await (movieServices ? movieServices.search(movie, query)
            : searchMovieReleases(source, settingsForRead(), movie, query));
          return {
            searchId: movies.saveReleaseSearch(userId, target.id, found.offers),
            warnings: [...found.warnings],
            offers: found.offers.map(({ title, provider, sizeBytes, seeders }) => ({ title, provider, sizeBytes, seeders })),
          };
        },
      })),
    })),
    bind(requests.selectRelease, operations.selectMovieRelease, ({ userId }) => ({
      transaction: run => source.transaction(run),
      mine: mine(userId, ({ id, target_id, withdrawn_at }) => ({
        withdrawn: Boolean(withdrawn_at), view: () => view(id),
        selection: (searchId: string, index: number) => {
          const offer = movies.searchedOffer(userId, target_id, searchId, index);
          return offer && {
            admit: () => {
              const receipt = source.admit({ kind: "movie", targetId: target_id, requestId: id,
                reason: "recovery", decision: { manualOffer: offer } });
              return { shared: Boolean(receipt.primary?.shared) };
            },
          };
        },
      })),
    })),
  ];
}
