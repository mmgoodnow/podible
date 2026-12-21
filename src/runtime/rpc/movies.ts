import type { JobStore } from "../../db/job-store";
import type { Database } from "bun:sqlite";
import { settings } from "../persistence/accounts";
import { movies as films } from "../persistence/video";
import { defaultSettings } from "@podible/application/settings";
import { videoQualityPolicySchema } from "@podible/video/quality";
import * as operations from "../../application/movies";
import { listRequests } from "../../application/library";
import { registeredLibrary } from "./library";
import type { CatalogDisplay } from "../../media/item-family";
import { withdrawMediaRequest } from "../../media/request-lifecycle";
import { movieCatalog, searchMovieReleases } from "../../movies/runtime";
import { movieView, withdrawal } from "./video-inputs";
import { catalogMovieSchema, moviePageExtrasSchema } from "../../movies/types";
import { movieRequestsRouter, moviesRouter } from "../../rpc/movies-router";
import { bind, type RpcServices } from "./binding";

type Claim = { id: number; target_id: number; withdrawn_at: string | null };

export function bindings(db: Database, jobs: JobStore, movieServices?: RpcServices["movieServices"],
  displays: readonly CatalogDisplay[] = []) {
  const registered = registeredLibrary(db, displays);
  const beforeWrite = jobs.writeFence(db);
  const config = settings(db, beforeWrite);
  const movies = films(db, beforeWrite);
  const view = movieView(db, jobs);
  const removal = withdrawal(db, jobs);
  const traffic = {
    transaction: jobs.transaction.bind(jobs),
    getJsonState: config.getJsonState.bind(config),
    setJsonState: config.setJsonState.bind(config),
  };
  const { routes } = moviesRouter;
  const requests = movieRequestsRouter.routes;
  const settingsForRead = () => config.readSettings() ?? defaultSettings();
  const catalog = () => movieServices?.catalog ?? movieCatalog(settingsForRead());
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
        const settings = config.readSettings();
        const provider = movieServices?.catalog ?? (settings?.movies.tmdbAccessToken.trim() ? movieCatalog(settings) : null);
        const extras = await provider?.pageExtras?.(id);
        return extras ? moviePageExtrasSchema.parse(extras) : null;
      },
    })),
    bind(routes.request, operations.requestMovie, ({ userId }) => ({
      ...lookup(),
      transaction: run => jobs.transaction(run),
      qualityPolicy: () => videoQualityPolicySchema.parse(config.ensureSettings().movies.qualityPolicy),
      claim: (movie, policy) => {
        const { requestId, targetId } = movies.request(userId, movie, policy);
        return {
          admitInitial: () => { jobs.admit({ kind: "movie", targetId, requestId, reason: "initial" }); },
          view: () => view(requestId),
        };
      },
    })),
    bind(requests.list, listRequests, ({ userId }, { family, limit, cursor }) => family
      ? registered(userId, { family, limit, cursor }, true)
      : { myRequests: () => movies.requests(userId).map(row => view(row.id)) }),
    bind(requests.get, operations.getMovieRequest, ({ userId }) => ({
      mine: mine(userId, ({ id }) => ({ view: () => view(id) })),
    })),
    bind(requests.retry, operations.retryMovieRequest, ({ userId }) => ({
      mine: mine(userId, ({ id, target_id, withdrawn_at }) => ({
        withdrawn: Boolean(withdrawn_at), view: () => view(id),
        retry: () => { jobs.admit({ kind: "movie", targetId: target_id, requestId: id, reason: "recovery" }); },
      })),
    })),
    bind(requests.checkUpgrade, operations.checkMovieUpgrade, ({ userId }) => ({
      mine: mine(userId, ({ id, target_id, withdrawn_at }) => ({
        withdrawn: Boolean(withdrawn_at), view: () => view(id),
        checkUpgrade: () => { jobs.admit({ kind: "movie", targetId: target_id, requestId: id, reason: "upgrade" }); },
      })),
    })),
    bind(requests.withdraw, operations.withdrawMovieRequest, ({ userId }) => ({
      mine: mine(userId, ({ id }) => ({
        withdraw: () => { withdrawMediaRequest(removal, "movies", id); },
        view: () => view(id),
      })),
    })),
    bind(requests.searchReleases, operations.searchMovieReleases, ({ userId }) => ({
      mine: mine(userId, ({ target_id }) => ({
        searchAndReference: async (query?: string) => {
          const target = movies.target(target_id)!;
          const movie = movies.movie(target.movie_id)!;
          const found = await (movieServices ? movieServices.search(movie, query)
            : searchMovieReleases(traffic, settingsForRead(), movie, query));
          return {
            searchId: movies.saveReleaseSearch(userId, target.id, found.offers),
            warnings: [...found.warnings],
            offers: found.offers.map(({ title, provider, sizeBytes, seeders }) => ({ title, provider, sizeBytes, seeders })),
          };
        },
      })),
    })),
    bind(requests.selectRelease, operations.selectMovieRelease, ({ userId }) => ({
      transaction: run => jobs.transaction(run),
      mine: mine(userId, ({ id, target_id, withdrawn_at }) => ({
        withdrawn: Boolean(withdrawn_at), view: () => view(id),
        selection: (searchId: string, index: number) => {
          const offer = movies.searchedOffer(userId, target_id, searchId, index);
          return offer && {
            admit: () => {
              const receipt = jobs.admit({ kind: "movie", targetId: target_id, requestId: id,
                reason: "recovery", decision: { manualOffer: offer } });
              return { shared: Boolean(receipt.primary?.shared) };
            },
          };
        },
      })),
    })),
  ];
}
