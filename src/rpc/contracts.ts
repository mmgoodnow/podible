import { adminRouter } from "./admin-router";
import { agentRouter } from "./agent-router";
import { authRouter, helpMethod } from "./auth-router";
import { bookWebRouter } from "./book-web-router";
import { downloadsRouter } from "./downloads-router";
import { defineRouter, flattenRouter } from "./framework";
import { importRouter } from "./import-router";
import { issuesRouter } from "./issues-router";
import { jobsRouter } from "./jobs-router";
import { itemsRouter } from "./items-router";
import { libraryRouter, releasesRouter } from "./library-router";
import { openLibraryRouter } from "./openlibrary-router";
import { settingsRouter } from "./settings-router";
import { searchRouter, snatchRouter } from "./search-router";
import { systemRouter } from "./system-router";
import { moviesRouter, movieRequestsRouter } from "./movies-router";
import { movieShadowRouter } from "./movie-shadow-router";
import { movieDualWriteRouter } from "./movie-dual-write-router";
import { indexerFeedsRouter } from "./indexer-feeds-router";
import { tvShadowRouter } from "./tv-shadow-router";
import { retentionRouter } from "./retention-router";
import { tvRouter } from "./tv-router";
import { adminWebRouter } from "./admin-web-router";
import { recoveryRouter } from "./recovery-router";
import { catalogRouter } from "./catalog-router";
import { stewardshipRouter } from "./stewardship-router";
import { crossSeedRouter } from "./cross-seed-router";
import { transferMetricsRouter } from "./transfer-metrics-router";
import { tvRetentionRouter } from "./tv-retention-router";
import { torrentRetirementRouter } from "./torrent-retirement-router";
import { notificationsRouter } from "./notifications-router";

const rootRouter = defineRouter({
  help: helpMethod,
  auth: authRouter,
  notifications: notificationsRouter,
  system: systemRouter,
  openlibrary: openLibraryRouter,
  library: libraryRouter,
  releases: releasesRouter,
  settings: settingsRouter,
  search: searchRouter,
  snatch: snatchRouter,
  downloads: downloadsRouter,
  jobs: jobsRouter,
  items: itemsRouter,
  import: importRouter,
  agent: agentRouter,
  admin: adminRouter,
  movies: moviesRouter,
  issues: issuesRouter,
  requests: movieRequestsRouter,
  movieShadow: movieShadowRouter,
  movieDualWrite: movieDualWriteRouter,
  indexerFeeds: indexerFeedsRouter,
  tvShadow: tvShadowRouter,
  retention: retentionRouter,
  recovery: recoveryRouter,
  stewardship: stewardshipRouter,
  crossSeed: crossSeedRouter,
  transferMetrics: transferMetricsRouter,
  tvRetention: tvRetentionRouter,
  torrentRetirement: torrentRetirementRouter,
  catalog: catalogRouter,
  tv: tvRouter,
  adminWeb: adminWebRouter,
});
export const jsonMethods = Object.freeze(flattenRouter(rootRouter));
export const webBookMethods = Object.freeze(flattenRouter(bookWebRouter, "book"));
