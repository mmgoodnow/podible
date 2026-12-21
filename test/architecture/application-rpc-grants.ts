import { acquisitionStreams } from "../../src/application/acquisition-streams";
import { operationalView } from "../../src/application/admin-activity";
import * as migration from "../../src/application/admin-migration";
import * as rehearsal from "../../src/application/admin-rehearsal";
import * as admin from "../../src/application/admin-web";
import * as agent from "../../src/application/agent";
import * as auth from "../../src/application/auth";
import * as book from "../../src/application/book-web";
import * as catalog from "../../src/application/catalog";
import * as crossSeed from "../../src/application/cross-seed";
import * as downloads from "../../src/application/downloads";
import * as imports from "../../src/application/import";
import * as feeds from "../../src/application/indexer-feeds";
import * as issues from "../../src/application/issues";
import * as items from "../../src/application/items";
import * as jobs from "../../src/application/jobs";
import * as library from "../../src/application/library";
import { refreshLibrary } from "../../src/application/library-refresh";
import * as dual from "../../src/application/movie-dual-write";
import * as shadow from "../../src/application/movie-shadow";
import * as movies from "../../src/application/movies";
import * as notifications from "../../src/application/notifications";
import * as openlibrary from "../../src/application/openlibrary";
import { currentProfile } from "../../src/application/profile";
import * as recovery from "../../src/application/recovery";
import * as retention from "../../src/application/retention";
import * as search from "../../src/application/search";
import * as settings from "../../src/application/settings";
import * as stewardship from "../../src/application/stewardship";
import * as system from "../../src/application/system";
import * as retirement from "../../src/application/torrent-retirement";
import * as metrics from "../../src/application/transfer-metrics";
import * as tv from "../../src/application/tv";
import * as seasons from "../../src/application/tv-retention";
import * as tvShadow from "../../src/application/tv-shadow";
import type { ApplicationWire, WireCall } from "./application-wire";

export const method = Symbol("method");
export const description = Symbol("public method description");
export function methods(names: string) {
  return Object.fromEntries(names.split(" ").map(name => [name, method]));
}

// Independent of the registry, selectors and schemas. Pin the actual exported
// operation (not its name) and *all* its grants, including non-callable data.
export function grants(wire: ApplicationWire, protocol: WireCall["protocol"]): Record<string, [object, object]> {
  const { origin, startTime, user } = wire;
  const kind = protocol === "rpc" ? "app" : "browser";
  const help = wire.calls.filter(c => c.protocol === "rpc").map(c => ({
    name: c.name, auth: c.auth, readOnly: c.type === "query", description,
  })).sort((a, b) => a.name < b.name ? -1 : 1);
  return {
    "acquisition.changes": [acquisitionStreams.changes, methods("signedIn changes")],
    "acquisition.transfer": [acquisitionStreams.transfer, methods("signedIn canWatch samples")],
    "adminWeb.advanceMigrationRehearsal": [rehearsal.advanceRehearsal, methods("change")],
    "adminWeb.confirmImport": [admin.confirmImport, methods("confirm review")],
    "adminWeb.importInventory": [admin.importInventory, methods("scan review")],
    "adminWeb.importReview": [admin.importReview, methods("review")],
    "adminWeb.migrationPlan": [migration.planLibraryMigration, methods("inventory coverage destination now")],
    "adminWeb.migrationPreview": [migration.previewLibraryMigration, methods("inventory now")],
    "adminWeb.migrationRehearsal": [rehearsal.rehearsalStatus, methods("latest")],
    "adminWeb.ops": [operationalView, methods("now failedCopies reuseIncident jobs recentStops jobCommands " +
      "movieAcquisitions tvAcquisitions tvBatchScopes acquisitionTorrents statuses observe storage minimumFreeBytes " +
      "transfers jobWaits bookJobs comparison newerJobs mappingIssues latestSync feeds decisions")],
    "adminWeb.plexServers": [admin.plexServers, methods("now ownerChanged owner cached discover")],
    "adminWeb.prepareMigrationRehearsal": [rehearsal.prepareRehearsal, methods("destination currentPhase inventory record")],
    "adminWeb.refresh": [refreshLibrary, methods("transaction history enqueue")],
    "adminWeb.retryCopyDispatch": [admin.retryCopyDispatch, methods("retryStopped")],
    "adminWeb.selectPlexServer": [admin.selectServer, methods("selection")],
    "adminWeb.users": [admin.users, methods("accounts")],
    "agent.import.plan": [agent.planImport, methods("book inspect select")],
    "agent.search.plan": [agent.planSearch, methods("book search select")],
    "auth.beginAppLogin": [auth.beginAppLogin, { origin, ...methods("allowedRedirects record") }],
    "auth.exchange": [auth.exchangeCode, methods("redeem")],
    "auth.logout": [auth.logout, methods("revokeCurrent")],
    "auth.me": [currentProfile, { user_id: user.id, provider: "local", username: user.username,
      display_name: user.display_name, thumb_url: null, is_admin: 0, kind, expires_at: null }],
    "book.activity": [book.bookActivity, methods("bookExists activity waiting canWatch")],
    "book.audioEditionRequests": [book.audioEditionRequests, methods("bookExists configured status")],
    "book.chapters": [book.previewChapters, methods("target chapters")],
    "book.diagnostics": [book.bookDiagnostics, methods("bookExists manifestations analysis assets release files")],
    "book.editions": [book.bookEditions, { origin, ...methods("bookExists options") }],
    "book.requestAudioEdition": [book.requestAudioEdition, methods("bookExists configured requestPerformance")],
    "catalog.available": [catalog.availableCatalog, methods("movies tv")],
    "catalog.backdrop": [catalog.catalogBackdrop, methods("saved lookup")],
    "catalog.discovery": [catalog.discoverCatalog, methods("trending")],
    "catalog.recent": [catalog.recentCatalog, methods("recent")],
    "catalog.tvEntry": [catalog.catalogTvEntry, methods("visibleShow")],
    "crossSeed.backfillLatest": [crossSeed.latestBackfill, methods("latest")],
    "crossSeed.backfillStatus": [crossSeed.backfillStatus, methods("progress")],
    "crossSeed.cancelBackfill": [crossSeed.cancelBackfill, methods("cancel")],
    "crossSeed.create": [crossSeed.createCrossSeed, methods("queue")],
    "crossSeed.preview": [crossSeed.previewCrossSeed, methods("loadCandidate")],
    "crossSeed.reportNuked": [crossSeed.reportNuked, methods("confirmAndReplace")],
    "crossSeed.startBackfill": [crossSeed.startBackfill, methods("start")],
    "crossSeed.status": [crossSeed.crossSeedStatus, methods("recent")],
    "downloads.get": [downloads.getDownload, methods("selected")],
    "downloads.list": [downloads.listDownloads, methods("downloads")],
    "downloads.retry": [downloads.retryDownload, methods("retryCurrentOwner")],
    help: [auth.describeMethods, { methods: help }],
    "import.inspect": [imports.inspectImport, methods("inspect")],
    "import.manual": [imports.manualImport, methods("bookExists verifyFiles enqueueVerified")],
    "import.reconcile": [imports.reconcileImports, methods("enqueueReconciliation")],
    "indexerFeeds.releases": [feeds.releases, methods("page")],
    "indexerFeeds.status": [feeds.feedStatus, methods("configured latestSync latestMovieMatch latestBookMatch feeds")],
    "indexerFeeds.sync": [feeds.syncFeeds, methods("configured enqueueSync")],
    "issues.create": [issues.createIssue, methods("fileAndQueueDiagnosis")],
    "issues.diagnose": [issues.diagnoseIssue, methods("transaction assessment enqueueDiagnosis")],
    "issues.inbox": [issues.issueInbox, methods("inbox")],
    "issues.listMine": [issues.listMyIssues, methods("listMine")],
    "items.request": [items.requestItems, methods("resolve requestMine")],
    "items.reuse": [items.reuseItems, methods("requireRegisteredFamily discoverMine")],
    "items.upgrade": [items.upgradeItems, methods("requireRegisteredFamily upgradeMine")],
    "items.withdraw": [items.withdrawItems, methods("requireRegisteredFamily withdrawMine")],
    "jobs.get": [jobs.getJob, methods("selected")],
    "jobs.list": [jobs.listJobs, methods("byType")],
    "jobs.retry": [jobs.retryJob, methods("status retry")],
    "library.acquire": [library.acquireBook, methods("hasClaims admit")],
    "library.author": [library.authorBooks, methods("playback local search")],
    "library.bootstrap": [library.bootstrapLibrary, methods("list playback profile")],
    "library.create": [library.createBook, methods("playback createOrReuse book")],
    "library.createManifestationFromSearch": [library.chooseBookReleases, methods("bookExists lookup resultCount enqueue")],
    "library.delete": [library.deleteBook, methods("transaction deleteBook reconcileBookView")],
    "library.get": [library.bookDetail, methods("book readTransfers playback requestedByMe releaseIds assets")],
    "library.inProgress": [library.inProgressBooks, methods("playback readTransfers inProgress")],
    "library.list": [library.readLibraryPage, methods("list playback")],
    "library.refresh": [library.queueRefresh, methods("transaction history enqueue")],
    "library.rehydrate": [library.rehydrateBooks, methods("targets hydrate")],
    "library.reportImportIssue": [library.reportImportIssue,
      methods("bookExists manifestation releases assets enqueueReview")],
    "library.requestTranscription": [library.requestTranscription, methods("bookExists manifestation requestTranscript")],
    "library.searchReleases": [library.searchBookReleases, methods("book search save")],
    "library.series": [library.seriesBooks, methods("playback local search")],
    "library.transcriptStatus": [library.transcriptStatus, methods("bookExists manifestation status")],
    "library.withdraw": [library.withdrawBook, methods("withdrawMine")],
    "movieDualWrite.backfill": [dual.backfillMovieFeed, methods("configured enqueue")],
    "movieDualWrite.list": [dual.listMovieFeed, methods("origins")],
    "movieDualWrite.status": [dual.movieFeedStatus, methods("feed latestSync")],
    "movieDualWrite.sync": [dual.syncMovieFeed, methods("configured enqueue")],
    "movieShadow.get": [shadow.getMovieShadowCase, methods("readCase")],
    "movieShadow.list": [shadow.listMovieShadowCases, methods("cases")],
    "movieShadow.retry": [shadow.retryMovieShadow, methods("caseExecution")],
    "movieShadow.review": [shadow.reviewMovieShadow, methods("readCase recordReview")],
    "movieShadow.status": [shadow.movieShadowStatus, methods("configuration latestSync")],
    "movieShadow.sync": [shadow.syncMovieShadow, methods("enabled enqueueSync")],
    "movies.get": [movies.getMovie, methods("saved fetchMovie myRequests available")],
    "movies.pageExtras": [movies.moviePageExtras, methods("extras")],
    "movies.request": [movies.requestMovie, methods("saved fetchMovie transaction qualityPolicy claim")],
    "movies.search": [movies.searchMovies, methods("search")],
    "movies.status": [movies.movieStatus, methods("availability")],
    "notifications.setWatch": [notifications.setWatch, methods("set")],
    "notifications.watchStatus": [notifications.watchStatus, methods("status")],
    "openlibrary.covers": [openlibrary.findCovers, methods("lookup candidates")],
    "openlibrary.search": [openlibrary.findWorks, methods("search localIds")],
    "openlibrary.setCover": [openlibrary.setCover, methods("readBook download applyDownloaded")],
    "recovery.inventory": [recovery.recoveryInventory, methods("inventory")],
    "recovery.operation": [recovery.recoveryOperation, methods("submitted")],
    "recovery.preview": [recovery.previewRecovery, methods("inspect")],
    "recovery.recover": [recovery.recover, methods("revalidateAndRecover")],
    "releases.list": [library.listReleases, methods("releaseIds")],
    "requests.checkUpgrade": [movies.checkMovieUpgrade, methods("mine")],
    "requests.get": [movies.getMovieRequest, methods("mine")],
    "requests.list": [movies.listMovieRequests, methods("myRequests")],
    "requests.retry": [movies.retryMovieRequest, methods("mine")],
    "requests.searchReleases": [movies.searchMovieReleases, methods("mine")],
    "requests.selectRelease": [movies.selectMovieRelease, methods("transaction mine")],
    "requests.withdraw": [movies.withdrawMovieRequest, methods("mine")],
    "retention.audit": [retention.auditMovie, methods("inspect")],
    "retention.evict": [retention.evictMovie, methods("revalidateAndQueue")],
    "retention.preview": [retention.previewMovies, methods("preview")],
    "retention.status": [retention.retentionStatus, methods("inspectPage")],
    "search.run": [search.searchReleases, methods("search")],
    "settings.get": [settings.readSettings, methods("readForResponse")],
    "settings.indexers": [settings.listIndexers, methods("discover")],
    "settings.update": [settings.updateSettings, methods("replace")],
    "snatch.create": [search.snatchRelease, methods("enqueuePart")],
    "snatch.createGroup": [search.snatchGroup, methods("enqueueGroup")],
    "stewardship.collect": [stewardship.collectStewardship, methods("collectBatch")],
    "stewardship.status": [stewardship.stewardshipStatus, methods("observations")],
    "system.health": [system.health, {}],
    "system.server": [system.server, { startTime }],
    "torrentRetirement.get": [retirement.retirementIntent, methods("findIntent")],
    "torrentRetirement.preview": [retirement.previewRetirement, methods("reviewOrphans")],
    "transferMetrics.library": [metrics.libraryInventory, methods("measurePublished")],
    "transferMetrics.published": [metrics.publishedCounts, methods("published")],
    "transferMetrics.status": [metrics.transferStatus, methods("savedMetrics")],
    "tv.backfill": [tv.backfillTv, methods("configured enqueue")],
    "tv.details": [tv.tvDetails, methods("configured visibleShowId details published requested")],
    "tv.get": [tv.getTvRequest, methods("read")],
    "tv.list": [tv.listTvRequests, methods("requests")],
    "tv.myRequest": [tv.myTvRequest, methods("mine")],
    "tv.myRequests": [tv.myTvRequests, methods("mine")],
    "tv.request": [tv.requestTv, methods("requestSelection")],
    "tv.requestCards": [tv.myTvRequestCards, methods("cards")],
    "tv.retry": [tv.retryTv, methods("transaction request")],
    "tv.retryMyRequest": [tv.retryMyTvRequest, methods("transaction mine")],
    "tv.search": [tv.searchTv, methods("configured search")],
    "tv.status": [tv.tvStatus, methods("feed latestSync")],
    "tv.sync": [tv.syncTv, methods("configured enqueue")],
    "tv.withdraw": [tv.withdrawTv, methods("mine")],
    "tvRetention.audit": [seasons.auditSeason, methods("audit")],
    "tvRetention.evict": [seasons.evictSeason, methods("revalidateAndQueue")],
    "tvRetention.preview": [seasons.previewSeasons, methods("preview")],
    "tvShadow.get": [tvShadow.getTvShadowCase, methods("readCase")],
    "tvShadow.list": [tvShadow.listTvShadowCases, methods("cases")],
    "tvShadow.retry": [tvShadow.retryTvShadow, methods("caseExecution")],
    "tvShadow.status": [tvShadow.tvShadowStatus, methods("configuration latestSync")],
    "tvShadow.sync": [tvShadow.syncTvShadow, methods("sonarrConfigured enqueueSync")],
  };
}

const reusePolicy = { version: 2, minimumReuseRatio: 0.8, maximumExtraBytes: 512 * 1024 ** 2 };
const defaults: Record<string, object> = {
  "adminWeb.importReview": { offset: 0, query: "" },
  "adminWeb.migrationPreview": { offset: 0, limit: 50 },
  "adminWeb.ops": { includeJobs: false },
  "agent.import.plan": { bookId: undefined, forceAgent: undefined, priorFailure: undefined },
  "catalog.available": { query: "", limit: 50 },
  "catalog.recent": { limit: 12 },
  "crossSeed.backfillStatus": { offset: 0, limit: 25 },
  "crossSeed.create": { policy: reusePolicy },
  "crossSeed.preview": { policy: reusePolicy },
  "crossSeed.startBackfill": { limitPerProvider: 50 },
  "crossSeed.status": { limit: 25 },
  "indexerFeeds.releases": { limit: 50 },
  "issues.inbox": { limit: 20 },
  "issues.listMine": { limit: 20 },
  "library.author": { limit: undefined },
  "library.inProgress": { bookIds: undefined },
  "library.rehydrate": { bookId: undefined },
  "library.requestTranscription": { manifestationId: undefined, force: undefined },
  "library.searchReleases": { query: undefined, limit: undefined },
  "library.series": { seriesKey: undefined, limit: undefined },
  "library.transcriptStatus": { manifestationId: undefined },
  "movieDualWrite.list": { limit: 50 },
  "movieShadow.list": { limit: 50, includeHistory: false },
  "openlibrary.covers": { limit: undefined },
  "openlibrary.search": { limit: undefined },
  "recovery.inventory": { afterTargetId: 0, limit: 20 },
  "retention.status": { afterTargetId: 0, limit: 20 },
  "stewardship.status": { view: "all", source: "all", offset: 0, limit: 25 },
  "torrentRetirement.preview": { source: "all", offset: 0, limit: 10 },
  "transferMetrics.status": { hours: 24 },
  "tv.list": { limit: 25 },
  "tvRetention.audit": { scheme: "tvdb:aired" },
  "tvRetention.evict": { scheme: "tvdb:aired" },
  "tvShadow.list": { limit: 25, includeHistory: false },
};

// Operations receive just the parsed sample, except for private wire fields
// retained by the adapter. This also closes the second argument as a backdoor.
export function expectedInput(wire: ApplicationWire, call: WireCall) {
  switch (call.name) {
    case "acquisition.changes": return undefined;
    case "auth.exchange":
    case "downloads.retry":
    case "library.withdraw":
    case "releases.list": return {};
    case "agent.search.plan": return { query: "Sample", media: "audio", bookId: undefined,
      forceAgent: undefined, priorFailure: undefined };
    case "library.list": return { limit: 7, cursor: undefined, q: undefined };
    case "library.acquire": return { bookId: wire.bookId, media: ["audio"], forceAgent: false,
      priorFailure: undefined, rejectedGuids: undefined, rejectedInfoHashes: undefined };
    case "library.reportImportIssue": return { ...call.input, bookId: wire.bookId, releaseId: undefined, manifestationId: undefined };
    case "import.manual": return { ...call.input, bookId: wire.bookId, selectedPaths: undefined, title: undefined };
    case "settings.update": return {
      storageRoot: wire.root, delivery: "dry-run", lifecycleEnabled: false, emailProvided: true,
    };
    case "snatch.create": return { manifestationId: null, sequenceInManifestation: null };
    case "snatch.createGroup": return { manifestation: { label: "Narrated", editionNote: null } };
    case "tvRetention.preview": return { seasons: [{ targetId: 17, scheme: "tvdb:aired", seasonNumber: 2 }] };
    default: return { ...defaults[call.name], ...call.input };
  }
}
