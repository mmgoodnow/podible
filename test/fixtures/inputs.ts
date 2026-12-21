import { familyIdentity } from "@podible/application/formats";
import type { FamilyRegistration } from "../../src/media/formats";
import type { TestStores } from "./stores";

// Explicit inputs for direct domain tests. Server and worker tests use production dispatch.
export function forAllowRecovery({ retention }: TestStores) {
  return { retention: { get: retention.get.bind(retention) } };
}

export function forBindCoverQueue({ catalog, settings, jobs }: TestStores) {
  return {
    catalog: { getBookRow: catalog.getBookRow.bind(catalog) },
    getSettings: settings.ensureSettings.bind(settings),
    listJobsByType: jobs.listJobsByType.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
  };
}

export function forBookAdmission({ jobs }: TestStores) {
  return { admit: jobs.admit.bind(jobs) };
}

export function forBookDemand({ settings, catalog, retention }: TestStores) {
  return {
    getJsonState: settings.getJsonState.bind(settings),
    catalog: { claims: catalog.claims.bind(catalog) },
    retention: { suspended: retention.suspended.bind(retention) },
  };
}

export function forBookDownloadClient({ bookTorrents, bookReleases, releaseHealth }: TestStores) {
  return {
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents), members: bookTorrents.members.bind(bookTorrents) },
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    releaseHealth: { assertEligible: releaseHealth.assertEligible.bind(releaseHealth) },
  };
}

export function forBookMember({ bookTorrents, releaseHealth }: TestStores) {
  return {
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents) },
    releaseHealth: { assertEligible: releaseHealth.assertEligible.bind(releaseHealth) },
  };
}

export function forBookPartWriters({ jobs, assets, bookReleases }: TestStores) {
  const parts = jobs.acquisitionParts;
  return {
    getJob: jobs.getJob.bind(jobs),
    acquisitionParts: {
      source: parts.source.bind(parts),
      destination: parts.destination.bind(parts),
      localOutput: parts.localOutput.bind(parts),
      proof: parts.proof.bind(parts),
    },
    assets: {
      producerForAsset: assets.producerForAsset.bind(assets),
      editionPublisher: assets.editionPublisher.bind(assets),
      getAssetFiles: assets.getAssetFiles.bind(assets),
    },
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
  };
}

export function forBookSearch(s: TestStores) {
  return {
    ...forTorrentCache(s),
    bookReleases: { forBook: s.bookReleases.forBook.bind(s.bookReleases) },
    assets: { listManifestationsByBook: s.assets.listManifestationsByBook.bind(s.assets) },
  };
}

export function forBookViewEntries({ catalog, assets }: TestStores) {
  return {
    catalog: { listAllBooks: catalog.listAllBooks.bind(catalog) },
    assets: {
      listAssetsByBook: assets.listAssetsByBook.bind(assets),
      getAssetFiles: assets.getAssetFiles.bind(assets),
    },
  };
}

export function forBuildManifestationChapters({ assets, chapters }: TestStores) {
  return {
    assets: { getManifestationWithContainers: assets.getManifestationWithContainers.bind(assets) },
    chapters: { transcript: chapters.transcript.bind(chapters), analysis: chapters.analysis.bind(chapters) },
  };
}

export function forCancelCrossSeedBackfill({ jobs, settings }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    setJsonState: settings.setJsonState.bind(settings),
    getJsonState: settings.getJsonState.bind(settings),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    markJobCancelled: jobs.markJobCancelled.bind(jobs),
  };
}

export function forCanReuse(s: TestStores) {
  return {
    crossSeed: { hasFiles: s.crossSeed.hasFiles.bind(s.crossSeed) },
    ...forCrossSeedDemand(s),
  };
}

export function forCanWatchTransfer({ catalog, movies, tv }: TestStores) {
  return {
    catalog: { claims: catalog.claims.bind(catalog), getBookRow: catalog.getBookRow.bind(catalog) },
    movies: { requestById: movies.requestById.bind(movies) },
    tv: { publishedEpisodeIds: tv.publishedEpisodeIds.bind(tv), showRequests: tv.showRequests.bind(tv) },
  };
}

export function forChapterInputs({ assets }: TestStores) {
  return {
    assets: {
      editions: assets.editions.bind(assets),
      getManifestationWithContainers: assets.getManifestationWithContainers.bind(assets),
      getAssetWithFiles: assets.getAssetWithFiles.bind(assets),
    },
  };
}

export function forChapterQueue({ assets, jobs }: TestStores) {
  return {
    assets: { editions: assets.editions.bind(assets) },
    findQueuedOrRunningJobByManifestation: jobs.findQueuedOrRunningJobByManifestation.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
  };
}

export function forCreateCoverRoutes({ catalog }: TestStores) {
  return { catalog: { getBookRow: catalog.getBookRow.bind(catalog) } };
}

export function forCreateOrphanRetirementFence({
  settings, bookTorrents, movies, jobs, registrations, testRequests, readTorrentRetirementConsumers,
}: TestStores) {
  return {
    readSettings: settings.readSettings.bind(settings),
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents) },
    movies: { torrent: movies.torrent.bind(movies) },
    transaction: jobs.transaction.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    registrations: {
      state: registrations.state.bind(registrations),
      claim: registrations.claim.bind(registrations),
      finish: registrations.finish.bind(registrations),
    },
    testRequests: { historicalLinks: testRequests.historicalLinks.bind(testRequests) },
    readTorrentRetirementConsumers,
  };
}

export function forCrossSeedBackfillStatus({ settings, jobs }: TestStores) {
  return { getJsonState: settings.getJsonState.bind(settings), getJobStatus: jobs.getJobStatus.bind(jobs) };
}

export function forCrossSeedDemand({ catalog, movies, tv, retention }: TestStores) {
  return {
    catalog: { getBookRow: catalog.getBookRow.bind(catalog) },
    movies: { target: movies.target.bind(movies) },
    tv: { target: tv.target.bind(tv) },
    retention: { get: retention.get.bind(retention) },
  };
}

export function forCrossSeedOffer({ selections, releaseInbox }: TestStores) {
  return {
    selections: { copy: selections.copy.bind(selections) },
    releaseInbox: { entries: releaseInbox.entries.bind(releaseInbox) },
  };
}

export function forCrossSeedPlan(s: TestStores) {
  return {
    getJsonState: s.settings.getJsonState.bind(s.settings),
    ...forCrossSeedDemand(s),
    crossSeed: {
      sourceDownloadPages: s.crossSeed.sourceDownloadPages.bind(s.crossSeed),
      sourceProofs: s.crossSeed.sourceProofs.bind(s.crossSeed),
      filePages: s.crossSeed.filePages.bind(s.crossSeed),
    },
    releaseHealth: {
      isOfferBlocked: s.releaseHealth.isOfferBlocked.bind(s.releaseHealth),
      isContentFileBlocked: s.releaseHealth.isContentFileBlocked.bind(s.releaseHealth),
    },
  };
}

export function forCurrentBookQualityBaseline({ assets, bookReleases }: TestStores) {
  return {
    assets: {
      editions: assets.editions.bind(assets),
      listAssetsByManifestation: assets.listAssetsByManifestation.bind(assets),
      getAssetFiles: assets.getAssetFiles.bind(assets),
    },
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
  };
}

export function forEnsurePresentIntent({ jobs, retention }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    retention: { get: retention.get.bind(retention), request: retention.request.bind(retention) },
  };
}

export function forFinalizeAudioEdition({ jobs, assets, bookReleases }: TestStores) {
  const parts = jobs.acquisitionParts;
  return {
    getJob: jobs.getJob.bind(jobs),
    acquisitionParts: {
      source: parts.source.bind(parts),
      destination: parts.destination.bind(parts),
      localOutput: parts.localOutput.bind(parts),
      proof: parts.proof.bind(parts),
      requestedParts: parts.requestedParts.bind(parts),
    },
    assets: {
      producerForAsset: assets.producerForAsset.bind(assets),
      editionPublisher: assets.editionPublisher.bind(assets),
      getAssetFiles: assets.getAssetFiles.bind(assets),
      isManifestationBlocked: assets.isManifestationBlocked.bind(assets),
      getManifestation: assets.getManifestation.bind(assets),
      stageSelection: assets.stageSelection.bind(assets),
      settleSelection: assets.settleSelection.bind(assets),
      editions: assets.editions.bind(assets),
      listAssetsByManifestation: assets.listAssetsByManifestation.bind(assets),
    },
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    discoveryDecision: jobs.discoveryDecision.bind(jobs),
    saveDiscoveryDecision: jobs.saveDiscoveryDecision.bind(jobs),
    transaction: jobs.transaction.bind(jobs),
    latestDiscovery: jobs.latestDiscovery.bind(jobs),
  };
}

export function forFinalizeBookUpgrade({ assets, jobs, settings, bookReleases, catalog }: TestStores) {
  const parts = jobs.acquisitionParts;
  const reviews = assets.reviews;
  return {
    assets: {
      reviews: { get: reviews.get.bind(reviews), finish: reviews.finish.bind(reviews) },
      getManifestation: assets.getManifestation.bind(assets),
      editions: assets.editions.bind(assets),
      listAssetsByManifestation: assets.listAssetsByManifestation.bind(assets),
      getAssetFiles: assets.getAssetFiles.bind(assets),
      producerForAsset: assets.producerForAsset.bind(assets),
      editionPublisher: assets.editionPublisher.bind(assets),
      isManifestationBlocked: assets.isManifestationBlocked.bind(assets),
      stageSelection: assets.stageSelection.bind(assets),
      settleSelection: assets.settleSelection.bind(assets),
    },
    transaction: jobs.transaction.bind(jobs),
    getJsonState: settings.getJsonState.bind(settings),
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    getJob: jobs.getJob.bind(jobs),
    acquisitionParts: {
      source: parts.source.bind(parts),
      destination: parts.destination.bind(parts),
      localOutput: parts.localOutput.bind(parts),
      proof: parts.proof.bind(parts),
    },
    catalog: { getBookRow: catalog.getBookRow.bind(catalog) },
  };
}

export function forGetBookTranscriptStatus({ assets, jobs, chapters }: TestStores) {
  return {
    assets: { editions: assets.editions.bind(assets), getAssetFiles: assets.getAssetFiles.bind(assets) },
    findQueuedOrRunningJobByManifestation: jobs.findQueuedOrRunningJobByManifestation.bind(jobs),
    chapters: { analysis: chapters.analysis.bind(chapters), transcript: chapters.transcript.bind(chapters) },
  };
}

export function forHasTorrentStewardshipBindings({ readStewardshipInventory }: TestStores) {
  return { readStewardshipInventory };
}

export function forHttpSession({ identity }: TestStores) {
  return {
    identity: {
      getSessionByTokenHash: identity.getSessionByTokenHash.bind(identity),
      touchSessionWithoutWaiting: identity.touchSessionWithoutWaiting.bind(identity),
    },
  };
}

export function forIdleTorrentUseRevision({ registrations }: TestStores) {
  return { registrations: { review: registrations.review.bind(registrations) } };
}

export function forItemMatches({ jobs, itemJobs, crossSeed, releaseInbox }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    itemJobs: {
      family: itemJobs.family.bind(itemJobs),
      feedRequests: itemJobs.feedRequests.bind(itemJobs),
    },
    crossSeed: { reuseOwner: crossSeed.reuseOwner.bind(crossSeed) },
    releaseInbox: { retainItemOffer: releaseInbox.retainItemOffer.bind(releaseInbox) },
    createJob: jobs.createJob.bind(jobs),
  };
}

export function forInspectRetentionCandidate(s: TestStores) {
  const base = forRetentionService(s);
  return {
    ...base,
    movies: { ...base.movies, activeRequestCount: s.movies.activeRequestCount.bind(s.movies) },
    retention: { ...base.retention, lastRequestAt: s.retention.lastRequestAt.bind(s.retention) },
  };
}

export function forJobCreation({ jobs }: TestStores) {
  return { createJob: jobs.createJob.bind(jobs) };
}

export function forJobLockKeys({ bookReleases, movies, tv, jobs, crossSeed }: TestStores) {
  return {
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    movies: {
      acquisition: movies.acquisition.bind(movies),
      publicationAcquisitionId: movies.publicationAcquisitionId.bind(movies),
    },
    tv: {
      acquisition: tv.acquisition.bind(tv),
      publicationAcquisitionId: tv.publicationAcquisitionId.bind(tv),
    },
    ownsSeed: jobs.ownsSeed.bind(jobs),
    crossSeed: { seedReceipt: crossSeed.seedReceipt.bind(crossSeed) },
  };
}

export function forMovieAdmission({ jobs, movies }: TestStores) {
  return { admit: jobs.admit.bind(jobs), movies: { acquisition: movies.acquisition.bind(movies) } };
}

export function forMovieRequestView({ jobs, movies }: TestStores) {
  return {
    getJob: jobs.getJob.bind(jobs),
    movies: {
      acquisitions: movies.acquisitions.bind(movies),
      downloads: movies.downloads.bind(movies),
      events: movies.events.bind(movies),
      movie: movies.movie.bind(movies),
      target: movies.target.bind(movies),
      requestById: movies.requestById.bind(movies),
      version: movies.version.bind(movies),
    },
  };
}

export function forPreferredAudioManifestationsForBooks({ catalog, assets }: TestStores) {
  return {
    catalog: { listAllBooks: catalog.listAllBooks.bind(catalog), getBookRow: catalog.getBookRow.bind(catalog) },
    assets: { editions: assets.editions.bind(assets), getAssetFiles: assets.getAssetFiles.bind(assets) },
  };
}

export function forPrepareBookDownload({ bookTorrents, reuse, bookReleases, catalog, releaseHealth }: TestStores) {
  return {
    bookTorrents: {
      get: bookTorrents.get.bind(bookTorrents),
      layout: bookTorrents.layout.bind(bookTorrents),
      reserve: bookTorrents.reserve.bind(bookTorrents),
      reclaimOrphan: bookTorrents.reclaimOrphan.bind(bookTorrents),
    },
    reuseTorrent: reuse.reuseTorrent,
    bookReleases: { forHash: bookReleases.forHash.bind(bookReleases) },
    catalog: { getBookRow: catalog.getBookRow.bind(catalog) },
    releaseHealth: {
      isOfferBlocked: releaseHealth.isOfferBlocked.bind(releaseHealth),
      assertEligible: releaseHealth.assertEligible.bind(releaseHealth),
    },
  };
}

export function forQueueAudioEditionRequest({ jobs, assets, catalog }: TestStores) {
  const parts = jobs.acquisitionParts;
  return {
    discoveryDecision: jobs.discoveryDecision.bind(jobs),
    acquisitionParts: { requestedParts: parts.requestedParts.bind(parts) },
    latestDiscovery: jobs.latestDiscovery.bind(jobs),
    getJobs: jobs.getJobs.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    assets: { editions: assets.editions.bind(assets) },
    transaction: jobs.transaction.bind(jobs),
    admit: jobs.admit.bind(jobs),
    catalog: { recordRequest: catalog.recordRequest.bind(catalog) },
  };
}

export function forQueueBookSelection({ jobs, catalog, assets, rankings }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    admit: jobs.admit.bind(jobs),
    catalog: { getBookRow: catalog.getBookRow.bind(catalog) },
    assets: { getManifestation: assets.getManifestation.bind(assets) },
    rankings: { save: rankings.save.bind(rankings) },
  };
}

export function forQueueCrossSeed(s: TestStores) {
  return {
    ...forCrossSeedDemand(s),
    selections: { copy: s.selections.copy.bind(s.selections) },
    releaseInbox: { entries: s.releaseInbox.entries.bind(s.releaseInbox) },
    getJobStatus: s.jobs.getJobStatus.bind(s.jobs),
    crossSeed: {
      saveReceipt: s.crossSeed.saveReceipt.bind(s.crossSeed),
      optimisticRegistration: s.crossSeed.optimisticRegistration.bind(s.crossSeed),
      hasRegistration: s.crossSeed.hasRegistration.bind(s.crossSeed),
      receipt: s.crossSeed.receipt.bind(s.crossSeed),
      attemptsForOffer: s.crossSeed.attemptsForOffer.bind(s.crossSeed),
      hasFiles: s.crossSeed.hasFiles.bind(s.crossSeed),
      contentRevision: s.crossSeed.contentRevision.bind(s.crossSeed),
    },
    createJob: s.jobs.createJob.bind(s.jobs),
    transaction: s.jobs.transaction.bind(s.jobs),
  };
}

export function forQueueMovieEviction(s: TestStores) {
  const inspection = forInspectRetentionCandidate(s);
  return {
    ...inspection,
    createJob: s.jobs.createJob.bind(s.jobs),
    retention: { ...inspection.retention, queueEviction: s.retention.queueEviction.bind(s.retention) },
  };
}

export function forQueuePeriodicJob({ jobs }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    latestJobByDedupePrefix: jobs.latestJobByDedupePrefix.bind(jobs),
  };
}

export function forQueueSelectedCrossSeeds(s: TestStores) {
  const queue = forQueueCrossSeed(s);
  return {
    ...queue,
    selections: { ...queue.selections, forSource: s.selections.forSource.bind(s.selections) },
  };
}

export function forQueueStaleMetadataHydration({ catalog, jobs }: TestStores) {
  return {
    catalog: { listBooksWithStaleOpenLibraryMetadata: catalog.listBooksWithStaleOpenLibraryMetadata.bind(catalog) },
    listJobsByType: jobs.listJobsByType.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
  };
}

export function forReadAudioEditionStatus({ jobs, assets }: TestStores) {
  const parts = jobs.acquisitionParts;
  return {
    discoveryDecision: jobs.discoveryDecision.bind(jobs),
    acquisitionParts: { requestedParts: parts.requestedParts.bind(parts) },
    latestDiscovery: jobs.latestDiscovery.bind(jobs),
    getJobs: jobs.getJobs.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    assets: { editions: assets.editions.bind(assets) },
  };
}

export function forReadBookTransfers({ jobs, bookTorrents, bookReleases }: TestStores) {
  return {
    activeBookDownloads: jobs.activeBookDownloads.bind(jobs),
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents) },
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
  };
}

export function forReadLibraryInventory({ settings, catalog, assets, movies, tv }: TestStores) {
  return {
    getSettings: settings.ensureSettings.bind(settings),
    catalog: { listAllBooks: catalog.listAllBooks.bind(catalog) },
    assets: { editions: assets.editions.bind(assets), getAssetFiles: assets.getAssetFiles.bind(assets) },
    movies: { targets: movies.targets.bind(movies), version: movies.version.bind(movies) },
    tv: {
      episode: tv.episode.bind(tv),
      targets: tv.targets.bind(tv),
      version: tv.version.bind(tv),
      activeEpisodes: tv.activeEpisodes.bind(tv),
    },
  };
}

export function forReadSelection({ selections }: TestStores) {
  return { selections: { get: selections.get.bind(selections) } };
}

export function forReconcileBookStorage({ catalog, assets }: TestStores) {
  return {
    catalog: { listAllBooks: catalog.listAllBooks.bind(catalog) },
    assets: {
      listAssetsByBook: assets.listAssetsByBook.bind(assets),
      getAssetFiles: assets.getAssetFiles.bind(assets),
      relocateAssetFile: assets.relocateAssetFile.bind(assets),
    },
  };
}

export function forRecordPublicationLatency(s: TestStores) {
  return {
    ...forStateTransaction(s),
    readAcquisitionEventTime: s.acquisitionLatency.readAcquisitionEventTime,
    claimAcquisitionLatency: s.acquisitionLatency.claimAcquisitionLatency,
  };
}

export function forRecoveryService({
  jobs: source, settings, readRecoveryInventory, recoveryCommands, contentLoss, retention, movies, tv,
}: TestStores, services?: {registrations:readonly FamilyRegistration[]}) {
  const jobs = services ? source.forFamilies(services.registrations.map(familyIdentity)) : source;
  return {
    discoveryDecision: jobs.discoveryDecision.bind(jobs),
    latestDiscovery: jobs.latestDiscovery.bind(jobs),
    transaction: jobs.transaction.bind(jobs),
    admit: jobs.admit.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    getJsonState: settings.getJsonState.bind(settings),
    readSettings: settings.readSettings.bind(settings),
    readRecoveryInventory,
    recoveryCommands: {
      operation: recoveryCommands.operation.bind(recoveryCommands),
      bind: recoveryCommands.bind.bind(recoveryCommands),
      receipt: recoveryCommands.receipt.bind(recoveryCommands),
      record: recoveryCommands.record.bind(recoveryCommands),
    },
    contentLoss: {
      inventory: contentLoss.inventory.bind(contentLoss),
      plan: contentLoss.plan.bind(contentLoss),
      invalidate: contentLoss.invalidate.bind(contentLoss),
    },
    retention: { get: retention.get.bind(retention) },
    movies: {
      movie: movies.movie.bind(movies),
      target: movies.target.bind(movies),
      version: movies.version.bind(movies),
    },
    tv: { publicationViewRows: tv.publicationViewRows.bind(tv) },
  };
}

export function forRefreshFeedOffer({ releaseInbox }: TestStores) {
  return { releaseInbox: { entries: releaseInbox.entries.bind(releaseInbox) } };
}

export function forRegisterBookDownload(s: TestStores) {
  return { ...forPrepareBookDownload(s), ...forRegistration(s) };
}

export function forRegistration({ jobs, registrations }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    registrations: {
      assertWritable: registrations.assertWritable.bind(registrations),
      admit: registrations.admit.bind(registrations),
      settleAdd: registrations.settleAdd.bind(registrations),
      release: registrations.release.bind(registrations),
    },
  };
}

export function forRegistrationReference({ registrationCache }: TestStores) {
  return { registrationCache: { registration: registrationCache.registration.bind(registrationCache) } };
}

export function forRehearsal({ settings, jobs }: TestStores) {
  return {
    getJsonState: settings.getJsonState.bind(settings),
    transaction: jobs.transaction.bind(jobs),
    getSettings: settings.ensureSettings.bind(settings),
    setJsonState: settings.setJsonState.bind(settings),
  };
}

export function forRememberSelectedCopies({ selections, bookReleases }: TestStores) {
  return {
    selections: { remember: selections.remember.bind(selections) },
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
  };
}

export function forRenewPlexOwnerToken({ jobs, settings }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    updateSettings: settings.updateSettings.bind(settings),
    getSettings: settings.ensureSettings.bind(settings),
    setJsonState: settings.setJsonState.bind(settings),
    getJsonState: settings.getJsonState.bind(settings),
  };
}

export function forReportConfirmedReleaseNuke({ jobs, settings, identity, releaseHealth, movies, retention }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    admit: jobs.admit.bind(jobs),
    getJsonState: settings.getJsonState.bind(settings),
    setJsonState: settings.setJsonState.bind(settings),
    identity: { getUserById: identity.getUserById.bind(identity) },
    releaseHealth: {
      activeMovieTargets: releaseHealth.activeMovieTargets.bind(releaseHealth),
      recordConfirmedNuke: releaseHealth.recordConfirmedNuke.bind(releaseHealth),
    },
    movies: { event: movies.event.bind(movies), activeRequestCount: movies.activeRequestCount.bind(movies) },
    retention: { get: retention.get.bind(retention) },
  };
}

export function forRequestBookTranscription({ assets, jobs, chapters }: TestStores) {
  return {
    assets: { editions: assets.editions.bind(assets), getAssetFiles: assets.getAssetFiles.bind(assets) },
    findQueuedOrRunningJobByManifestation: jobs.findQueuedOrRunningJobByManifestation.bind(jobs),
    chapters: { analysis: chapters.analysis.bind(chapters), transcript: chapters.transcript.bind(chapters) },
    createJob: jobs.createJob.bind(jobs),
  };
}

export function forRequestTvSelection({ jobs, retention, settings, tv, tvRetention, testRequests }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    retention: { get: retention.get.bind(retention), request: retention.request.bind(retention) },
    admit: jobs.admit.bind(jobs),
    getSettings: settings.ensureSettings.bind(settings),
    tv: {
      entry: tv.entry.bind(tv),
      publishedEpisodeKeys: tv.publishedEpisodeKeys.bind(tv),
      requestedEpisodeKeys: tv.requestedEpisodeKeys.bind(tv),
      entries: tv.entries.bind(tv),
      target: tv.target.bind(tv),
      recordSelection: tv.recordSelection.bind(tv),
      requestById: tv.requestById.bind(tv),
      claimGeneration: tv.claimGeneration.bind(tv),
      requests: tv.requests.bind(tv),
      wantedEpisodeIds: tv.wantedEpisodeIds.bind(tv),
      requestedEpisodes: tv.requestedEpisodes.bind(tv),
      missingEpisodes: tv.missingEpisodes.bind(tv),
    },
    tvRetention: { restoreDemand: tvRetention.restoreDemand.bind(tvRetention) },
    testRequests: { adopt: testRequests.adopt.bind(testRequests), mark: testRequests.mark.bind(testRequests) },
  };
}

export function forRetentionService({ settings, movies, retention, retentionInventory, contentLoss }: TestStores) {
  return {
    getJsonState: settings.getJsonState.bind(settings),
    readSettings: settings.readSettings.bind(settings),
    movies: {
      movie: movies.movie.bind(movies),
      target: movies.target.bind(movies),
      targets: movies.targets.bind(movies),
    },
    retention: {
      get: retention.get.bind(retention),
      retiredFileIds: retention.retiredFileIds.bind(retention),
      seedDownloads: retention.seedDownloads.bind(retention),
    },
    retentionInventory,
    contentLoss: { fileIds: contentLoss.fileIds.bind(contentLoss) },
  };
}

export function forReusableTvSources({ settings, jobs, releaseHealth, tv }: TestStores) {
  return {
    getJsonState: settings.getJsonState.bind(settings),
    jobExecutionGeneration: jobs.jobExecutionGeneration.bind(jobs),
    releaseHealth: { isOfferBlocked: releaseHealth.isOfferBlocked.bind(releaseHealth) },
    tv: { versionSources: tv.versionSources.bind(tv) },
  };
}

export function forRunCopyDispatch(s: TestStores) {
  const queue = forQueueSelectedCrossSeeds(s);
  return {
    ...queue,
    selections: {
      ...queue.selections,
      get: s.selections.get.bind(s.selections),
      keys: s.selections.keys.bind(s.selections),
    },
    crossSeed: {
      ...queue.crossSeed,
      reuseOwner: s.crossSeed.reuseOwner.bind(s.crossSeed),
      seedReceipt: s.crossSeed.seedReceipt.bind(s.crossSeed),
    },
    itemJobs: {
      family: s.itemJobs.family.bind(s.itemJobs),
      owned: s.itemJobs.owned.bind(s.itemJobs),
      seedScope: s.itemJobs.seedScope.bind(s.itemJobs),
    },
    operations: {
      claimIndependent: s.operations.claimIndependent.bind(s.operations),
      advance: s.operations.advance.bind(s.operations),
    },
    assets: { listAssetsByBook: s.assets.listAssetsByBook.bind(s.assets) },
  };
}

export function forScheduleBookCopies({ operations }: TestStores) {
  return { operations: { enqueue: operations.enqueue.bind(operations) } };
}

export function forScreenWithdrawal({ jobs, retention, movies, tv }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    withdrawWork: jobs.withdrawWork.bind(jobs),
    retention: { get: retention.get.bind(retention), withdraw: retention.withdraw.bind(retention) },
    movies: {
      openJobs: movies.openJobs.bind(movies),
      requestById: movies.requestById.bind(movies),
      withdrawRequest: movies.withdrawRequest.bind(movies),
    },
    tv: {
      openJobs: tv.openJobs.bind(tv),
      requestById: tv.requestById.bind(tv),
      withdrawRequest: tv.withdrawRequest.bind(tv),
    },
  };
}

export function forSelectedCopies({ selections }: TestStores) {
  return { selections: { forSource: selections.forSource.bind(selections) } };
}

export function forSelectedCopyOffer({ selections }: TestStores) {
  return { selections: { copy: selections.copy.bind(selections) } };
}

export function forSettingsRead({ settings }: TestStores) {
  return { readSettings: settings.readSettings.bind(settings) };
}

export function forSourcePolicy({ jobs, releaseHealth }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    releaseHealth: { isOfferBlocked: releaseHealth.isOfferBlocked.bind(releaseHealth) },
  };
}

export function forStageAudioEdition({ jobs, assets }: TestStores) {
  return {
    discoveryDecision: jobs.discoveryDecision.bind(jobs),
    saveDiscoveryDecision: jobs.saveDiscoveryDecision.bind(jobs),
    assets: { getManifestation: assets.getManifestation.bind(assets) },
  };
}

export function forStageBookRepair({ assets, jobs, settings, bookReleases, bookTorrents }: TestStores) {
  const reviews = assets.reviews;
  return {
    assets: {
      reviews: { get: reviews.get.bind(reviews), stage: reviews.stage.bind(reviews) },
      getManifestation: assets.getManifestation.bind(assets),
      editions: assets.editions.bind(assets),
      setManifestationPreference: assets.setManifestationPreference.bind(assets),
    },
    transaction: jobs.transaction.bind(jobs),
    getJsonState: settings.getJsonState.bind(settings),
    getJob: jobs.getJob.bind(jobs),
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents) },
  };
}

export function forStageBookUpgrade({ assets, jobs, settings, bookReleases }: TestStores) {
  const reviews = assets.reviews;
  return {
    assets: {
      reviews: { get: reviews.get.bind(reviews), stage: reviews.stage.bind(reviews) },
      getManifestation: assets.getManifestation.bind(assets),
      editions: assets.editions.bind(assets),
      setManifestationPreference: assets.setManifestationPreference.bind(assets),
      listAssetsByManifestation: assets.listAssetsByManifestation.bind(assets),
      getAssetFiles: assets.getAssetFiles.bind(assets),
    },
    transaction: jobs.transaction.bind(jobs),
    getJsonState: settings.getJsonState.bind(settings),
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
  };
}

export function forStartCrossSeedBackfill({ jobs, settings }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    setJsonState: settings.setJsonState.bind(settings),
    getJsonState: settings.getJsonState.bind(settings),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
  };
}

export function forStateRead({ settings }: TestStores) {
  return { getJsonState: settings.getJsonState.bind(settings) };
}

export function forStateTransaction({ jobs, settings }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    getJsonState: settings.getJsonState.bind(settings),
    setJsonState: settings.setJsonState.bind(settings),
  };
}

export function forStateWrite({ settings }: TestStores) {
  return {
    getJsonState: settings.getJsonState.bind(settings),
    setJsonState: settings.setJsonState.bind(settings),
  };
}

export function forStewardshipBindingPage({ readStewardshipInventory, settings }: TestStores) {
  return {
    readStewardshipInventory,
    readSettings: settings.readSettings.bind(settings),
  };
}

export function forTorrentCache(s: TestStores) {
  return {
    ...forStateTransaction(s),
    registrationCache: {
      namespace: s.registrationCache.namespace,
      blockedUntil: s.registrationCache.blockedUntil.bind(s.registrationCache),
      defer: s.registrationCache.defer.bind(s.registrationCache),
      get: s.registrationCache.get.bind(s.registrationCache),
      put: s.registrationCache.put.bind(s.registrationCache),
    },
  };
}

export function forTorrentRetirement({
  settings, bookTorrents, movies, jobs, registrations, testRequests, readTorrentRetirementConsumers, tv, retention, crossSeed, reuse, readStewardshipInventory, readStewardshipTitles,
}: TestStores) {
  return {
    getJsonState: settings.getJsonState.bind(settings),
    readSettings: settings.readSettings.bind(settings),
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents) },
    movies: { torrent: movies.torrent.bind(movies) },
    transaction: jobs.transaction.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    registrations: {
      state: registrations.state.bind(registrations),
      claim: registrations.claim.bind(registrations),
      finish: registrations.finish.bind(registrations),
      review: registrations.review.bind(registrations),
      intent: registrations.intent.bind(registrations),
      pendingIntents: registrations.pendingIntents.bind(registrations),
      bindingOperation: registrations.bindingOperation.bind(registrations),
      plan: registrations.plan.bind(registrations),
      advance: registrations.advance.bind(registrations),
    },
    testRequests: { historicalLinks: testRequests.historicalLinks.bind(testRequests) },
    readTorrentRetirementConsumers,
    tv: {
      acquisition: tv.acquisition.bind(tv),
      versionDownloads: tv.versionDownloads.bind(tv),
      publicationAcquisitionId: tv.publicationAcquisitionId.bind(tv),
      entry: tv.entry.bind(tv),
      target: tv.target.bind(tv),
      downloadBindings: tv.downloadBindings.bind(tv),
      requestById: tv.requestById.bind(tv),
      wantedEpisodeIds: tv.wantedEpisodeIds.bind(tv),
      version: tv.version.bind(tv),
      activeEpisodes: tv.activeEpisodes.bind(tv),
      packRetirementNomination: tv.packRetirementNomination.bind(tv),
    },
    retention: { get: retention.get.bind(retention) },
    crossSeed: { registrationOwner: crossSeed.registrationOwner.bind(crossSeed) },
    reuseTorrent: reuse.reuseTorrent,
    readStewardshipInventory,
    readStewardshipTitles,
  };
}

export function forTorrentStewardship(s: TestStores) {
  return {
    readStewardshipInventory: s.readStewardshipInventory,
    readStewardshipTitles: s.readStewardshipTitles,
    readSettings: s.settings.readSettings.bind(s.settings),
    ...forStateTransaction(s),
    setStewardshipBindingProof: s.setStewardshipBindingProof,
  };
}

export function forTranscriptReads({ assets, chapters }: TestStores) {
  return {
    assets: { getManifestationWithContainers: assets.getManifestationWithContainers.bind(assets) },
    chapters: { transcript: chapters.transcript.bind(chapters) },
  };
}

export function forTransferReads({ jobs, bookTorrents, bookReleases, releaseHealth, settings, movies, tv }: TestStores) {
  return {
    activeBookDownloads: jobs.activeBookDownloads.bind(jobs),
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents), members: bookTorrents.members.bind(bookTorrents) },
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    releaseHealth: { assertEligible: releaseHealth.assertEligible.bind(releaseHealth) },
    getJobStatuses: jobs.getJobStatuses.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    readSettings: settings.readSettings.bind(settings),
    movies: {
      downloads: movies.downloads.bind(movies),
      requestById: movies.requestById.bind(movies),
      latestAcquisition: movies.latestAcquisition.bind(movies),
      latestTransferStage: movies.latestTransferStage.bind(movies),
    },
    tv: {
      showDownloadingAcquisitions: tv.showDownloadingAcquisitions.bind(tv),
      downloadBindings: tv.downloadBindings.bind(tv),
    },
  };
}

export function forTvAdmission({ tv, jobs }: TestStores) {
  return { tv: { acquisition: tv.acquisition.bind(tv) }, admit: jobs.admit.bind(jobs) };
}

export function forTvRetentionService({ settings, jobs, tvRetention, tv, retention }: TestStores) {
  return {
    getJsonState: settings.getJsonState.bind(settings),
    createJob: jobs.createJob.bind(jobs),
    readSettings: settings.readSettings.bind(settings),
    tvRetention: {
      inventory: tvRetention.inventory.bind(tvRetention),
      selected: tvRetention.selected.bind(tvRetention),
      eviction: tvRetention.eviction.bind(tvRetention),
      queue: tvRetention.queue.bind(tvRetention),
      assert: tvRetention.assert.bind(tvRetention),
      withFence: tvRetention.withFence.bind(tvRetention),
      demandChanged: tvRetention.demandChanged.bind(tvRetention),
      restoreSelection: tvRetention.restoreSelection.bind(tvRetention),
    },
    tv: { target: tv.target.bind(tv), publicationViewRows: tv.publicationViewRows.bind(tv) },
    retention: { get: retention.get.bind(retention) },
  };
}

export function forWatermarkLegacyGeneratedCovers({ catalog }: TestStores) {
  return {
    catalog: {
      listAllBooks: catalog.listAllBooks.bind(catalog),
      getBookRow: catalog.getBookRow.bind(catalog),
      updateBookMetadata: catalog.updateBookMetadata.bind(catalog),
    },
  };
}

export function forWithdraw({ jobs, catalog, retention, movies, tv }: TestStores) {
  return {
    transaction: jobs.transaction.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    catalog: { deleteBook: catalog.deleteBook.bind(catalog) },
    retention: { get: retention.get.bind(retention), evict: retention.evict.bind(retention) },
    movies: { target: movies.target.bind(movies), withdrawRequest: movies.withdrawRequest.bind(movies) },
    tv: { target: tv.target.bind(tv), withdrawRequest: tv.withdrawRequest.bind(tv) },
  };
}
