import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { identity, settings } from "../persistence/accounts";
import { catalog } from "../persistence/books";
import { retention, selections } from "../persistence/lifecycle";
import { movies, tv } from "../persistence/video";
import { crossSeed, releaseHealth, releaseInbox } from "../persistence/transfers";
import {
  backfillStatus, cancelBackfill, createCrossSeed, crossSeedStatus, latestBackfill,
  previewCrossSeed, reportNuked, startBackfill,
} from "../../application/cross-seed";
import { defaultSettings } from "@podible/application/settings";
import { metainfoCache } from "./book-inputs";
import { crossSeedPlan } from "../../media/cross-seed";
import {
  cancelCrossSeedBackfill, crossSeedBackfillStatus, latestCrossSeedBackfill, startCrossSeedBackfill,
} from "../../media/cross-seed-backfill";
import type { CrossSeedReceipt } from "../../media/cross-seed-state";
import { cachedReleaseMetainfo } from "../../media/offers";
import { reportConfirmedReleaseNuke } from "../../media/release-health";
import { crossSeedOffer, queueCrossSeed } from "../../media/seed-queue";
import { crossSeedRouter } from "../../rpc/cross-seed-router";
import { bind, bindPrivate, type RpcServices } from "./binding";

function receipt({ command, commandHash, jobId, createdAt, origin, outcome }: CrossSeedReceipt) {
  return { command, commandHash, jobId, createdAt, origin, outcome };
}

export function bindings(db: Database, jobs: JobStore, movieServices?: RpcServices["movieServices"]) {
  const beforeWrite = jobs.writeFence(db);
  const config = settings(db, beforeWrite);
  const accounts = identity(db);
  const seeds = crossSeed(db, beforeWrite);
  const health = releaseHealth(db, beforeWrite);
  const presence = retention(db);
  const books = catalog(db, jobs);
  const film = movies(db, beforeWrite);
  const shows = tv(db);
  const selected = selections(db);
  const inbox = releaseInbox(db);
  const cache = metainfoCache(db, jobs);
  const transaction = jobs.transaction.bind(jobs);
  const createJob = jobs.createJob.bind(jobs);
  const getJobStatus = jobs.getJobStatus.bind(jobs);
  const getJsonState = config.getJsonState.bind(config);
  const setJsonState = config.setJsonState.bind(config);
  const progress = { getJsonState, getJobStatus };
  const backfill = { ...progress, transaction, setJsonState };
  const reportStore = {
    transaction, getJsonState, setJsonState, admit: jobs.admit.bind(jobs),
    identity: { getUserById: accounts.getUserById.bind(accounts) },
    releaseHealth: {
      recordConfirmedNuke: health.recordConfirmedNuke.bind(health),
      activeMovieTargets: health.activeMovieTargets.bind(health),
    },
    movies: { activeRequestCount: film.activeRequestCount.bind(film), event: film.event.bind(film) },
    retention: { get: presence.get.bind(presence) },
  };
  const offers = {
    selections: { copy: selected.copy.bind(selected) },
    releaseInbox: { entries: inbox.entries.bind(inbox) },
  };
  const demand = {
    catalog: { getBookRow: books.getBookRow.bind(books) },
    movies: { target: film.target.bind(film) },
    tv: { target: shows.target.bind(shows) },
    retention: { get: presence.get.bind(presence) },
  };
  const inventory = {
    ...demand, getJsonState,
    crossSeed: {
      filePages: seeds.filePages.bind(seeds),
      sourceDownloadPages: seeds.sourceDownloadPages.bind(seeds),
      sourceProofs: seeds.sourceProofs.bind(seeds),
    },
    releaseHealth: {
      isOfferBlocked: health.isOfferBlocked.bind(health),
      isContentFileBlocked: health.isContentFileBlocked.bind(health),
    },
  };
  const queue = {
    ...demand, ...offers, transaction, createJob, getJobStatus,
    crossSeed: {
      optimisticRegistration: seeds.optimisticRegistration.bind(seeds),
      hasRegistration: seeds.hasRegistration.bind(seeds),
      saveReceipt: seeds.saveReceipt.bind(seeds),
      contentRevision: seeds.contentRevision.bind(seeds),
      receipt: seeds.receipt.bind(seeds),
      hasFiles: seeds.hasFiles.bind(seeds),
      attemptsForOffer: seeds.attemptsForOffer.bind(seeds),
    },
  };
  const { routes } = crossSeedRouter;
  return [
    bind(routes.startBackfill, startBackfill, () => ({ start: input => startCrossSeedBackfill({ ...backfill, createJob }, input) })),
    bind(routes.backfillStatus, backfillStatus, () => ({ progress: page => crossSeedBackfillStatus(progress, page) })),
    bind(routes.backfillLatest, latestBackfill, () => ({ latest: () => latestCrossSeedBackfill(progress).backfill })),
    bind(routes.cancelBackfill, cancelBackfill, () => ({ cancel: id => cancelCrossSeedBackfill({ ...backfill, markJobCancelled: jobs.markJobCancelled.bind(jobs) }, id) })),
    bindPrivate(routes.reportNuked, reportNuked, ({ userId }, input) => {
      let result: ReturnType<typeof reportConfirmedReleaseNuke>;
      return {
        input,
        dependencies: { confirmAndReplace(report) { result = reportConfirmedReleaseNuke(reportStore, report, userId); } },
        present: () => result,
      };
    }),
    bind(routes.preview, previewCrossSeed, () => ({
      async loadCandidate(command) {
        const offer = crossSeedOffer(offers, command);
        const bytes = await (movieServices?.fetchMetainfo(offer, "preview") ?? cachedReleaseMetainfo(cache, offer, "preview"));
        return {
          async estimate() {
            const plan = await crossSeedPlan(inventory, config.readSettings() ?? defaultSettings(), command, bytes);
            const { likelyReuseBytes, totalBytes } = plan.summary;
            return {
              candidateHash: plan.candidate.identity.v1, status: plan.status, likelyReuseBytes, totalBytes,
              reasons: plan.reasons, verification: plan.verification,
            };
          },
        };
      },
    })),
    bind(routes.create, createCrossSeed, () => ({
      queue: command => receipt(queueCrossSeed(queue, command, "manual")),
    })),
    bind(routes.status, crossSeedStatus, (_, { operationId, limit }) => operationId ? {
      selected() {
        const row = seeds.receipt(operationId);
        return row && receipt(row);
      },
    } : { recent: () => seeds.receipts(limit).map(receipt) }),
  ];
}
