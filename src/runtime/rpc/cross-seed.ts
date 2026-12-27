import { stateWrites } from "./shared-inputs";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { identity, settings } from "../persistence/accounts";
import { catalog } from "../persistence/books";
import { retention } from "../persistence/lifecycle";
import { movies, tv } from "../persistence/video";
import { crossSeed, releaseHealth } from "../persistence/transfers";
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
import { activeItems, crossSeedOffer, manualSeed } from "../persistence/engine-seed";
import { registrationFor } from "../../worker/lifecycle/readers";
import { manualEvidence } from "../persistence/engine-feed";
import { crossSeedRouter } from "../../rpc/cross-seed-router";
import { bind, bindPrivate, type RpcServices } from "./binding";

function receipt({ command, commandHash, jobId, createdAt, origin, outcome }: CrossSeedReceipt) {
  return { command, commandHash, jobId, createdAt, origin, outcome };
}

export function bindings(db: Database, jobs: JobStore, movieServices?: RpcServices["movieServices"]) {
  const beforeWrite = jobs.writeFence(db);
  const config = settings(db, beforeWrite);
  const seeds = crossSeed(db, beforeWrite);
  const health = releaseHealth(db, beforeWrite);
  const presence = retention(db);
  const film = movies(db, beforeWrite);
  const cache = metainfoCache(db, jobs);
  const state = stateWrites(jobs, config);
  const { getJsonState, transaction } = state;
  const { createJob, getJobStatus } = methods(jobs, "createJob", "getJobStatus");
  const progress = { getJsonState, getJobStatus };
  const backfill = { ...state, getJobStatus };
  const reportStore = {
    ...state, admit: jobs.admit.bind(jobs),
    identity: methods(identity(db), "getUserById"),
    releaseHealth: methods(health, "recordConfirmedNuke", "activeMovieTargets"),
    movies: methods(film, "activeRequestCount", "event"),
    retention: methods(presence, "get"),
  };
  const demand = {
    catalog: methods(catalog(db, jobs), "getBookRow"),
    movies: methods(film, "target"),
    tv: methods(tv(db), "target"),
    retention: methods(presence, "get"),
  };
  const inventory = {
    ...demand, getJsonState,
    crossSeed: methods(seeds, "filePages", "sourceDownloadPages", "sourceProofs"),
    releaseHealth: methods(health, "isOfferBlocked", "isContentFileBlocked"),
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
        if (!activeItems(db,command.scope).length) throw Error("No active requested files for this target");
        const offer = crossSeedOffer(db, command);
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
      queue: command => transaction(()=>{
        const {scope}=command;
        const reader=registrationFor(scope.media==="audio"?"audiobook":scope.media);
        return receipt(manualSeed(db,command,row=>manualEvidence(db,reader,scope,row)));
      }),
    })),
    bind(routes.status, crossSeedStatus, (_, { operationId, limit }) => operationId ? {
      selected() {
        const row = seeds.receipt(operationId);
        return row && receipt(row);
      },
    } : { recent: () => seeds.receipts(limit).map(receipt) }),
  ];
}
