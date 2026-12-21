import {
  backfillStatus, cancelBackfill, createCrossSeed, crossSeedStatus, latestBackfill,
  previewCrossSeed, reportNuked, startBackfill,
} from "../../application/cross-seed";
import type { AppSettings } from "@podible/application/settings-schema";
import { crossSeedPlan } from "../../media/cross-seed";
import {
  cancelCrossSeedBackfill, crossSeedBackfillStatus, latestCrossSeedBackfill, startCrossSeedBackfill,
} from "../../media/cross-seed-backfill";
import type { CrossSeedReceipt, CrossSeedRepo } from "../../media/cross-seed-state";
import { cachedReleaseMetainfo } from "../../media/offers";
import { reportConfirmedReleaseNuke } from "../../media/release-health";
import { crossSeedOffer, queueCrossSeed } from "../../media/seed-queue";
import { crossSeedRouter } from "../../rpc/cross-seed-router";
import { bind, bindPrivate, type RpcServices } from "./binding";

type Sources = { getSettings(): AppSettings; crossSeed: Pick<CrossSeedRepo, "receipt" | "receipts"> }
  & Parameters<typeof startCrossSeedBackfill>[0]
  & Parameters<typeof cancelCrossSeedBackfill>[0]
  & Parameters<typeof reportConfirmedReleaseNuke>[0]
  & Parameters<typeof cachedReleaseMetainfo>[0]
  & Parameters<typeof crossSeedPlan>[0]
  & Parameters<typeof queueCrossSeed>[0];

function receipt({ command, commandHash, jobId, createdAt, origin, outcome }: CrossSeedReceipt) {
  return { command, commandHash, jobId, createdAt, origin, outcome };
}

export function bindings(source: Sources, { movieServices }: RpcServices) {
  const { routes } = crossSeedRouter;
  return [
    bind(routes.startBackfill, startBackfill, () => ({ start: input => startCrossSeedBackfill(source, input) })),
    bind(routes.backfillStatus, backfillStatus, () => ({ progress: page => crossSeedBackfillStatus(source, page) })),
    bind(routes.backfillLatest, latestBackfill, () => ({ latest: () => latestCrossSeedBackfill(source).backfill })),
    bind(routes.cancelBackfill, cancelBackfill, () => ({ cancel: id => cancelCrossSeedBackfill(source, id) })),
    bindPrivate(routes.reportNuked, reportNuked, ({ userId }, input) => {
      let result: ReturnType<typeof reportConfirmedReleaseNuke>;
      return {
        input,
        dependencies: { confirmAndReplace(report) { result = reportConfirmedReleaseNuke(source, report, userId); } },
        present: () => result,
      };
    }),
    bind(routes.preview, previewCrossSeed, () => ({
      async loadCandidate(command) {
        const offer = crossSeedOffer(source, command);
        const bytes = await (movieServices?.fetchMetainfo(offer, "preview") ?? cachedReleaseMetainfo(source, offer, "preview"));
        return {
          async estimate() {
            const plan = await crossSeedPlan(source, source.getSettings(), command, bytes);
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
      queue: command => receipt(queueCrossSeed(source, command, "manual")),
    })),
    bind(routes.status, crossSeedStatus, (_, { operationId, limit }) => operationId ? {
      selected() {
        const row = source.crossSeed.receipt(operationId);
        return row && receipt(row);
      },
    } : { recent: () => source.crossSeed.receipts(limit).map(receipt) }),
  ];
}
