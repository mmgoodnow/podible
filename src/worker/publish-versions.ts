import { reconcileBatch, type PublicationBatch } from "@podible/engine/activation";
import { recordPublicationLatency, recordViewLatency, savedCompletionTime } from "../media/acquisition-latency";
import { dispatchVideoCopies, runCopyDispatch, scheduleVideoCopies } from "../media/reuse-dispatch";
import { rememberSelectedCopies } from "../media/selected-copies";
import type { ReleaseOffer } from "../media/release-offer";
import type { MovieRun } from "../movies/acquisition-input";
import type { TvRun } from "../tv/acquisition-input";
import { durableStep } from "./context";
import { publishWhenVerified, videoPublicationInventory } from "./media-completion";

type Guard = {
  expectedRevision: number;
  validate(): void;
  verifyRoster(): Promise<boolean>;
  onPromote(): void;
};

type Plan = {
  media: "movie" | "tv";
  identity: NonNullable<Parameters<typeof publishWhenVerified>[1]["identity"]>;
  source?: Parameters<typeof videoPublicationInventory>[4];
  section: string;
  scope: string[];
  partial?: PublicationBatch["partial"];
  copies?: { prefix: string; key: string };
  event: string;
  message: string;
  publishingEvent: string;
  publicationEvent: string;
  failure: string;
  demand?: { wanted(): number[] | undefined; changed: new () => Error };
  promotion?: Omit<Guard, "onPromote"> & {
    rejected: new (message: string) => Error;
    retain(message: string): void;
    ranking?(key: string): { offer: ReleaseOffer; review: { matchingOffers?: ReleaseOffer[] } };
  };
  publish(options: {
    targetId: number; versionId: number; batch: PublicationBatch; assertActive(): void;
    scan: boolean; pendingIsExpected: boolean; onReconcile(ms: number): void;
    guard?: Guard; wanted?: () => number[] | undefined;
  }): Promise<boolean>;
};

export async function publishVersion(run: MovieRun | TvRun, plan: Plan) {
  const { ctx, repo, roots, active, acquisition, target, services } = run;
  const { media, identity, source, copies, promotion, demand } = plan;
  const { versionId, acquisitionId } = identity;
  const targetId = target.id;
  const scope = { media, targetId };
  const inventory = await videoPublicationInventory(ctx, repo, roots.contentRoot, versionId, source);
  active();
  const batch: PublicationBatch = {
    inventory, scope: plan.scope, partial: promotion ? undefined : plan.partial,
    finish() { active(); repo.finishAcquisition(acquisitionId); },
  };
  if (copies && !promotion) await durableStep(ctx, copies.prefix + ":cross-seed-copies", () => {
    active();
    dispatchVideoCopies(ctx.repo, scope, acquisitionId, copies.key);
  });
  run.emit(plan.event, "publishing", plan.message);
  const completeAt = source && savedCompletionTime(repo.torrent(source.ref.clientId, source.ref.nativeId)?.observation_json);
  let dispatchId: string | undefined;
  // Persist the copy intent inside the guarded selection transaction, never
  // dispatch it until the transaction and verification have both succeeded.
  const guard: Guard | undefined = promotion && {
    expectedRevision: promotion.expectedRevision,
    validate: promotion.validate,
    verifyRoster: promotion.verifyRoster,
    onPromote() {
      if (!copies) throw new Error("Missing TV promotion offer");
      const ranking = promotion.ranking?.(copies.key);
      if (ranking) rememberSelectedCopies(ctx.repo, scope, acquisitionId, ranking.offer, ranking.review.matchingOffers);
      dispatchId = scheduleVideoCopies(ctx.repo, scope, acquisitionId, copies.key);
    },
  };
  let retained = false, withdrawn = false;
  const staged = () => repo.publications().find(row => row.target_id === targetId);
  await publishWhenVerified(ctx, {
    inventory, identity, section: plan.section, timing: services.timing, assertActive: active,
    isStaged: () => staged()?.version_id === versionId,
    failure: plan.failure,
    async attempt(scan, pendingIsExpected) {
      const pending = staged();
      if ((demand || promotion) && pending && pending.version_id !== versionId) return false;
      active();
      for (let retry = false; ; retry = true) {
        try {
          return await plan.publish({ targetId, versionId, batch, assertActive: active, guard,
            wanted: guard ? undefined : demand?.wanted, scan: scan || retry, pendingIsExpected,
            onReconcile: ms => recordViewLatency(ctx.repo, media, ms) });
        } catch (error) {
          if (promotion && error instanceof promotion.rejected) {
            promotion.retain(error.message);
            retained = true;
            return true;
          }
          if (!demand || !(error instanceof demand.changed)) throw error;
          // Recheck under the write lock. A changed nonempty projection
          // needs a fresh scan, never the proof for the previous members.
          withdrawn = ctx.repo.transaction(() => {
            active();
            if (demand.wanted()?.length !== 0) return false;
            reconcileBatch(batch, { withdrawn: true });
            return true;
          });
          if (withdrawn) return true;
          if (retry) throw error;
        }
      }
    },
  });
  if (retained) return "done" as const;
  if (dispatchId) runCopyDispatch(ctx.repo, dispatchId);
  if (!withdrawn) recordPublicationLatency(ctx.repo, { media, acquisitionId, queuedAt: acquisition.created_at,
    completeAt, publishingEvent: plan.publishingEvent, publicationEvent: plan.publicationEvent });
  ctx.onAcquisitionChange?.();
  return "done" as const;
}
