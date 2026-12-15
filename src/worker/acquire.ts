import { bookFormats } from "../media/formats";
import { createHash } from "node:crypto";
import { acquire, RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import type { BookProgress } from "./book-operation";
import { fingerprint } from "../media/ranking";
import { selectionCheckpoint } from "./selection";
import { rankingDigest, readBookChoices, saveBookRanking } from "./book-selection";
import { rankedChoices, reviewSequence } from "@podible/engine/choices";
import { bookRegistration, reconcileBookRegistration } from "./book-registration";
import { bookDemand, requestedForJob } from "./book-demand";
import { acceptCandidate } from "@podible/engine/rules";
import { rejectedBookOffer, selectSearchCandidates } from "../library/agents";
import { retainedRegistration } from "../library/book-releases";
import { dispatchSnatchGroup, rejectedSnatch } from "../library/service";
import { currentBookQualityBaseline, bookAutomaticUpgradeAllowed, pendingBookReview, finalizeBookUpgrade, validateBookRepair } from "../library/quality-state";
import { bookPartWriters } from "../library/book-parts";
import { assessBookUpgrade } from "../library/quality-agent";
import { assessBookQuality, type BookQualityAssessment } from "../library/quality";
import type { JobRow, MediaType } from "../app-types";
import { assertWorkerActive, durableStep, workerLog, type WorkerContext } from "./context";
import { bookTransferIntent, directedSearch } from "../media/book-search";
import { isExecutionInterruption } from "../runtime/execution-control";
import { selectWithIndexerRecovery } from "./indexer-search";
import { z } from "zod";
import type { TorznabResult } from "../library/torznab";
import { audioEditionLabels, audioEditionSchema, markAudioEditionNoMatch, requireAudioEditionRequest, type AudioEdition } from "../library/audio-editions";
import { normalizeInfoHash } from "../media/torrent";
import { releaseOfferFromResult } from "../media/release-offer";

export type AcquirePayload = {
  remainingChoices?: string;
  oneShot?: boolean;
  bookId?: number;
  media?: MediaType[];
  forceAgent?: boolean;
  priorFailure?: boolean;
  requireResult?: boolean;
  notifyOnFailure?: boolean;
  failureContext?: string | null;
  rejectedUrls?: string[];
  rejectedGuids?: string[];
  rejectedInfoHashes?: string[];
  /** Server-owned durable inbox references; never accepted from search/snatch RPC payloads. */
  feedCandidateIds?: number[];
  feedRoutingNote?: string;
  /** New RSS dispatch deliberately considers an already imported slot; old jobs retain missing-only semantics. */
  considerUpgrade?: boolean;
  repairReviewJobId?: number;
  /** Set only by the dedicated audio edition request service. */
  audioEdition?: AudioEdition;
};

const feedCandidateSchema = z.array(z.number().int().positive()).min(1).max(1000);
class DemandEnded extends Error {}

// Import closes each transfer reservation before the edition review. If the
// last reader left then, the next ordinary request owns the unfinished review.
async function resumeBookReview(ctx: WorkerContext, bookId: number, media: MediaType, wanted: () => boolean) {
  const {repo} = ctx;
  if (!bookAutomaticUpgradeAllowed(repo,bookId,media)) return false;
  for (const edition of repo.assets.listManifestationsByBook(bookId)) {
    if (edition.kind !== media || edition.preferred_score >= 0) continue;
    const intent = pendingBookReview(repo,bookId,media,edition.id);
    if (!intent) continue;
    if (intent.baseline === null && repo.assets.editions(bookId)[media]) continue;
    const assets = repo.assets.listAssetsByManifestation(edition.id);
    if (assets.length !== intent.parts) continue;
    const parts = bookPartWriters(repo, intent, assets);
    if (parts.kind === "mismatch") continue;
    if (parts.kind === "mapped") {
      if (!parts.writers.every(writer => writer.status === "succeeded" && repo.requiresRequest(writer))) continue;
    } else if (!assets.every((asset,index) => {
      if (!asset.source_release_id || asset.sequence_in_manifestation !== index) return false;
      const producer = repo.assets.producerForAsset(asset.id);
      const owner = repo.acquisitionParts ? producer && repo.getJob(producer) :
        repo.listReleaseDownloadJobs(asset.source_release_id)[0];
      if (!owner || owner.type !== "download" || owner.status !== "succeeded" ||
          owner.book_id !== bookId || !repo.requiresRequest(owner) ||
          repo.assets.findAssetByProducer(owner.id)?.id !== asset.id) return false;
      const part = bookTransferIntent.parse(JSON.parse(owner.payload_json ?? "{}"));
      return part.manifestationId === edition.id && part.sequenceInManifestation === index &&
        part.audioEditionRequestId === undefined && part.repairReviewJobId === undefined;
    })) continue;
    if (!wanted()) return false;
    try {
      const status = await finalizeBookUpgrade(repo,ctx.getSettings(),edition.id,ctx.modelProvider,
        () => assertWorkerActive(ctx), () => { if (!wanted()) throw new DemandEnded(); });
      if (status === "active") return true;
    } catch (error) {
      if (error instanceof DemandEnded) return false;
      throw error;
    }
  }
  return false;
}

// Quality applies to the whole edition. A part of a losing group can still
// contribute to a different edition, even in this same search.
function editionIdentity(parts: TorznabResult[]) {
  const offers = parts.map(releaseOfferFromResult);
  if (offers.length === 1) return {key:offers[0]!.key,hash:offers[0]!.infoHash ?? undefined};
  const keys = offers.map(o => o.infoHash?.toLowerCase() ?? o.key);
  return {key:"group:"+createHash("sha256").update(JSON.stringify(keys)).digest("hex")};
}

function currentFeedCandidates(ctx: WorkerContext, ids: number[], media: MediaType) {
  const entries = ctx.repo.releaseInbox.entries(ids);
  if (entries.length !== new Set(ids).size) throw new Error("Book RSS inbox candidates are missing");
  if (entries.some((entry) => entry.result.mediaType !== media))
    throw new Error("Book RSS candidate has the wrong media type");
  return entries.map((entry) => ({ id: entry.id, result: entry.result as TorznabResult }));
}

function feedNeedsBook(ctx: WorkerContext, bookId: number, media: MediaType, considerUpgrade = false) {
  const book = ctx.repo.catalog.getBook(bookId);
  return !!book && !!bookDemand(ctx.repo, book, media, considerUpgrade &&
    (!!ctx.modelProvider || !!ctx.getSettings().agents.apiKey.trim()));
}

function selectionNote(media: MediaType, decision: { mode: string; trigger: string; confidence: number; reason: string }): string {
  const prefix = decision.mode === "agent" ? "Agent selected" : "Deterministic search selected";
  return `${prefix} this ${media} manifestation (confidence ${decision.confidence.toFixed(2)}, trigger ${decision.trigger}): ${decision.reason}`;
}

export async function processAcquireJob(ctx: WorkerContext, job: JobRow, progress?: BookProgress): Promise<"done"> {
  const settings = ctx.getSettings();
  const payload = job.payload_json ? (JSON.parse(job.payload_json) as AcquirePayload) : {};
  const audioEdition = payload.audioEdition === undefined ? undefined : audioEditionSchema.parse(payload.audioEdition);
  if (audioEdition) {
    if (!payload.bookId || job.book_id !== payload.bookId || payload.media?.length !== 1 || payload.media[0] !== "audio" ||
        payload.feedCandidateIds !== undefined || payload.considerUpgrade || payload.repairReviewJobId !== undefined)
      throw new Error("Invalid targeted audiobook acquisition");
    requireAudioEditionRequest(ctx.repo, job.id, payload.bookId, audioEdition);
  }
  if (payload.feedCandidateIds !== undefined) {
    feedCandidateSchema.parse(payload.feedCandidateIds);
    if (payload.media?.length !== 1 || !bookFormats.includes(payload.media[0]))
      throw new Error("Book RSS acquisition requires exactly one media type");
  }
  if (!payload.bookId) {
    return "done";
  }
  const book = await durableStep(ctx, "book", () => ctx.repo.catalog.getBookRow(payload.bookId!));
  if (!book) {
    return "done";
  }
  const mediaList: MediaType[] = payload.media?.length ? [...new Set(payload.media)] : [...bookFormats];
  const skipped = new Set<MediaType>();
  const held = new Set<MediaType>();
  const authority = ctx.repo.jobAuthority(job);
  const requiresDemand = authority === null
    ? payload.oneShot !== true && !audioEdition && payload.repairReviewJobId === undefined
    : authority !== "independent" && authority !== "both";
  const wanted = (media: MediaType) => {
    if (!requiresDemand) return true;
    if (skipped.has(media)) return false;
    if (requestedForJob(ctx.repo, job.id, book.id, media)) return true;
    skipped.add(media);
    return false;
  };
  const pending = mediaList.map(async (media) => {
      const result: {
        snatchSucceeded: boolean;
        snatchError: string | null;
        noResultReason: string | null;
      } = {
        snatchSucceeded: false,
        snatchError: null,
        noResultReason: null,
      };

      let saved = progress?.read(media);
      if (saved === "queued") return { ...result, snatchSucceeded: true };
      if (saved?.ranking && rankingDigest(saved, saved.ranking.rules, saved.ranking.backup) !== saved.ranking.digest)
        throw new Error("Mismatched book ranking");
      if (!saved?.adding && !wanted(media)) return result;
      if (!saved && requiresDemand && !directedSearch(payload) && !payload.feedCandidateIds &&
          !payload.remainingChoices && !payload.considerUpgrade && !audioEdition && !payload.repairReviewJobId) {
        if (await resumeBookReview(ctx,book.id,media,() => wanted(media))) {
          progress?.save(media,"queued");
          return {...result,snatchSucceeded:true};
        }
        if (!wanted(media)) return result;
      }
      const feedEligible = payload.feedCandidateIds
        ? await durableStep(ctx, `${media}:feed-eligibility`, () => feedNeedsBook(ctx, book.id, media, payload.considerUpgrade))
        : true;
      const repair = payload.repairReviewJobId === undefined ? null :
        validateBookRepair(ctx.repo, book.id, media, payload.repairReviewJobId);
      const baseline = audioEdition ? null : await durableStep(ctx, `${media}:quality-baseline`, () => repair ? null : currentBookQualityBaseline(ctx.repo, book.id, media));
      const rejected = ctx.repo.candidateHistory(job.id,"discovery:"+job.id,media+":"+book.id);
      const rules = fingerprint([book.id,book.title,book.author,media,audioEdition,payload.repairReviewJobId,
        baseline?.fingerprint,settings.agents.editionPreference]);
      const registration = selectionCheckpoint(rejected, [
        job.id, ctx.repo.jobExecutionGeneration(job.id), book.id, media, audioEdition, payload.repairReviewJobId,
        baseline?.fingerprint, settings.agents.editionPreference,
      ]);
      // A child may have failed while the parent was awaiting an add reply.
      // Even a fixed choice that cannot queue a replacement closes the group.
      const delegated = () => {
        const current = progress?.read(media);
        const id = current && current !== "queued" && current.approved?.remainingChoices;
        return !!id && ctx.repo.recoveries.forRanking(id).reservation.delegated;
      };
      // A child can reject its files while demand is absent. Settle any later
      // add as observation only; renewed demand must advance the whole choice.
      const failedPart = saved?.approved?.submitted?.some(({releaseId, cache}) => {
        const part = ctx.repo.bookReleases.get(releaseId);
        if (!part || part.book_id !== book.id || part.media_type !== media || part.info_hash !== cache.infoHash)
          throw new Error("Submitted book part changed ownership");
        return part.status === "failed" && !retainedRegistration(part);
      });
      // An automatic retry can replace a user's choice even before the first import.
      const replacement = !repair && !audioEdition && !!(baseline || payload.priorFailure || payload.remainingChoices || failedPart);
      const allowed = () => {
        if (delegated() || !wanted(media) || !feedEligible) return false;
        if (!replacement || bookAutomaticUpgradeAllowed(ctx.repo, book.id, media)) return true;
        held.add(media);
        return false;
      };
      const reconcile = () => progress && reconcileBookRegistration(ctx, progress, book.id, media,
        registration.baseline, () => allowed() && !failedPart, repair ? "recovery" : baseline ? "upgrade" : "initial");
      const stopped = await reconcile();
      if (delegated()) {
        progress?.save(media,"queued");
        return {...result,snatchSucceeded:true};
      }
      if (!allowed()) return result;
      const reconciled = progress?.read(media);
      if (reconciled && reconciled !== "queued") saved = reconciled;
      // Finish an already submitted edition under its original identity.
      // A stale review can be replaced only for an unrestricted request.
      if (saved?.ranking && saved.ranking.rules !== rules && saved.handedOff === undefined &&
          !saved.approved?.submitted?.length && !stopped && !saved.adding) {
        if (audioEdition) return result;
        saved = undefined;
      }

      const query = `${book.title} ${book.author}`.trim();
      // Only unstarted continuations follow the current coordinator's
      // ranking. Never replace a selection this job has already begun.
      const previousPlan = !saved && payload.remainingChoices && !audioEdition && !payload.feedCandidateIds
        ? readBookChoices(ctx.repo,ctx.repo.recoveries.successor(job.id)?.ranking ?? payload.remainingChoices,rules)
        : undefined;
      const initialPosition = saved?.ranking?.first ?? previousPlan?.first ?? 0;
      const blocked = (candidate: TorznabResult) => ctx.repo.releaseHealth.isOfferBlocked(releaseOfferFromResult(candidate));
      const select = async (results: TorznabResult[], position: number, completeFreshBatch = false) => {
        results = wanted(media) ? results.filter(candidate => {
          const offer = releaseOfferFromResult(candidate);
          return !blocked(candidate) && !rejected.find(offer.key,offer.infoHash);
        }) : [];
        const owned = audioEdition ? ctx.repo.bookReleases.forBook(book.id) : [];
        const tryDecisions = completeFreshBatch && !audioEdition && !repair && !baseline &&
          !payload.feedCandidateIds && !payload.considerUpgrade && !payload.forceAgent && !payload.priorFailure && !ctx.modelProvider;
        const decision = await selectSearchCandidates(settings, {
          query,
          media,
          results: audioEdition ? results.filter((candidate) => {
            const hash = candidate.infoHash ? normalizeInfoHash(candidate.infoHash) : null;
            return !owned.some((release) => hash ? hash === release.info_hash : candidate.url === release.url);
          }) : results,
          editionPreference: media === "audio" && !audioEdition ? settings.agents.editionPreference : undefined,
          audioEdition,
          forceAgent: payload.forceAgent === true,
          priorFailure: payload.priorFailure === true,
          rejectedUrls: Array.isArray(payload.rejectedUrls) ? payload.rejectedUrls : [],
          rejectedGuids: Array.isArray(payload.rejectedGuids) ? payload.rejectedGuids : [],
          rejectedInfoHashes: Array.isArray(payload.rejectedInfoHashes) ? payload.rejectedInfoHashes : [],
          book: { id: book.id, title: book.title, author: book.author },
        }, {
          repo: ctx.repo,
          modelProvider: ctx.modelProvider,
          preferSearchAgent: Boolean(ctx.modelProvider || settings.agents.apiKey?.trim()),
          freshAcquisitionDecisions: tryDecisions ? { fetch, minConfidence: 0.95, minMargin: 0.5 } : undefined,
        });
        const selections = rankedChoices(decision.selections, ({parts}) => {
          const {key,hash} = editionIdentity(parts);
          return {key,transfer:hash?.toLowerCase()};
        },position);
        return {...decision,selections};
      };
      const retained = previousPlan?.review;
      const previouslyRejected = payload.remainingChoices && rejectedBookOffer(payload,
        ctx.repo.bookReleases.forBook(book.id).filter(release =>
          release.media_type === media && release.status === "failed" && !retainedRegistration(release)));
      const substitution = audioEdition ? "fixed" : "allowed";
      for (const batch of reviewSequence({
        first: initialPosition, saved: saved ?? retained, continuation: !!(saved?.ranking?.backup ?? retained), substitution,
      })) {
        const { ranking, backup, position: first } = batch;
        const feedSelection = ranking?.partIds ? { partIds: ranking.partIds, decision: ranking.decision } : payload.feedCandidateIds
          ? await durableStep(ctx, `${media}:feed-selection`, async () => {
              const candidates = currentFeedCandidates(ctx, payload.feedCandidateIds!, media);
              const decision = await select(candidates.map((candidate) => candidate.result), first);
              const partIds = decision.selections.map((selection) => selection.parts.map((part) => {
                const candidate = candidates.find((candidate) => candidate.result === part);
                if (!candidate) throw new Error("Book selector returned a release outside its RSS evidence");
                return candidate.id;
              }));
              return { decision, partIds };
            })
          : null;
        const decision = ranking?.decision ?? feedSelection?.decision ?? await selectWithIndexerRecovery(
          ctx, { query, media, jobId: job.id, bookId: book.id },
          (results, stepName, completeFreshBatch) => durableStep(ctx, stepName, () => select(results, first, completeFreshBatch)),
        );
        if (!allowed()) return result;
        if (progress && (!ranking || !saved) && decision.selections.length) {
          const review = { decision, partIds: feedSelection?.partIds ?? null };
          progress.save(media, { ...review, ranking: { rules, backup, digest:rankingDigest(review,rules,backup),...(first && {first}) } });
        }
        if (decision.error) {
          workerLog(
            ctx,
            `[acquire] job=${job.id} book=${book.id} media=${media} decision_error=${JSON.stringify(decision.error)} trigger=${decision.trigger}`
          );
        }
        if (decision.selections.length === 0) {
          workerLog(
            ctx,
            `[acquire] job=${job.id} book=${book.id} media=${media} no_result mode=${decision.mode} trigger=${decision.trigger} reason=${JSON.stringify(decision.reason)}`
          );
          result.noResultReason = `${media}: ${decision.reason ?? "no candidate selected"}`;
          return result;
        }
        let exhausted = false;
        try {
          const plan = progress?.read(media);
          if (plan === "queued") throw new Error("Book discovery already queued");
          const checkpoint = plan?.ranking
            ? selectionCheckpoint(rejected,[registration.baseline,plan.ranking.rules,backup]) : registration;
          // Older workers wrote an intermediate receipt before releasing the reservation.
          const handedOff = plan?.handedOff;
          result.snatchSucceeded = handedOff !== undefined;
          const selectGroup = async (selectionIndex: number) => {
            if (delegated()) return "done" as const;
            if (handedOff !== undefined && !plan?.approved) return "done" as const;
            if (handedOff !== undefined && selectionIndex <= handedOff) return "retry" as const;
            const selection = decision.selections[selectionIndex]!;
            const groupEligible = payload.feedCandidateIds
              ? await durableStep(ctx, `${media}:feed-group:${selectionIndex}:eligibility`, () => feedNeedsBook(ctx, book.id, media, payload.considerUpgrade))
              : true;
            if (!groupEligible) return "done" as const;
            // Resolve server-owned IDs again after agent work/replay: feed polling may
            // have refreshed expiring URLs while this acquisition was pending.
            const pinned = plan?.approved?.position === selectionIndex &&
              (plan.adding || plan.approved.submitted?.length);
            const parts = feedSelection && !pinned
              ? feedSelection.partIds[selectionIndex].map((id) =>
                  currentFeedCandidates(ctx, [id], media)[0].result)
              : selection.parts;
            const {key,hash} = editionIdentity(parts);
            // A fresh ranking reuses local indices, not the reconciled add.
            if (ranking && stopped?.position === selectionIndex) return new RejectedRelease("blocked",key,stopped.infoHash);
            if (feedSelection && (parts.length !== selection.parts.length || parts.some((part, i) =>
              releaseOfferFromResult(part).key !== releaseOfferFromResult(selection.parts[i]!).key)))
              throw new Error("Book RSS candidate changed its immutable identity");
            const previous = rejected.find(key,hash);
            if (previous) return previous;
            if (!pinned && previouslyRejected && parts.some(previouslyRejected))
              return new RejectedRelease("blocked",key,hash);
            if (parts.some(blocked)) return new RejectedRelease("blocked",key,hash);
            workerLog(
              ctx,
              `[acquire] job=${job.id} book=${book.id} media=${media} selection=${selectionIndex} mode=${decision.mode} confidence=${decision.confidence.toFixed(
                2
              )} trigger=${decision.trigger} parts=${selection.parts.length} reason=${JSON.stringify(decision.reason)}`
            );

            const evidence = (assessment: BookQualityAssessment | null, remainingChoices?: string) =>
              ({ selection: plan?.decision.selections[selectionIndex], ids: plan?.partIds?.[selectionIndex], assessment,
                ranking:plan?.ranking, remainingChoices });
            const restored = plan && checkpoint.restoreChoice(first + selectionIndex, selectedKey => {
              if (selectedKey !== key || plan.approved?.position !== selectionIndex)
                throw new Error("Mismatched book selection checkpoint");
              return evidence(plan.approved.assessment,plan.approved.remainingChoices);
            });
            if (restored === "skip") return "retry" as const;
            // A reconciled add has already passed review under this baseline,
            // even on a database without a separate public choice history.
            const approved = restored ?? (pinned ? plan.approved : undefined);
            let bookUpgrade: { baseline: NonNullable<typeof baseline>; preflight: BookQualityAssessment } | undefined;
            if (baseline) {
              const currentReleases = ctx.repo.assets.listAssetsByManifestation(baseline.id)
                .flatMap(asset => asset.source_release_id === null ? [] : [ctx.repo.bookReleases.get(asset.source_release_id)])
                .filter(release => release !== null);
              if (parts.some(part => currentReleases.some(release =>
                (part.infoHash && part.infoHash.toLowerCase() === release.info_hash.toLowerCase()) || part.url === release.url)))
                return new RejectedRelease("not-improved",key,hash);
              const assessment = approved?.assessment ?? await durableStep(ctx, `${media}:selection:${selectionIndex}:quality`, () => assessBookUpgrade(settings, {
                title: book.title, author: book.author, description: book.description?.slice(0, 8000) ?? null,
                media, editionPreference: settings.agents.editionPreference, phase: "release", current: baseline.facts,
                candidate: { manifestation: selection.manifestation, parts: parts.map(part => ({
                  title: part.title, provider: part.provider, sizeBytes: part.sizeBytes,
                })) },
              }, ctx.modelProvider));
              if (!assessment || !acceptCandidate("release", { eligibility: "eligible", improvesOrRepairs: () => assessBookQuality(assessment).upgrade })) {
                result.noResultReason = assessment?.reason ?? "No book quality reviewer configured";
                return assessment ? new RejectedRelease("not-improved",key,hash) : "retry" as const;
              }
              bookUpgrade = { baseline, preflight: assessment };
            }
            if (progress && plan && !approved) ctx.repo.transaction(() => {
              const assessment = bookUpgrade?.preflight ?? null;
              const id = saveBookRanking(ctx.repo,job.id,plan.ranking?.rules ?? rules,selectionIndex,plan,backup,first);
              // An empty tail still carries the attempt budget. All parts of
              // a single edition must continue with the first child's key.
              const submitted = plan.approved?.position === selectionIndex ? plan.approved.submitted ?? [] : [];
              const remainingChoices = submitted.length ? plan.approved?.remainingChoices : id;
              checkpoint.save(first + selectionIndex, key, evidence(assessment,remainingChoices),id);
              progress.save(media, {decision:plan.decision, partIds:plan.partIds, ...(plan.ranking && {ranking:plan.ranking}),
                ...(handedOff === undefined ? {} : {handedOff}), approved:{position:selectionIndex, assessment,
                  ...(remainingChoices && {remainingChoices}),
                  submitted}});
            });
            return { selectionIndex, selection, parts, bookUpgrade };
          };
          const attach = async (release: Evidence<typeof selectGroup>) => {
            if (!allowed()) return "done" as const;
            const { selectionIndex, selection, parts, bookUpgrade } = release;
            const {group,assertAssigned} = await dispatchSnatchGroup(
              ctx.repo,
              settings,
              {
                bookId: book.id,
                mediaType: media,
                manifestation: {
                  ...selection.manifestation,
                  ...(audioEdition ? { label: audioEditionLabels[audioEdition], editionNote: null } : {}),
                  selectionNote: [
                    payload.feedRoutingNote?.slice(0, 4000),
                    selectionNote(media, decision),
                  ].filter(Boolean).join("\n"),
                },
                parts: parts.map((part) => ({
                  provider: part.provider,
                  providerGuid: part.guid ?? null,
                  title: part.title,
                  url: part.url,
                  sizeBytes: part.sizeBytes,
                  infoHash: part.infoHash ?? null,
                })),
              },
              {
                automatic: true,
                requiresDemand,
                assertWanted() {
                  if (!allowed()) throw new DemandEnded();
                },
                registration: progress && bookRegistration(ctx,job.id,progress,media,registration.baseline),
                bookUpgrade,
                bookRepair: repair ? { reviewJobId: payload.repairReviewJobId! } : undefined,
                audioEditionRequestId: audioEdition ? job.id : undefined,
                onLog: (line) => workerLog(ctx, `[acquire] job=${job.id} book=${book.id} media=${media} ${line}`),
                preferAgentImport: !audioEdition && decision.mode === "agent",
                bookTorrentClient: ctx.bookTorrentClient,
                execution: ctx.execution,
                assertActive: ctx.assertOperationActive,
                operationKey: `acquire:${audioEdition ? job.id : ctx.execution?.key ?? job.id}:${media}:${selectionIndex}`,
                stepPrefix: `${media}:selection:${selectionIndex}`,
                feedReleaseIdsByPart: feedSelection?.partIds[selectionIndex],
                selectedCopiesByPart: parts.map((part, index) => ({
                  selected: part,
                  alternatives: selection.matchingCopies?.[index] ?? [],
                })),
              }
            );
            for (const [partIndex, snatch] of group.results.entries()) {
              workerLog(
                ctx,
                `[acquire] job=${job.id} book=${book.id} media=${media} selection=${selectionIndex} part=${partIndex} manifestation=${group.manifestationId ?? "auto"} snatch_release=${snatch.release.id} download_job=${snatch.jobId} idempotent=${snatch.idempotent}`
              );
            }
            const failed = group.results.find(rejectedSnatch);
            if (failed) {
              const {key,hash} = editionIdentity(parts);
              return new RejectedRelease(failed.conflict ? "coverage" : "blocked",key,hash ?? (parts.length === 1 ? failed.release.info_hash : undefined));
            }
            return {assertAssigned};
          };
          await acquire({
            items: [{ media, id: book.id }], assertActive: ctx.assertOperationActive ?? (() => ctx.execution?.assertActive()),
            discovery: {
              first: first + (plan?.approved?.position ?? 0), end: first + decision.selections.length,
              attempt: (position: number) => position - first,
            },
            recovery: {
              transaction: decide => ctx.repo.transaction(() => delegated() ? "done" : decide()),
              substitution,
              coordination(r) {
                const current = progress?.read(media);
                const approval = current && current !== "queued" ? current.approved : undefined;
                // A writer inherited from an earlier request won't appear in
                // this job's submitted list, but still shares its recovery.
                if (current && current !== "queued" && approval?.remainingChoices) {
                  const parts = current.decision.selections[approval.position]!.parts;
                  if (parts.length > 1 && editionIdentity(parts).key === r.key)
                    return { actor:"parent", reservation:ctx.repo.recoveries.forRanking(approval.remainingChoices).reservation };
                }
              },
              record: (r,action) => rejected.record(r,action),
            },
            select: selectGroup, attach,
            handoff({assertAssigned}) {
              ctx.repo.transaction(() => {
                assertAssigned();
                progress?.save(media,"queued");
              });
              result.snatchSucceeded = true;
            },
            exhausted: async () => { exhausted = true; return "done" as const; },
          });
          // The child jobs now own the chosen edition, including all its parts.
          if (handedOff !== undefined && progress?.read(media) !== "queued") progress?.save(media,"queued");
        } catch (error) {
          if (isExecutionInterruption(error)) throw error;
          if (error instanceof DemandEnded) {
            await reconcile();
            return result;
          }
          const message = (error as Error).message;
          workerLog(ctx, `[acquire] job=${job.id} book=${book.id} media=${media} snatch_error=${JSON.stringify(message)}`);
          result.snatchError = `${media}: ${message}`;
          return result;
        }
        if (!exhausted || !allowed()) return result;
        batch.rejected(decision.selections.length);
      }
      return result;
    });
  // Do not release the operation lease on a sibling's provider error while
  // another format can still be committing its transfer.
  if (progress) {
    const results = await Promise.allSettled(pending);
    results.forEach((result, i) => {
      if (result.status === "rejected") progress.failed(mediaList[i]!, result.reason);
    });
  }
  const mediaResults = await Promise.all(pending);

  const snatchErrors = mediaResults.flatMap((result) => (result.snatchError ? [result.snatchError] : []));
  const noResultReasons = mediaResults.flatMap((result) => (result.noResultReason ? [result.noResultReason] : []));
  const snatchSucceeded = mediaResults.some((result) => result.snatchSucceeded);

  if (snatchErrors.length > 0) {
    const prefix = snatchSucceeded ? "Auto-acquire partially failed" : "Auto-acquire failed";
    throw new Error(`${prefix} for book ${book.id}; ${snatchErrors.join(" | ")}`);
  }

  if (skipped.size || held.size) {
    // Only withdrawn requests can rejoin. A manual choice supersedes this operation.
    progress?.withdrawn([...skipped], !snatchSucceeded && mediaList.every(m => skipped.has(m) || held.has(m)));
    return "done";
  }
  if (!snatchSucceeded && payload.requireResult === true) {
    const detail = noResultReasons.length > 0 ? noResultReasons.join(" | ") : "no candidate selected";
    throw new Error(`Auto-acquire found no usable release for book ${book.id}; ${detail}`);
  }
  if (audioEdition && !snatchSucceeded) await durableStep(ctx, "audio:edition:no-match", () =>
    ctx.repo.transaction(() => markAudioEditionNoMatch(ctx.repo, job.id)));

  return "done";
}
