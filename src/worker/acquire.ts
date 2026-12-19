import { bookImportStages } from "./imports";
import { readBookSelection } from "../media/book-selection";
import { feedInventory } from "../media/feed-offers";
import { bookFormats } from "../media/formats";
import { createHash } from "node:crypto";
import { mapResult, preferLocal, resumePublication, prepared, RejectedRelease, type Alternatives, type Evidence } from "@podible/engine/acquisition";
import type { BookProgress } from "./book-operation";
import { fingerprint } from "../media/ranking";
import { admission, probeReplacement, selectionCheckpoint } from "./selection";
import { candidatePolicy, type Member, rankedGroups, remainingPositions } from "@podible/engine/choices";
import { bookRegistration, reconcileBookRegistration } from "./book-registration";
import { bookDemand, requestedForJob } from "./book-demand";
import { selectSearchCandidates } from "../library/agents";
import { dispatchSnatchGroup, rejectedSnatch, snatchPart } from "../library/service";
import { currentBookQualityBaseline, bookAutomaticUpgradeAllowed, pendingBookReview, finalizeBookUpgrade, validateBookRepair } from "../library/quality-state";
import { importedBookWriters } from "../library/book-parts";
import { reviewBookCandidate } from "../library/quality-agent";
import type { BookQualityAssessment } from "../library/quality";
import type { JobRow, MediaType } from "../app-types";
import { assertWorkerActive, workerLog, type WorkerContext } from "./context";
import { directedSearch, type AutoAcquireOptions } from "../media/book-search";
import { isExecutionInterruption } from "../runtime/execution-control";
import { selectWithIndexerRecovery } from "./indexer-search";
import { z } from "zod";
import type { TorznabResult } from "../library/torznab";
import { audioEditionLabels, audioEditionSchema, markAudioEditionNoMatch, matchesPerformance, requireAudioEditionRequest, type AudioEdition } from "../library/audio-editions";
import { normalizeInfoHash } from "../media/torrent";
import { releaseOfferFromResult } from "../media/release-offer";

export type AcquirePayload = AutoAcquireOptions & {
  fixedSelection?: string;
  publicationOnly?: {edition:number;release:number};
  bookId?: number;
  media?: MediaType[];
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
function* pendingEditions(ctx:WorkerContext, bookId:number, media:MediaType, selected?:AcquirePayload["publicationOnly"]) {
  const {repo} = ctx;
  if (!selected && !bookAutomaticUpgradeAllowed(repo,bookId,media)) return;
  const current = repo.assets.editions(bookId)[media];
  for (const {id,kind,preferred_score} of repo.assets.listManifestationsByBook(bookId)) {
    if (kind !== media || preferred_score >= 0 || (selected && selected.edition !== id)) continue;
    const intent = pendingBookReview(repo,bookId,media,id);
    if (!intent || (!selected && !intent.baseline && current)) continue;
    const writers = importedBookWriters(repo,intent);
    if (!writers?.every(writer => writer.status === "succeeded" &&
        (selected || repo.requiresRequest(writer)))) continue;
    if (selected && (intent.baseline || intent.parts !== 1 || !writers[0] ||
        (writers[0].type === "acquire" ? repo.acquisitionParts.source(writers[0],selected.release)?.manifestationId !== id
          : writers[0].release_id !== selected.release)))
      throw new Error("Selected edition changed before review");
    yield id;
  }
}

// Quality applies to the whole edition. A part of a losing group can still
// contribute to a different edition, even in this same search.
function editionIdentity(parts: TorznabResult[]) {
  const offers = parts.map(releaseOfferFromResult);
  if (offers.length === 1) return {offers,key:offers[0]!.key,hash:offers[0]!.infoHash ?? undefined};
  const keys = offers.map(o => o.infoHash?.toLowerCase() ?? o.key);
  return {offers,key:"group:"+createHash("sha256").update(JSON.stringify(keys)).digest("hex")};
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

export async function bookInputs(ctx: WorkerContext, job: JobRow, progress: BookProgress) {
  const settings = ctx.getSettings();
  const payload = job.payload_json ? (JSON.parse(job.payload_json) as AcquirePayload) : {};
  if (payload.fixedSelection !== undefined && (!payload.oneShot || !payload.requireResult ||
      !payload.bookId || payload.bookId !== job.book_id || payload.media?.length !== 1 ||
      payload.audioEdition || payload.feedCandidateIds || payload.repairReviewJobId || payload.publicationOnly))
    throw new Error("Invalid fixed book request");
  const fixed = payload.fixedSelection === undefined ? undefined :
    readBookSelection(ctx.repo,payload.fixedSelection,payload.bookId!,payload.media![0]!);
  const audioEdition = payload.audioEdition === undefined ? undefined : audioEditionSchema.parse(payload.audioEdition);
  if (audioEdition) {
    if (!payload.bookId || job.book_id !== payload.bookId || payload.media?.length !== 1 || payload.media[0] !== "audio" ||
        payload.feedCandidateIds !== undefined || payload.considerUpgrade || payload.repairReviewJobId !== undefined)
      throw new Error("Invalid targeted audiobook acquisition");
  }
  const spec = audioEdition ? requireAudioEditionRequest(ctx.repo, job.id, payload.bookId!, audioEdition) : undefined;
  if (payload.feedCandidateIds !== undefined) {
    feedCandidateSchema.parse(payload.feedCandidateIds);
    if (payload.media?.length !== 1 || !bookFormats.includes(payload.media[0]))
      throw new Error("Book RSS acquisition requires exactly one media type");
  }
  if (!payload.bookId) {
    return null;
  }
  const book = ctx.repo.catalog.getBookRow(payload.bookId!);
  if (!book) {
    return null;
  }
  const {media} = progress;
  if (payload.publicationOnly !== undefined) {
    const selected = z.strictObject({edition:z.int().positive(),release:z.int().positive()}).parse(payload.publicationOnly);
    if (!payload.oneShot || payload.media?.length !== 1 || job.book_id !== book.id)
      throw new Error("Invalid book publication request");
    return resumePublication({
      items: [{ media, id: book.id }], assertActive: () => assertWorkerActive(ctx),
      async publish(edition) {
        const pending = pendingEditions(ctx,book.id,media,edition).next().value;
        if (pending !== undefined)
          await finalizeBookUpgrade(ctx.repo,settings,pending,ctx.modelProvider,() => assertWorkerActive(ctx));
        if (pendingBookReview(ctx.repo,book.id,media,edition.edition))
          throw new Error("Cannot prove ownership of the selected edition");
        return "done" as const;
      },
    },selected);
  }
  let skipped = false;
  let held = false;
  const requiresDemand = ctx.repo.requiresRequest(job);
  const wanted = (media: MediaType) => {
    if (!requiresDemand) return true;
    if (skipped) return false;
    if (requestedForJob(ctx.repo, job.id, book.id, media)) return true;
    skipped = true;
    return false;
  };
  const query = `${book.title} ${book.author}`.trim();
  const exclusions = {
    rejectedUrls: Array.isArray(payload.rejectedUrls) ? payload.rejectedUrls : [],
    rejectedGuids: Array.isArray(payload.rejectedGuids) ? payload.rejectedGuids : [],
    rejectedInfoHashes: Array.isArray(payload.rejectedInfoHashes) ? payload.rejectedInfoHashes : [],
  };
  const ordinary = !audioEdition && !payload.considerUpgrade && !payload.forceAgent && !payload.priorFailure && !ctx.modelProvider;
  const rejected = ctx.repo.candidateHistory(job.id,"discovery:"+job.id,media+":"+book.id);
  const guard = admission(ctx.repo);
  const {eligible} = candidatePolicy(rejected,guard.blocked);
  const search = (first: number, initial: boolean, distinct?:(member:Member)=>boolean) =>
    selectWithIndexerRecovery(ctx, { query, media, jobId: job.id, bookId: book.id, feedCandidateIds: distinct || rejected.recovering ? undefined : payload.feedCandidateIds },
      async (batch, fresh, inbox) => {
        const owned = audioEdition ? ctx.repo.bookReleases.forBook(book.id) : [];
        const results = wanted(media) ? batch.filter(candidate => {
          const offer = releaseOfferFromResult(candidate);
          if (!eligible(offer) || (distinct && !distinct({key:offer.key,hash:offer.infoHash,url:candidate.url}))) return false;
          if (!audioEdition) return true;
          if (spec && !matchesPerformance(candidate.title, spec)) return false;
          const hash = candidate.infoHash ? normalizeInfoHash(candidate.infoHash) : null;
          return !owned.some(release => hash ? hash === release.info_hash : candidate.url === release.url);
        }) : [];
        const review = await selectSearchCandidates(settings, {
          query, media, results, audioEdition, performance: spec, ...exclusions,
          editionPreference: media === "audio" && !audioEdition ? settings.agents.editionPreference : undefined,
          forceAgent: payload.forceAgent === true, priorFailure: payload.priorFailure === true,
          book: { id: book.id, title: book.title, author: book.author },
        }, {
          repo: ctx.repo, modelProvider: ctx.modelProvider,
          preferSearchAgent: Boolean(ctx.modelProvider || settings.agents.apiKey?.trim()),
          freshAcquisitionDecisions: fresh && ordinary && initial ? { fetch, minConfidence: 0.95, minMargin: 0.5 } : undefined,
        });
        const selections = rankedGroups(review.selections, ({parts}) => [editionIdentity(parts)], first, rejected);
        const partIds = inbox ? selections.map(group => group.parts.map(part => {
          const id = inbox.get(part);
          if (id === undefined) throw new Error("Unknown release in RSS selection");
          return id;
        })) : null;
        return { ...review, selections, partIds };
      });

  const pending = async () => {
    const result = { snatchSucceeded: false, snatchError: null as string | null, noResultReason: null as string | null };

    const checkpoint = progress.read();
    const discover = async () => {
      let saved = checkpoint;
      if (!saved?.adding && !wanted(media)) return {result};
      const feedWanted = () => !payload.feedCandidateIds || feedNeedsBook(ctx, book.id, media, payload.considerUpgrade);
      const feedEligible = !!progress.attachment || feedWanted();
      const repair = payload.repairReviewJobId === undefined ? null :
        validateBookRepair(ctx.repo, book.id, media, payload.repairReviewJobId);
      const baseline = fixed || audioEdition || repair ? null : currentBookQualityBaseline(ctx.repo, book.id, media);
      const rules = fingerprint([book.id,book.title,book.author,media,audioEdition,payload.repairReviewJobId,
        baseline?.fingerprint,settings.agents.editionPreference]);
      const registration = selectionCheckpoint(rejected, [
        job.id, ctx.repo.jobExecutionGeneration(job.id), book.id, media, audioEdition, payload.repairReviewJobId,
        baseline?.fingerprint, settings.agents.editionPreference,
      ]);
      const failedPart = saved?.approved?.submitted?.some(({releaseId, cache}) => {
        const part = ctx.repo.bookReleases.get(releaseId);
        if (!part || part.book_id !== book.id || part.media_type !== media || part.info_hash !== cache.infoHash)
          throw new Error("Submitted book part changed ownership");
        return part.status === "failed";
      });
      // An explicit selection supersedes even a first download. A pending
      // add still needs observation, but must not acquire another writer.
      const automatic = !fixed && !repair && !audioEdition;
      const allowed = () => {
        if (!wanted(media) || !feedEligible) return false;
        if (progress.attachment) return true;
        if (!automatic || bookAutomaticUpgradeAllowed(ctx.repo, book.id, media)) return true;
        held = true;
        return false;
      };
      const reconcile = () => reconcileBookRegistration(ctx, progress, job.id, book.id, media,
        registration.baseline, () => allowed() && !failedPart, repair ? "recovery" : baseline ? "upgrade" : "initial");
      const stopped = await reconcile();
      if (!allowed()) return {result};
      saved = progress.read();
      // Finish an already submitted edition under its original identity.
      // A stale review can be replaced only for an unrestricted request.
      if (saved && saved.ranking.rules !== rules &&
          !saved.approved?.submitted?.length && !stopped && !saved.adding) {
        if (fixed || audioEdition) return {result};
        saved = undefined;
      }

      const recovering = rejected.recovering;
      const initialPosition = saved ? saved.ranking.first ?? 0 :
        (recovering ? rejected.checkpoint?.position ?? 0 : 0);
      const substitution:"fixed"|"allowed" = fixed || audioEdition ? "fixed" : "allowed";
      if (!remainingPositions(initialPosition)) return {result};
      const continuation = !!(saved && substitution === "allowed" && (saved.ranking.backup ||
        (!saved.ranking.first && (progress.attachment || recovering))));
      let replacement: typeof saved;
      const review = async (first:number, ranking:typeof saved, backup:boolean) => {
        const { partIds, ...decision } = ranking ? { ...ranking.decision, partIds: ranking.partIds }
          : fixed ? {
            mode:"deterministic" as const, trigger:"none" as const, confidence:1, reason:"Manual selection",
            error:null, selections:[fixed.selection], partIds:null,
          } : await search(first, !repair && !baseline);
        if (!allowed()) return null;
        const log = `[acquire] job=${job.id} book=${book.id} media=${media}`;
        if (decision.error) workerLog(ctx,`${log} decision_error=${JSON.stringify(decision.error)} trigger=${decision.trigger}`);
        if (decision.selections.length === 0) {
          workerLog(ctx,`${log} no_result mode=${decision.mode} trigger=${decision.trigger} reason=${JSON.stringify(decision.reason)}`);
          result.noResultReason = `${media}: ${decision.reason ?? "no candidate selected"}`;
          return null;
        }
        if (!ranking) progress.save({decision,partIds,ranking:{rules,backup,...(first && {first})}});
        const plan = ranking ?? progress.read();
        if (!plan) throw new Error("Missing book discovery");
        const checkpoint = selectionCheckpoint(rejected,[registration.baseline,plan.ranking.rules,plan.ranking.backup,first]);
        const selectGroup = async (selectionIndex: number, {cursor}: Alternatives<number>) => {
          if (!feedWanted()) return "done" as const;
          const selection = decision.selections[selectionIndex]!;
          // Resolve server-owned IDs again after agent work/replay: feed polling may
          // have refreshed expiring URLs while this acquisition was pending.
          const prior = plan.approved?.position === selectionIndex ? plan.approved : undefined;
          if (cursor.kind === "resume" && (!prior || cursor.choice.rankingId !== plan.rankingId))
            throw new Error("Mismatched book selection checkpoint");
          const pinned = prior && (plan.adding || prior.submitted?.length);
          const approved = pinned || cursor.kind === "resume" ? prior : undefined;
          const ids = plan.partIds?.[selectionIndex];
          const lookup = ids && !pinned ? feedInventory(ctx.repo,media,ids) : undefined;
          const parts = lookup && ids ? selection.parts.map((part,i) =>
            lookup(ids[i]!,releaseOfferFromResult(part).key).result) : selection.parts;
          const {key, hash, offers} = editionIdentity(parts);
          // A fresh ranking reuses local indices, not the reconciled add.
          if (ranking && stopped?.position === selectionIndex) return new RejectedRelease("blocked",key,stopped.infoHash);
          const previous = rejected.find(key,hash);
          if (previous) return previous;
          if (!offers.every(eligible)) return new RejectedRelease("blocked",key,hash);
          workerLog(ctx,`${log} selection=${selectionIndex} mode=${decision.mode} confidence=${decision.confidence.toFixed(2)}` +
            ` trigger=${decision.trigger} parts=${parts.length} reason=${JSON.stringify(decision.reason)}`);
          let bookUpgrade: { baseline: NonNullable<typeof baseline>; preflight: BookQualityAssessment } | undefined;
          if (baseline) {
            const currentReleases = ctx.repo.assets.listAssetsByManifestation(baseline.id)
              .flatMap(asset => asset.source_release_id === null ? [] : [ctx.repo.bookReleases.get(asset.source_release_id)])
              .filter(release => release !== null);
            if (parts.some(part => currentReleases.some(release =>
              (part.infoHash && part.infoHash.toLowerCase() === release.info_hash.toLowerCase()) || part.url === release.url)))
              return new RejectedRelease("not-improved",key,hash);
            const { assessment, accepted } = await reviewBookCandidate(settings, ctx.modelProvider, book, {
              phase: "release", approved: approved?.assessment ?? null, media, current: baseline.facts,
              candidate: { manifestation: selection.manifestation, parts: parts.map(({title, provider, sizeBytes}) =>
                ({ title, provider, sizeBytes })) },
            });
            if (!assessment || !accepted) {
              result.noResultReason = assessment?.reason ?? "No book quality reviewer configured";
              return assessment ? new RejectedRelease("not-improved",key,hash) : "retry" as const;
            }
            bookUpgrade = { baseline, preflight: assessment };
          }
          const assessment = bookUpgrade?.preflight ?? null;
          const record = approved ? {existing:plan.rankingId,groupKey:key} : {
            checkpoint,position:first + selectionIndex,groupKey:key,assessment,
            pin:() => progress.save({decision,partIds,ranking:plan.ranking,approved:{position:selectionIndex,assessment,submitted:[]}}),
          };
          return { release: { selectionIndex, selection, parts, bookUpgrade, key, hash }, parts: offers, approval:record };
        };
        const attach = async (release: Evidence<typeof selectGroup>["release"]) => {
          if (!allowed()) return "done" as const;
          const { selectionIndex, selection, parts, bookUpgrade } = release;
          const {group,assertAssigned} = await dispatchSnatchGroup(
            ctx.repo,
            settings,
            {
              bookId: book.id,
              mediaType: media,
              manifestationId: fixed?.manifestationId,
              sequenceInManifestation: fixed?.sequenceInManifestation,
              manifestation: {
                ...selection.manifestation,
                ...(audioEdition ? {
                  label: [audioEditionLabels[audioEdition],spec?.language,spec?.narrator].filter(Boolean).join(" / "),
                  language:spec?.language ?? selection.manifestation.language, editionNote:null,
                } : {}),
                selectionNote: fixed ? fixed.selectionNote : [
                  payload.feedRoutingNote?.slice(0, 4000),
                  selectionNote(media, decision),
                ].filter(Boolean).join("\n"),
              },
              parts: parts.map(snatchPart),
            },
            {
              automatic: !fixed,
              requiresDemand,
              assertWanted() {
                if (!allowed()) throw new DemandEnded();
              },
              registration: bookRegistration(ctx,job.id,progress,registration.baseline),
              bookUpgrade,
              bookRepair: repair ? { reviewJobId: payload.repairReviewJobId! } : undefined,
              audioEditionRequestId: audioEdition ? job.id : undefined,
              onLog: (line) => workerLog(ctx, `[acquire] job=${job.id} book=${book.id} media=${media} ${line}`),
              preferAgentImport: !audioEdition && decision.mode === "agent",
              bookTorrentClient: ctx.bookTorrentClient,
              assertActive: ctx.assertOperationActive,
              operationKey: `acquire:${job.id}:${media}:${first+selectionIndex}:${release.key}`,
              feedReleaseIdsByPart: plan.partIds?.[selectionIndex],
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
            const { key, hash } = release;
            return new RejectedRelease(failed.conflict ? "coverage" : "blocked",key,hash ?? (parts.length === 1 ? failed.release.info_hash : undefined));
          }
          return ctx.repo.transaction(() => {
            assertAssigned();
            const own = group.results.filter(row=>row.jobId === job.id);
            if (!own.length) {
              result.snatchSucceeded = true;
              return "done" as const;
            }
            return progress.bind(release.key,first+selectionIndex,own.map(row=>row.release));
          });
        };
        let refreshed: Awaited<ReturnType<typeof search>> | undefined;
        const pin = progress.attachment;
        if (pin && (!plan.approved || pin.position !== first+plan.approved.position ||
            editionIdentity(decision.selections[plan.approved.position]!.parts).key !== pin.key))
          throw Error("Mismatched acquisition attachment");
        return {
          checkpoints:pin ? { isBlocked:()=>false, history:rejected,
            transfer:{key:pin.key,position:pin.position,infoHash:pin.parts[0]!.hash,read:()=>pin} } : undefined,
          admission:guard,
          items: [{ media, id: book.id }], assertActive: () => assertWorkerActive(ctx),
          discovery: {
            resume() {
              const current = progress.read();
              if (!current) throw new Error("Book selection changed");
              return checkpoint.cursor(current.approved?.assessment);
            },
            first: first + (plan.approved?.position ?? 0),
            get end() { return replacement?.ranking.first ?? first + decision.selections.length; },
            attempt: (position: number) => position - first,
          },
          recovery: {
            transaction: (decide:()=> "done"|"retry") => ctx.repo.transaction(decide),
            substitution,
            record(r:RejectedRelease,action:"next"|"stop") {
              const current = progress.attachment;
              if (!current) return rejected.record(r,action);
              const failed = current.parts.find(part=>String(part.release)===r.key);
              if (failed) {
                if (ctx.repo.assets.findAssetByProducer(job.id,failed.part)) throw Error("Part already imported");
                ctx.repo.bookReleases.setStatus(failed.release,"failed",r.detail ?? r.reason);
              }
              progress.clear();
              if (refreshed && r.reason === "stalled" && action === "next") {
                const {partIds,...decision} = refreshed;
                progress.save({decision,partIds,ranking:{rules,first:current.position+1,backup:false}});
                replacement = progress.read();
              }
              return rejected.record(new RejectedRelease(r.reason,current.key,current.parts.length===1?r.hash:undefined,r.detail),action);
            },
          },
          select: selectGroup, attach,
          ...bookImportStages(ctx,job),
          download(attachment:NonNullable<BookProgress["attachment"]>) {
            const index = attachment.position-first;
            const members = (choice:typeof decision.selections[number]) => choice.parts.map(part =>
              ({key:releaseOfferFromResult(part).key,hash:part.infoHash,url:part.url}));
            return progress.downloadParts(attachment,()=>{ if (!wanted(media)) throw new DemandEnded(); },
              ()=>probeReplacement({allowed:substitution==="allowed",position:attachment.position,
                current:[...members(decision.selections[index]!),...attachment.parts.map(p=>({hash:p.hash}))],
                remaining:decision.selections.slice(index+1),members,
                async search(distinct) {
                  const result = await search(attachment.position+1,false,distinct);
                  assertWorkerActive(ctx);
                  if (!allowed()) return {choices:[]};
                  refreshed = result;
                  return {choices:result.selections};
                },
                eligible:({parts}) => {
                  const {key,offers} = editionIdentity(parts);
                  return !rejected.excludes(key) && offers.every(eligible);
                }}));
          },
          async failed(error:unknown) {
            if (isExecutionInterruption(error)) throw error;
            if (error instanceof DemandEnded) {
              await reconcile();
              return;
            }
            if (progress.attachment) throw error;
            const message = (error as Error).message;
            workerLog(ctx, `[acquire] job=${job.id} book=${book.id} media=${media} snatch_error=${JSON.stringify(message)}`);
            result.snatchError = `${media}: ${message}`;
          },
        };
      };
      const page = await review(initialPosition,saved,continuation);
      if (!page) return {result};
      return prepared(page,()=>result,async position => {
        if (!allowed() || (!replacement && !continuation)) return null;
        const next = replacement;
        replacement = undefined;
        return review(position,next,false);
      });
    };
    if (checkpoint || !requiresDemand || directedSearch(payload) || payload.feedCandidateIds ||
        payload.considerUpgrade || audioEdition || payload.repairReviewJobId)
      return discover();
    return preferLocal({
      items:[{media,id:book.id}], assertActive:() => assertWorkerActive(ctx),
      async publish(id:number) {
        if (!wanted(media)) return result;
        try {
          const status = await finalizeBookUpgrade(ctx.repo,settings,id,ctx.modelProvider,
            () => assertWorkerActive(ctx), () => { if (!wanted(media)) throw new DemandEnded(); });
          if (status !== "active") return;
          return {...result,snatchSucceeded:true};
        } catch (error) {
          if (error instanceof DemandEnded) return result;
          throw error;
        }
      },
    },pendingEditions(ctx,book.id,media),discover);
  };
  return mapResult(await pending(), ({snatchSucceeded,snatchError,noResultReason}) => {
    if (!skipped && (progress.attachment || snatchSucceeded) && !snatchError) {
      progress.finish();
      return "done" as const;
    }
    if (snatchError) throw new Error(`Auto-acquire failed for book ${book.id}; ${snatchError}`);
    if (skipped || held) {
      progress.withdrawn(skipped);
      return "done" as const;
    }
    if (!snatchSucceeded && payload.requireResult === true)
      throw new Error(`Auto-acquire found no usable release for book ${book.id}; ${noResultReason ?? "no candidate selected"}`);
    if (audioEdition && !snatchSucceeded) ctx.repo.transaction(() => markAudioEditionNoMatch(ctx.repo, job.id));

    return "done" as const;
  });
}
