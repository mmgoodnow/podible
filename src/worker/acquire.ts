import { candidateRejection } from "@podible/engine/rules";
import { transferSteps } from "./download-plan";
import { acquisitionInput } from "./acquisition-input";
import { bookImportStages } from "./imports";
import { readBookSelection } from "../media/book-selection";
import { feedInventory } from "../media/feed-offers";
import { bookFamily, bookFormats } from "../media/formats";
import { editionIdentity } from "../media/book-ranking";
import { rankBooks } from "./book-selection";
import { acquisitionSubject, snapshotRanking, reviewedChoices, RejectedRelease, type Cursor, type Evidence, type RegistrationProof, type Terminal } from "@podible/engine/acquisition";
import type { BookProgress } from "./book-operation";
import { fingerprint } from "../media/ranking";
import { probeReplacement, selectionCheckpoint, sourceMember, sourcePolicy } from "./selection";
import { type Member } from "@podible/engine/choices";
import { bookRegistration, reconcileBookRegistration } from "./book-registration";
import { bookDemand } from "./book-demand";
import { selectSearchCandidates } from "../library/agents";
import { planSnatchGroup, snatchPart } from "../library/service";
import { currentBookQualityBaseline, bookAutomaticUpgradeAllowed, pendingBookReview, finalizeBookUpgrade, validateBookRepair } from "../library/quality-state";
import { importedBookWriters } from "../library/book-parts";
import { assessBookUpgrade } from "../library/quality-agent";
import type { BookQualityAssessment } from "@podible/books/quality";
import type { JobRow, MediaType } from "../app-types";
import { assertWorkerActive, workerLog, type WorkerContext } from "./context";
import { directedSearch, type AutoAcquireOptions } from "../media/book-search";
import { isExecutionInterruption } from "../runtime/execution-control";
import { selectWithIndexerRecovery } from "./indexer-search";
import { z } from "zod";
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

function feedNeedsBook(ctx: WorkerContext, bookId: number, media: MediaType, considerUpgrade = false) {
  const book = ctx.repo.catalog.getBook(bookId);
  return !!book && !!bookDemand(ctx.repo, book, media, considerUpgrade &&
    (!!ctx.modelProvider || !!ctx.getSettings().agents.apiKey.trim()));
}

function selectionNote(media: MediaType, decision: { mode: string; trigger: string; confidence: number; reason: string }): string {
  const prefix = decision.mode === "agent" ? "Agent selected" : "Deterministic search selected";
  return `${prefix} this ${media} manifestation (confidence ${decision.confidence.toFixed(2)}, trigger ${decision.trigger}): ${decision.reason}`;
}

export function bookInputs(ctx: WorkerContext, job: JobRow, progress: BookProgress) {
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
  const book = payload.bookId && ctx.repo.catalog.getBookRow(payload.bookId);
  if (!book) return null;
  const {media} = progress;
  const subject = acquisitionSubject(bookFamily,book.id,[media],payload.considerUpgrade ? "upgrade" : "initial",
    () => assertWorkerActive(ctx));
  const {items,assertActive} = subject;
  if (payload.publicationOnly !== undefined) {
    const selected = z.strictObject({edition:z.int().positive(),release:z.int().positive()}).parse(payload.publicationOnly);
    if (!payload.oneShot || payload.media?.length !== 1 || job.book_id !== book.id)
      throw new Error("Invalid book publication request");
    return {intent:"offers" as const,inventory:{
      items,assertActive,stagedVersion:async()=>selected,
      async publish(edition:typeof selected) {
        const pending = pendingEditions(ctx,book.id,media,edition).next().value;
        if (pending !== undefined)
          await finalizeBookUpgrade(ctx.repo,settings,pending,ctx.modelProvider,() => assertWorkerActive(ctx));
        if (pendingBookReview(ctx.repo,book.id,media,edition.edition))
          throw new Error("Cannot prove ownership of the selected edition");
        return "done" as const;
      },
    }};
  }
  let skipped = false;
  let held = false;
  const requiresDemand = ctx.repo.requiresRequest(job);
  const wanted = () => {
    if (requiresDemand && !skipped) skipped = !progress.demand.wanted();
    return !skipped;
  };
  const demand = () => { if (!wanted()) throw new DemandEnded(); };
  const query = `${book.title} ${book.author}`.trim();
  const exclusions = {
    rejectedUrls: Array.isArray(payload.rejectedUrls) ? payload.rejectedUrls : [],
    rejectedGuids: Array.isArray(payload.rejectedGuids) ? payload.rejectedGuids : [],
    rejectedInfoHashes: Array.isArray(payload.rejectedInfoHashes) ? payload.rejectedInfoHashes : [],
  };
  const ordinary = !audioEdition && !payload.considerUpgrade && !payload.forceAgent && !payload.priorFailure && !ctx.modelProvider;
  const rejected = ctx.repo.candidateHistory(job.id,"discovery:"+job.id,items[0]!);
  const {eligible,review:reviewSources} = sourcePolicy(ctx.repo,rejected,() => assertWorkerActive(ctx));
  const search = (first: number, initial: boolean, distinct?:(member:Member)=>boolean) =>
    selectWithIndexerRecovery(ctx, { query, media, jobId: job.id, bookId: book.id, probe:!!distinct,
      feedCandidateIds: distinct || rejected.recovering ? undefined : payload.feedCandidateIds },
      async (batch, fresh, inbox) => {
        const owned = audioEdition ? ctx.repo.bookReleases.forBook(book.id) : [];
        const rows = wanted() ? batch.map(result => ({...releaseOfferFromResult(result),result})) : [];
        const review = await reviewSources(rows,{
          position:first, distinct, complete:fresh && ordinary && initial,
          accept:!audioEdition ? undefined : offer => {
            if (spec && !matchesPerformance(offer.title,spec)) return false;
            const hash = offer.infoHash ? normalizeInfoHash(offer.infoHash) : null;
            return !owned.some(release => hash ? hash === release.info_hash : offer.url === release.url);
          },
        }, ({offers},allowDecisions) => selectSearchCandidates(settings, {
          query, media, results:offers.map(row => row.result), audioEdition, performance: spec, ...exclusions,
          editionPreference: media === "audio" && !audioEdition ? settings.agents.editionPreference : undefined,
          forceAgent: payload.forceAgent === true, priorFailure: payload.priorFailure === true,
          book: { id: book.id, title: book.title, author: book.author },
        }, {
          subject,repo: ctx.repo, modelProvider: ctx.modelProvider,
          preferSearchAgent: Boolean(ctx.modelProvider || settings.agents.apiKey?.trim()),
          freshAcquisitionDecisions: allowDecisions ? { fetch, minConfidence: 0.95, minMargin: 0.5 } : undefined,
        }));
        return rankBooks(review,inbox,first,rejected);
      });

  const result = { snatchSucceeded: false, noResultReason: null as string | null };

  const saved = progress.read();
  const ranking = async () => {
    if (!saved?.adding && !wanted()) return null;
    const feedWanted = () => !payload.feedCandidateIds || feedNeedsBook(ctx, book.id, media, payload.considerUpgrade);
    const feedEligible = !!progress.attachment || feedWanted();
    const repair = payload.repairReviewJobId === undefined ? null :
      validateBookRepair(ctx.repo, book.id, media, payload.repairReviewJobId);
    const baseline = fixed || audioEdition || repair ? null : currentBookQualityBaseline(ctx.repo, book.id, media);
    subject.scope.action = baseline ? "upgrade" : "initial";
    subject.scope.items[0]!.active = baseline ? "book:" + baseline.id : null;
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
      if (!wanted() || !feedEligible) return false;
      if (progress.attachment) return true;
      if (!automatic || bookAutomaticUpgradeAllowed(ctx.repo, book.id, media)) return true;
      held = true;
      return false;
    };
    const reconcile = () => reconcileBookRegistration(ctx, progress, job.id, book.id, media,
      registration.baseline, () => allowed() && !failedPart, repair ? "recovery" : baseline ? "upgrade" : "initial");
    const restricted = !!(fixed || audioEdition);
    return snapshotRanking({
      saved,rules,fixed:restricted,attached:!!progress.attachment,history:rejected,eligible:allowed,
      load:async (first,ranking,tail) => {
      const { partIds, ...decision } = ranking ? { ...ranking.decision, partIds: ranking.partIds }
        : fixed ? {
          mode:"deterministic" as const, trigger:"none" as const, confidence:1, reason:"Manual selection",
          error:null, selections:[fixed.selection], partIds:null,
        } : await search(first, !repair && !baseline);
      if (!ranking?.adding && !allowed()) return null;
      const log = `[acquire] job=${job.id} book=${book.id} media=${media}`;
      if (decision.error) workerLog(ctx,`${log} decision_error=${JSON.stringify(decision.error)} trigger=${decision.trigger}`);
      if (decision.selections.length === 0) {
        workerLog(ctx,`${log} no_result mode=${decision.mode} trigger=${decision.trigger} reason=${JSON.stringify(decision.reason)}`);
        result.noResultReason = `${media}: ${decision.reason ?? "no candidate selected"}`;
        return null;
      }
      if (!ranking) progress.save({decision,partIds,ranking:{rules,backup:false,...(first && {first})}});
      const plan = ranking ?? progress.read();
      if (!plan) throw new Error("Missing book discovery");
      const selectionFor = (baseline:string) =>
        selectionCheckpoint(rejected,[baseline,plan.ranking.rules,plan.ranking.backup,first]);
      const checkpoint = selectionFor(registration.baseline);
      const selectGroup = async (selectionIndex: number, cursor:Cursor) => {
        if (!feedWanted()) return "done" as const;
        const {choice:selection,approve} = select(selectionIndex,cursor);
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
        const previous = rejected.find(key,hash);
        if (previous) return previous;
        if (!offers.every(eligible)) return new RejectedRelease("blocked",key,hash);
        workerLog(ctx,`${log} selection=${selectionIndex} mode=${decision.mode} confidence=${decision.confidence.toFixed(2)}` +
          ` trigger=${decision.trigger} parts=${parts.length} reason=${JSON.stringify(decision.reason)}`);
        let assessment: BookQualityAssessment | null = null;
        if (baseline) {
          const currentReleases = ctx.repo.assets.listAssetsByManifestation(baseline.id)
            .flatMap(asset => asset.source_release_id === null ? [] : [ctx.repo.bookReleases.get(asset.source_release_id)])
            .filter(release => release !== null);
          if (parts.some(part => currentReleases.some(release =>
            (part.infoHash && part.infoHash.toLowerCase() === release.info_hash.toLowerCase()) || part.url === release.url)))
            return new RejectedRelease("not-improved",key,hash);
          assessment = approved?.assessment ?? await assessBookUpgrade(settings,{
            title:book.title,author:book.author,description:book.description?.slice(0,8000) ?? null,
            editionPreference:settings.agents.editionPreference,phase:"release",media,current:baseline.facts,
            candidate: { manifestation: selection.manifestation, parts: parts.map(({title, provider, sizeBytes}) =>
              ({ title, provider, sizeBytes })) },
          },ctx.modelProvider);
          if (!assessment) {
            result.noResultReason = "No book quality reviewer configured";
            return "retry" as const;
          }
        }
        const listings = offers.map(({key:id,provider},index) => ({id,provider,externalId:parts[index]!.guid ?? id}));
        const facts = assessment ?? {initial:selection.parts.map(part => ({
          id:releaseOfferFromResult(part).key,mediaType:part.mediaType,infoHash:part.infoHash,
        }))};
        const denial = candidateRejection("release",!!baseline,subject.assess(items[0]!,listings,{phase:"release"},facts));
        if (denial) {
          result.noResultReason = assessment?.reason ?? "Selected edition does not cover the requested format";
          return new RejectedRelease(baseline ? "not-improved" : denial,key,hash);
        }
        const bookUpgrade = baseline && assessment ? {baseline,preflight:assessment} : undefined;
        const record = approve({existing:approved ? plan.rankingId : undefined,groupKey:key,assessment,
          pin:() => progress.save({decision,partIds,ranking:plan.ranking,approved:{position:selectionIndex,assessment,submitted:[]}}),
        });
        return { release: { selectionIndex, selection, parts, bookUpgrade, key, hash }, parts: offers, approval:record };
      };
      const {adding,approved} = plan;
      const pinned = adding && approved && decision.selections[approved.position];
      if (adding && !pinned) throw Error("Missing pending registration approval");
      const identity = pinned && editionIdentity(pinned.parts);
      type Release = Evidence<typeof selectGroup>["release"];
      const pending = adding && approved && pinned && identity ? {
        position:first+approved.position,key:adding.key,infoHash:adding.cache.infoHash,
        async reconcile() {
          const settled = await reconcile();
          if (!settled) throw Error("Missing book registration settlement");
          return settled;
        },
        read(index:number):Release {
          if (index !== approved.position) throw Error("Mismatched book registration position");
          return {selectionIndex:index,selection:pinned,parts:pinned.parts,key:identity.key,hash:identity.hash,
            bookUpgrade:baseline && approved.assessment ? {baseline,preflight:approved.assessment} : undefined};
        },
      } : undefined;
      const registrationPlan = async (release:Release,settled?:RegistrationProof) => {
        if (!allowed()) return "done" as const;
        const { selectionIndex, selection, parts, bookUpgrade } = release;
        if (pending && selectionIndex === approved?.position) {
          if (!settled || !identity) throw Error("Unsettled book registration");
          // Verify the original approval, not a new preference applied mid-edition.
          const cursor = selectionFor(adding!.baseline).cursor(approved.assessment);
          const submitted = approved.submitted?.length || settled.proof === "bound";
          if (settled.stopped || (!submitted && rules !== plan.ranking.rules) || !identity.offers.every(eligible) ||
              (baseline && !bookUpgrade) || failedPart)
            return new RejectedRelease("blocked",release.key,settled.stopped ? settled.infoHash : release.hash);
          if (cursor.kind !== "resume" || cursor.position !== pending.position ||
              cursor.choice.rankingId !== plan.rankingId || cursor.choice.key !== release.key)
            throw Error("Mismatched book selection checkpoint");
          if (!feedWanted()) return "done" as const;
        }
        return planSnatchGroup(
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
            reject(failed) {
              const {key,hash} = release;
              return new RejectedRelease(failed.conflict ? "coverage" : "blocked",key,
                hash ?? (parts.length === 1 ? failed.release.info_hash : undefined));
            },
            bind(releases) {
              if (releases.length) return progress.bind(release.key,first+selectionIndex,releases);
              result.snatchSucceeded = true;
              return "done";
            },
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
      };
      const pin = progress.attachment;
      if (pin && (!plan.approved || pin.position !== first+plan.approved.position ||
          editionIdentity(decision.selections[plan.approved.position]!.parts).key !== pin.key))
        throw Error("Mismatched acquisition attachment");
      const binding = pin && {key:pin.key,position:pin.position,infoHash:pin.parts[0]!.hash};
      const {discovery,canReplace,select} = reviewedChoices(decision.selections,{
        probe:probeReplacement,checkpoint,first,offset:plan.approved?.position ?? 0,end:()=>tail.replacement?.ranking.first,fixed:restricted,
        resume() {
          const current = progress.read();
          if (!current) throw new Error("Book selection changed");
          return checkpoint.cursor(current.approved?.assessment);
        },
        members:choice=>choice.parts.map(part=>sourceMember(releaseOfferFromResult(part))),
        async search(distinct,first) {
          const {retryInMs,...result} = await search(first,false,distinct);
          assertWorkerActive(ctx);
          if (!allowed()) return {choices:[]};
          return {choices:result.selections,retryInMs,retain(selections) {
            const {partIds,...decision} = result;
            progress.save({decision:{...decision,selections},partIds,ranking:{rules,first,backup:false}});
            tail.replacement = progress.read();
          }};
        },
        eligible:({parts}) => {
          const {key,offers} = editionIdentity(parts);
          return !rejected.excludes(key) && offers.every(eligible);
        },
      });
      return acquisitionInput(ctx.repo,rejected,{
        items,assertActive,...bookImportStages(ctx,job),
        ...transferSteps(ctx.repo,{
          registration:registrationPlan,
          observation(attachment:NonNullable<BookProgress["attachment"]>) {
            return progress.observation(attachment,demand,
              ()=>canReplace(attachment.position,attachment.parts.map(({hash})=>({hash}))));
          },
        }),
        discovery,select:selectGroup,
        async failed(error:unknown) {
          if (isExecutionInterruption(error)) throw error;
          if (error instanceof DemandEnded) {
            await reconcile();
            return;
          }
          if (progress.attachment) throw error;
          const message = (error as Error).message;
          workerLog(ctx, `[acquire] job=${job.id} book=${book.id} media=${media} snatch_error=${JSON.stringify(message)}`);
          if (progress.read()?.adding) throw error;
          throw new Error(`Auto-acquire failed for book ${book.id}; ${media}: ${message}`,{cause:error});
        },
        checkpoints:pending ? {registration:pending} : !pin || !binding ? {} : progress.inspecting ?
          {inspection:{...binding,inventory:()=>progress.inventory(pin,demand)}} :
          {transfer:{...binding,read:()=>progress.restore(pin)}},
      },{
        fixed:restricted,groupKey:identity?.key,
        clear:()=>{ if (progress.attachment) progress.clear(); },
        group() {
          const current = progress.attachment;
          return current && {key:current.key,members:current.parts.map(({part,release,hash})=>({
            key:String(release),hash,
            fail(message:string) {
              if (ctx.repo.assets.findAssetByProducer(job.id,part)) throw Error("Part already imported");
              ctx.repo.bookReleases.setStatus(release,"failed",message);
            },
          }))};
        },
      });
      },
    });
  };
  const inventory = saved || !requiresDemand || directedSearch(payload) || payload.feedCandidateIds ||
      payload.considerUpgrade || audioEdition || payload.repairReviewJobId ? undefined : {
    reusableVersions:()=>pendingEditions(ctx,book.id,media),
    items,assertActive,
    async publish(id:number) {
      if (!wanted()) return "done" as const;
      try {
        const status = await finalizeBookUpgrade(ctx.repo,settings,id,ctx.modelProvider,
          assertActive,demand);
        if (status !== "active") return;
        result.snatchSucceeded = true;
        return "done" as const;
      } catch (error) {
        if (error instanceof DemandEnded) return "done" as const;
        throw error;
      }
    },
  };
  const terminal:Terminal = {
    transaction:write=>ctx.repo.transaction(write),
    facts:()=>({withdrawn:skipped,held,fulfilled:!!progress.attachment || result.snatchSucceeded}),
    required:payload.requireResult ? () => new Error(
      `Auto-acquire found no usable release for book ${book.id}; ${result.noResultReason ?? "no candidate selected"}`) : undefined,
    close:progress.close,
    record(outcome) {
      if (outcome === "exhausted" && audioEdition) markAudioEditionNoMatch(ctx.repo,job.id);
    },
  };
  return {intent:"offers" as const,inventory,ranking,terminal,demand:progress.demand};
}
