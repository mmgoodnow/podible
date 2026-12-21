import type { JobStore } from "../db/job-store";
import type { ItemScope } from "@podible/engine/item";
import type { BookAssets } from "../library/book-assets";
import type { CandidateHistory } from "@podible/engine/choices";
import type { ReleaseRow, BookRow } from "../app-types";
import { candidateRejection } from "@podible/engine/rules";
import { acquisitionInput } from "./acquisition-input";
import { bookImportStages } from "./imports";
import type { readBookSelection } from "../media/book-selection";
import { feedInventory } from "../media/feed-offers";
import type { PolicyFor } from "./family-policy";
import { bookFormats } from "@podible/application/formats";
import { bookRankings, editionIdentity, bookCandidate } from "../media/book-ranking";
import { acquisitionSubject, reviewedPage, RejectedRelease, type Evidence, type ReviewOrigin, type RegistrationProof, type Terminal } from "@podible/engine/acquisition";
import type { BookProgress } from "./book-progress";
import { fingerprint } from "../media/ranking";
import { probeReplacement, selectionCheckpoint, sourceMember, sourcePolicy } from "./selection";
import { type Member } from "@podible/engine/choices";
import { reconcileBookRegistration } from "./book-registration";
import type { selectSearchCandidates } from "../library/agents";
import { type planSnatchGroup, snatchPart } from "../library/service";
import { type currentBookQualityBaseline, bookAutomaticUpgradeAllowed, pendingBookReview, type finalizeBookUpgrade } from "../library/quality-state";
import { importedBookWriters } from "../library/book-parts";
import type { assessBookUpgrade } from "../library/quality-agent";
import type { BookQualityAssessment } from "@podible/books/quality";
import type { MediaType } from "../app-types";
import { directedSearch, type AutoAcquireOptions } from "@podible/application/book-search";
import { isExecutionInterruption } from "../runtime/execution-control";
import { selectWithIndexerRecovery } from "./indexer-search";
import { z } from "zod";
import { audioEditionLabels, audioEditionSchema, matchesPerformance, type requireAudioEditionRequest, type AudioEdition } from "../library/audio-editions";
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
export function* pendingEditions(repo: Parameters<typeof importedBookWriters>[0] & Parameters<typeof pendingBookReview>[0] &
    Pick<JobStore,"requiresRequest"> & Parameters<typeof bookAutomaticUpgradeAllowed>[0] &
    {assets:Pick<BookAssets,"editions"|"listManifestationsByBook">},
  bookId:number, media:MediaType, selected?:AcquirePayload["publicationOnly"]) {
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

function selectionNote(media: MediaType, decision: { mode: string; trigger: string; confidence: number; reason: string }): string {
  const prefix = decision.mode === "agent" ? "Agent selected" : "Deterministic search selected";
  return `${prefix} this ${media} manifestation (confidence ${decision.confidence.toFixed(2)}, trigger ${decision.trigger}): ${decision.reason}`;
}

type Request = {id:number;book_id:number;media:MediaType;payload:AcquirePayload};
type Register = Parameters<typeof planSnatchGroup>[3];
type Finish = (id:number, wanted?:()=>void)=>ReturnType<typeof finalizeBookUpgrade>;
export type PublicationTask = {
  scope(): ItemScope;
  family:PolicyFor<"book">;
  active():void;
  selected():number|undefined;
  pending():boolean;
  finish:Finish;
};

export function publishSelected(ctx:PublicationTask, job:Request) {
  const {payload,media} = job;
  const chosen = z.strictObject({edition:z.int().positive(),release:z.int().positive()}).parse(payload.publicationOnly);
  if (!payload.oneShot || payload.media?.length !== 1 || payload.bookId !== job.book_id ||
      payload.fixedSelection !== undefined || payload.audioEdition || payload.feedCandidateIds)
    throw new Error("Invalid book publication request");
  const {items,assertActive} = acquisitionSubject(ctx.family,job.book_id,[media],ctx.scope(),ctx.active);
  return {intent:"offers" as const,inventory:{
    items,assertActive,stagedVersion:async()=>chosen,
    async publish() {
      const pending = ctx.selected();
      if (pending !== undefined) await ctx.finish(pending);
      if (ctx.pending()) throw new Error("Cannot prove ownership of the selected edition");
      return "done" as const;
    },
  }};
}

type Search = Parameters<typeof selectWithIndexerRecovery>[0] & {
  select(input:Parameters<typeof selectSearchCandidates>[1],
    subject:NonNullable<Parameters<typeof selectSearchCandidates>[2]>["subject"],
    fresh:boolean):ReturnType<typeof selectSearchCandidates>;
};
type AcquireTask = Parameters<typeof reconcileBookRegistration>[0] & Parameters<typeof sourcePolicy>[0] & {
  scope: PublicationTask["scope"];
  family:PolicyFor<"book">;
  files:Parameters<typeof bookImportStages>[0];
  book():Pick<BookRow,"id"|"title"|"author"|"description">|null;
  generation:number;
  active():void;
  log(message:string):void;
  fixed?():ReturnType<typeof readBookSelection>;
  audioRequest?():ReturnType<typeof requireAudioEditionRequest>;
  noMatch?():void;
  ownedAudio?():(hash:string|null,url:string)=>boolean;
  requiresDemand:boolean;
  customModel:boolean;
  editionPreference:Parameters<typeof assessBookUpgrade>[1]["editionPreference"];
  history():CandidateHistory;
  search?:Search;
  feedWanted?():boolean;
  validateRepair?():void;
  baseline?():ReturnType<typeof currentBookQualityBaseline>;
  automatic?():boolean;
  release(id:number):Pick<ReleaseRow,"book_id"|"media_type"|"info_hash"|"status">;
  currentEditionHas?(id:number,parts:{infoHash?:string|null;url:string}[]):boolean;
  assess?(evidence:Parameters<typeof assessBookUpgrade>[1]):ReturnType<typeof assessBookUpgrade>;
  register(request:Parameters<typeof planSnatchGroup>[2],options:Omit<Register,"registration">,
    progress:Pick<BookProgress,"media"|"read"|"save">,baseline:string):
    Promise<NonNullable<BookProgress["attachment"]>|RejectedRelease|"done">;
  failPart(part:number,release:number,message:string):void;
  pendingEditions?():Iterable<number>;
};

export function bookInputs(ctx: AcquireTask, job: Request, progress: BookProgress) {
  const {payload} = job;
  if (payload.fixedSelection !== undefined && (!payload.oneShot || !payload.requireResult ||
      !payload.bookId || payload.bookId !== job.book_id || payload.media?.length !== 1 ||
      payload.audioEdition || payload.feedCandidateIds || payload.repairReviewJobId || payload.publicationOnly))
    throw new Error("Invalid fixed book request");
  const fixed = payload.fixedSelection === undefined ? undefined :
    ctx.fixed!();
  const audioEdition = payload.audioEdition === undefined ? undefined : audioEditionSchema.parse(payload.audioEdition);
  if (audioEdition) {
    if (!payload.bookId || job.book_id !== payload.bookId || payload.media?.length !== 1 || payload.media[0] !== "audio" ||
        payload.feedCandidateIds !== undefined || payload.considerUpgrade || payload.repairReviewJobId !== undefined)
      throw new Error("Invalid targeted audiobook acquisition");
  }
  const spec = audioEdition ? ctx.audioRequest!() : undefined;
  if (payload.feedCandidateIds !== undefined) {
    feedCandidateSchema.parse(payload.feedCandidateIds);
    if (payload.media?.length !== 1 || !bookFormats.includes(payload.media[0]))
      throw new Error("Book RSS acquisition requires exactly one media type");
  }
  const book = payload.bookId && ctx.book();
  if (!book) return null;
  const {media} = progress;
  const scope = ctx.scope();
  const subject = acquisitionSubject(ctx.family,book.id,[media],scope,ctx.active);
  const {items,assertActive} = subject;
  let skipped = false;
  let held = false;
  const requiresDemand = ctx.requiresDemand;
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
  const ordinary = !audioEdition && !payload.considerUpgrade && !payload.forceAgent && !payload.priorFailure && !ctx.customModel;
  const rejected = ctx.history();
  const admission = {transaction:ctx.transaction,releaseHealth:ctx.releaseHealth};
  const {eligible,review:reviewSources} = sourcePolicy(admission,rejected,ctx.active);
  const search = (first: number, initial: boolean, distinct?:(member:Member)=>boolean) =>
    selectWithIndexerRecovery(ctx.search!, { query, media, jobId: job.id, bookId: book.id, probe:!!distinct,
      feedCandidateIds: distinct || rejected.recovering ? undefined : payload.feedCandidateIds },
      async (batch, fresh, inbox) => {
        const owned = audioEdition ? ctx.ownedAudio!() : undefined;
        const rows = wanted() ? batch.map(result => ({...releaseOfferFromResult(result),result})) : [];
        const review = await reviewSources(rows,{
          position:first, distinct, complete:fresh && ordinary && initial,
          accept:!audioEdition ? undefined : offer => {
            if (spec && !matchesPerformance(offer.title,spec)) return false;
            const hash = offer.infoHash ? normalizeInfoHash(offer.infoHash) : null;
            return !owned!(hash,offer.url);
          },
        }, ({offers},allowDecisions) => ctx.search!.select( {
          query, media, results:offers.map(row => row.result), audioEdition, performance: spec, ...exclusions,
          editionPreference: media === "audio" && !audioEdition ? ctx.editionPreference : undefined,
          forceAgent: payload.forceAgent === true, priorFailure: payload.priorFailure === true,
          book: { id: book.id, title: book.title, author: book.author },
        }, {rank:subject.rank},allowDecisions));
        const {selections,...facts} = review;
        const rowsByEdition = selections.map(selection => ({
          selection:bookCandidate.parse(selection),
          ids:inbox ? selection.parts.map(part=>{
            const id = inbox.get(part);
            if (id === undefined) throw Error("Unknown release in RSS selection");
            return id;
          }) : null,
        }));
        return {review:facts,selections:bookRankings.rank(rowsByEdition,first,rejected)};
      });

  const result = { snatchSucceeded: false, noResultReason: null as string | null };

  const saved = progress.read();
  const ranking = async () => {
    if (!saved?.adding && !wanted()) return null;
    const feedWanted = () => !payload.feedCandidateIds || ctx.feedWanted!();
    const feedEligible = !!progress.attachment || feedWanted();
    const repair = payload.repairReviewJobId !== undefined;
    if (repair) ctx.validateRepair!();
    const baseline = fixed || audioEdition || repair ? null : ctx.baseline!();
    if (baseline && scope.items[0]!.active !== "book:" + baseline.id)
      throw Error("Book upgrade baseline changed");
    const rules = fingerprint([book.id,book.title,book.author,media,audioEdition,payload.repairReviewJobId,
      baseline?.fingerprint,ctx.editionPreference]);
    const registration = selectionCheckpoint(rejected, [
      job.id, ctx.generation, book.id, media, audioEdition, payload.repairReviewJobId,
      baseline?.fingerprint, ctx.editionPreference,
    ]);
    const failedPart = saved?.approved?.submitted?.some(({releaseId, cache}) => {
      const part = ctx.release(releaseId);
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
      if (!automatic || ctx.automatic!()) return true;
      held = true;
      return false;
    };
    const reconcile = () => reconcileBookRegistration({settle:ctx.settle,releaseHealth:ctx.releaseHealth}, progress,
      registration.baseline, () => allowed() && !failedPart, repair ? "recovery" : baseline ? "upgrade" : "initial");
    const restricted = !!(fixed || audioEdition);
    const locked = !!(saved?.adding || saved?.approved?.submitted?.length);
    if (!saved?.adding && !allowed()) return null;
    let plan = saved;
    const log = `[acquire] job=${job.id} book=${book.id} media=${media}`;
    const selectionFor = (baseline:string) => selectionCheckpoint(rejected,
      [baseline,plan?.baseline ?? rules,plan?.context.backup ?? false,plan?.first ?? 0],
      () => progress.read()?.approved?.assessment);
    type Entry = NonNullable<typeof plan>["attempts"][number];
    const assess = async ({selection,ids}:Entry,position:number,origin:ReviewOrigin) => {
      if (!feedWanted()) return "done" as const;
      if (!plan) throw Error("Missing book discovery");
      const {first,baseline:rules,context,attempts} = plan;
      const selectionIndex = position-first;
      const decision = context.review;
      const approved = origin === "approved" ? plan.approved : undefined;
      if (approved && approved.position !== selectionIndex) throw Error("Mismatched book selection checkpoint");
      // Feed polling can refresh URLs, but never change a submitted part.
      const lookup = ids && !(approved && locked) ? feedInventory(ctx.search!,media,ids) : undefined;
      const parts = lookup && ids ? selection.parts.map((part,i) =>
        lookup(ids[i]!,releaseOfferFromResult(part).key).result) : selection.parts;
      const {key, hash, offers} = editionIdentity(parts);
      const previous = rejected.find(key,hash);
      if (previous) return previous;
      if (!offers.every(eligible)) return new RejectedRelease("blocked",key,hash);
      ctx.log(`${log} selection=${selectionIndex} mode=${decision.mode} confidence=${decision.confidence.toFixed(2)}` +
        ` trigger=${decision.trigger} parts=${parts.length} reason=${JSON.stringify(decision.reason)}`);
      let assessment: BookQualityAssessment | null = null;
      if (baseline) {
        if (ctx.currentEditionHas!(baseline.id,parts))
          return new RejectedRelease("not-improved",key,hash);
        assessment = approved?.assessment ?? await ctx.assess!({
          title:book.title,author:book.author,description:book.description?.slice(0,8000) ?? null,
          editionPreference:ctx.editionPreference,phase:"release",media,current:baseline.facts,
          candidate: { manifestation: selection.manifestation, parts: parts.map(({title, provider, sizeBytes}) =>
            ({ title, provider, sizeBytes })) },
        });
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
      return {release:{selectionIndex,selection,parts,bookUpgrade,key,hash},parts:offers,groupKey:key,assessment,
        pin:()=>progress.save({first,baseline:rules,context,attempts,approved:{position:selectionIndex,assessment,submitted:[]}})};
    };
    const {adding,approved} = plan ?? {};
    const pinned = adding && approved && plan?.attempts[approved.position]?.selection;
    if (adding && !pinned) throw Error("Missing pending registration approval");
    const identity = pinned && editionIdentity(pinned.parts);
    type Release = Evidence<typeof assess>["release"];
    const pending = adding && approved && pinned && identity ? {
      position:plan!.position,key:adding.key,infoHash:adding.cache.infoHash,
      async reconcile() {
        const settled = await reconcile();
        if (!settled) throw Error("Missing book registration settlement");
        return settled;
      },
      read(index:number):Release {
        if (index !== plan?.position) throw Error("Mismatched book registration position");
        return {selectionIndex:approved.position,selection:pinned,parts:pinned.parts,key:identity.key,hash:identity.hash,
          bookUpgrade:baseline && approved.assessment ? {baseline,preflight:approved.assessment} : undefined};
      },
    } : undefined;
    const registrationPlan = async (release:Release,settled?:RegistrationProof) => {
      if (!plan) throw Error("Missing book discovery");
      const {first,context:{review:decision}} = plan;
      if (!allowed()) return "done" as const;
      const { selectionIndex, selection, parts, bookUpgrade } = release;
      if (pending && first+selectionIndex === pending.position && approved) {
        if (!settled || !identity) throw Error("Unsettled book registration");
        // Verify the original approval, not a new preference applied mid-edition.
        const cursor = selectionFor(adding!.baseline).cursor(approved.assessment);
        const submitted = approved.submitted?.length || settled.proof === "bound";
        if (settled.stopped || (!submitted && rules !== plan.baseline) || !identity.offers.every(eligible) ||
            (baseline && !bookUpgrade) || failedPart)
          return new RejectedRelease("blocked",release.key,settled.stopped ? settled.infoHash : release.hash);
        if (cursor.kind !== "resume" || cursor.position !== pending.position ||
            cursor.choice.rankingId !== plan.rankingId || cursor.choice.key !== release.key)
          throw Error("Mismatched book selection checkpoint");
        if (!feedWanted()) return "done" as const;
      }
      return ctx.register(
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
          bookUpgrade,
          bookRepair: repair ? { reviewJobId: payload.repairReviewJobId! } : undefined,
          audioEditionRequestId: audioEdition ? job.id : undefined,
          onLog: (line) => ctx.log( `[acquire] job=${job.id} book=${book.id} media=${media} ${line}`),
          preferAgentImport: !audioEdition && decision.mode === "agent",
          assertActive: ctx.active,
          operationKey: `acquire:${job.id}:${media}:${first+selectionIndex}:${release.key}`,
          feedReleaseIdsByPart: plan.attempts[selectionIndex]?.ids ?? undefined,
          selectedCopiesByPart: parts.map((part, index) => ({
            selected: part,
            alternatives: selection.matchingCopies?.[index] ?? [],
          })),
        },{media,read:progress.read,save:progress.save},registration.baseline
      );
    };
    const pin = progress.attachment;
    if (pin && (!plan?.approved || pin.position !== plan.position ||
        editionIdentity(plan.current.selection.parts).key !== pin.key))
      throw Error("Mismatched acquisition attachment");
    const binding = pin && {key:pin.key,position:pin.position,infoHash:pin.parts[0]!.hash};
    const {discovery,canReplace,select} = reviewedPage<Entry,number,Release>({
      initial:plan && {...plan,rankingId:approved ? plan.rankingId : undefined},
      discovery:{attempt:n=>n},position:n=>n,fixed:restricted,probe:probeReplacement,assess,
      refill:{backup:plan?.context.backup,attached:!!pin,rulesMatch:saved?.baseline === rules,locked},
      get checkpoint() { return selectionFor(registration.baseline); },
      members:({selection})=>selection.parts.map(part=>sourceMember(releaseOfferFromResult(part))),
      eligible:({selection}) => {
        const {key,offers} = editionIdentity(selection.parts);
        return !rejected.excludes(key) && offers.every(eligible);
      },
      async search(first,distinct) {
        if (!allowed()) return {choices:[]};
        const {selections:choices,review,retryInMs} = fixed ? {
          selections:[{selection:fixed.selection,ids:null}],retryInMs:undefined,
          review:{mode:"deterministic" as const,trigger:"none" as const,confidence:1,reason:"Manual selection",error:null},
        } : await search(first,!distinct && !repair && !baseline,distinct);
        assertActive();
        if (!allowed()) return {choices:[]};
        if (review.error) ctx.log(`${log} decision_error=${JSON.stringify(review.error)} trigger=${review.trigger}`);
        if (!choices.length && !distinct) {
          ctx.log(`${log} no_result mode=${review.mode} trigger=${review.trigger} reason=${JSON.stringify(review.reason)}`);
          result.noResultReason = `${media}: ${review.reason ?? "no candidate selected"}`;
        }
        return {choices,retryInMs,retain(attempts) {
          progress.save({attempts,first,baseline:rules,context:{review,backup:false}});
          plan = progress.read();
        }};
      },
    });
    return acquisitionInput(admission,rejected,{
      items,assertActive,...bookImportStages(ctx.files,{type:"acquire",id:job.id}),
      attach:registrationPlan,
      async download(attachment:NonNullable<BookProgress["attachment"]>) {
        return progress.observation(attachment,demand,
          ()=>canReplace(attachment.position,attachment.parts.map(({hash})=>({hash}))));
      },
      discovery,select,
      async failed(error:unknown) {
        if (isExecutionInterruption(error)) throw error;
        if (error instanceof DemandEnded) {
          await reconcile();
          return;
        }
        if (progress.attachment) throw error;
        const message = (error as Error).message;
        ctx.log( `[acquire] job=${job.id} book=${book.id} media=${media} snatch_error=${JSON.stringify(message)}`);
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
            ctx.failPart(part,release,message);
          },
        }))};
      },
    });
  };
  const inventory = saved || !requiresDemand || directedSearch(payload) || payload.feedCandidateIds ||
      payload.considerUpgrade || audioEdition || payload.repairReviewJobId ? undefined : {
    reusableVersions:()=>ctx.pendingEditions!(),
    items,assertActive,
    async publish(id:number) {
      if (!wanted()) return "done" as const;
      try {
        const status = await ctx.files.finish!(id,demand);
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
    transaction:write=>ctx.transaction(write),
    facts:()=>({withdrawn:skipped,held,fulfilled:!!progress.attachment || result.snatchSucceeded}),
    required:payload.requireResult ? () => new Error(
      `Auto-acquire found no usable release for book ${book.id}; ${result.noResultReason ?? "no candidate selected"}`) : undefined,
    close:progress.close,
    record(outcome) {
      if (outcome === "exhausted" && audioEdition) ctx.noMatch!();
    },
  };
  return {intent:"offers" as const,inventory,ranking,terminal,demand:progress.demand};
}
