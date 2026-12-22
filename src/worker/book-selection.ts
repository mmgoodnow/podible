import type { JobStore } from "../db/job-store";
import type { ItemScope } from "@podible/engine/item";
import type { BookAssets } from "../library/book-assets";
import type { CandidateHistory, Member } from "@podible/engine/choices";
import type { ReleaseRow, BookRow, MediaType } from "../app-types";
import { candidateRejection } from "@podible/engine/rules";
import { bookImportStages, type ImportTask } from "./imports";
import type { readBookSelection } from "../media/book-selection";
import { feedInventory } from "../media/feed-offers";
import type { PolicyFor } from "./family-policy";
import { bookRankings, editionIdentity, bookCandidate } from "../media/book-ranking";
import {
  acquisitionSubject, RejectedRelease, type Evidence, type RegistrationProof, type RejectionEffects,
  type Replacement, type ReviewOrigin, type ReviewPolicy, type ReviewWindow, type Terminal,
} from "@podible/engine/acquisition";
import type { BookProgress } from "./book-progress";
import { fingerprint } from "../media/ranking";
import { selectionCheckpoint, sourceMember, sourcePolicy } from "./selection";
import { reconcileBookRegistration } from "./book-registration";
import type { selectSearchCandidates } from "../library/agents";
import { bookCopyKey, type planSnatchGroup } from "../library/service";
import { type currentBookQualityBaseline, bookAutomaticUpgradeAllowed, pendingBookReview, type finalizeBookUpgrade } from "../library/quality-state";
import { importedBookWriters } from "../library/book-parts";
import type { assessBookUpgrade } from "../library/quality-agent";
import type { BookQualityAssessment } from "@podible/books/quality";
import { bookDiscovery } from "@podible/application/book-search";
import { isExecutionInterruption } from "../runtime/execution-control";
import { selectWithIndexerRecovery } from "./indexer-search";
import { z } from "zod";
import { audioEditionLabels, audioEditionSchema, matchesPerformance, type requireAudioEditionRequest } from "../library/audio-editions";
import { normalizeInfoHash } from "../media/torrent";
import { releaseOfferFromResult } from "../media/release-offer";

export const acquisition = bookDiscovery.extend({
  publicationOnly:z.strictObject({edition:z.int().positive(),release:z.int().positive()}).optional(),
  bookId:z.int().positive(),
  /** Server-owned durable inbox references; never accepted from search/snatch RPC payloads. */
  feedCandidateIds:z.array(z.int().positive()).min(1).max(1000).optional(),
  feedRoutingNote:z.string().optional(),
  repairReviewJobId:z.int().positive().optional(),
  /** Set only by the dedicated audio edition request service. */
  audioEdition:audioEditionSchema.optional(),
});
export type AcquirePayload = z.infer<typeof acquisition>;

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

export function selectedBook(ctx:PublicationTask, job:Request) {
  const {payload,media} = job;
  const chosen = payload.publicationOnly;
  if (!chosen || !payload.oneShot || payload.media?.length !== 1 || payload.bookId !== job.book_id ||
      payload.fixedSelection !== undefined || payload.audioEdition || payload.feedCandidateIds)
    throw new Error("Invalid book publication request");
  const {items,assertActive} = acquisitionSubject(ctx.family,job.book_id,[media],ctx.scope(),ctx.active);
  return {
    items,assertActive,stagedVersion:async()=>chosen,
    async publish() {
      const pending = ctx.selected();
      if (pending !== undefined) await ctx.finish(pending);
      if (ctx.pending()) throw new Error("Cannot prove ownership of the selected edition");
      return "done" as const;
    },
  };
}

type Search = Parameters<typeof selectWithIndexerRecovery>[0] & {
  select(input:Parameters<typeof selectSearchCandidates>[1],
    subject:NonNullable<Parameters<typeof selectSearchCandidates>[2]>["subject"],
    fresh:boolean):ReturnType<typeof selectSearchCandidates>;
};
type AcquireTask = Parameters<typeof reconcileBookRegistration>[0] & Parameters<typeof sourcePolicy>[0] & {
  scope: PublicationTask["scope"];
  family:PolicyFor<"book">;
  files:ImportTask;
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
  failPart(part:number,release:number,message:string):void;
  pendingEditions?():Iterable<number>;
};

export type BookRegistration = (request:Parameters<typeof planSnatchGroup>[2],options:Omit<Register,"registration">,
  progress:Pick<BookProgress,"media"|"read"|"save">,baseline:string) =>
  Promise<NonNullable<BookProgress["attachment"]>|RejectedRelease|"done">;

export function bookSelection(ctx: AcquireTask, job: Request, progress: BookProgress) {
  const {payload} = job;
  if (payload.fixedSelection !== undefined && (!payload.oneShot || !payload.requireResult ||
      !payload.bookId || payload.bookId !== job.book_id || payload.media?.length !== 1 ||
      payload.audioEdition || payload.feedCandidateIds || payload.repairReviewJobId || payload.publicationOnly))
    throw new Error("Invalid fixed book request");
  const fixed = payload.fixedSelection === undefined ? undefined : ctx.fixed!();
  const {audioEdition, rejectedUrls, rejectedGuids, rejectedInfoHashes} = payload;
  if (audioEdition && (job.book_id !== payload.bookId || payload.media?.length !== 1 || payload.media[0] !== "audio" ||
      payload.feedCandidateIds !== undefined || payload.considerUpgrade || payload.repairReviewJobId !== undefined))
    throw new Error("Invalid targeted audiobook acquisition");
  const spec = audioEdition ? ctx.audioRequest!() : undefined;
  if (payload.feedCandidateIds && payload.media?.length !== 1)
    throw new Error("Book RSS acquisition requires exactly one media type");
  const book = ctx.book();
  if (!book) return null;
  const {media,demand:request} = progress;
  const scope = ctx.scope();
  const subject = acquisitionSubject(ctx.family,book.id,[media],scope,ctx.active);
  const {items,assertActive} = subject;
  let skipped = false;
  let held = false;
  const {requiresDemand} = ctx;
  const wanted = () => {
    if (requiresDemand && !skipped) skipped = !request.wanted();
    return !skipped;
  };
  const demand = () => { if (!wanted()) throw new DemandEnded(); };
  let snatchSucceeded = false;
  let noResultReason: string | undefined;
  const inventory = ctx.pendingEditions && {
    reusableVersions:ctx.pendingEditions,
    items,assertActive,
    async publish(id:number) {
      if (!wanted()) return "done" as const;
      try {
        const status = await ctx.files.finish!(id,demand);
        if (status !== "active") return;
        snatchSucceeded = true;
        return "done" as const;
      } catch (error) {
        if (error instanceof DemandEnded) return "done" as const;
        throw error;
      }
    },
  };
  const terminal:Terminal = {
    transaction:write=>ctx.transaction(write),
    facts:()=>({withdrawn:skipped,held,fulfilled:!!progress.attachment || snatchSucceeded}),
    required:payload.requireResult ? () => new Error(
      `Auto-acquire found no usable release for book ${book.id}; ${noResultReason ?? "no candidate selected"}`) : undefined,
    close:progress.close,
    record(outcome) {
      if (outcome === "exhausted" && audioEdition) ctx.noMatch!();
    },
  };
  const facts = {items,assertActive,inventory,terminal,demand:request};
  const initial = progress.read();
  const {adding,approved} = initial ?? {};
  if (!adding && !wanted()) return facts;

  const feedWanted = () => !payload.feedCandidateIds || ctx.feedWanted!();
  const feedEligible = !!progress.attachment || feedWanted();
  const repair = payload.repairReviewJobId !== undefined;
  if (repair) ctx.validateRepair!();
  const baseline = fixed || audioEdition || repair ? null : ctx.baseline!();
  if (baseline && scope.items[0]!.active !== "book:" + baseline.id)
    throw Error("Book upgrade baseline changed");
  const failedPart = approved?.submitted?.some(({releaseId, cache}) => {
    const part = ctx.release(releaseId);
    if (!part || part.book_id !== book.id || part.media_type !== media || part.info_hash !== cache.infoHash)
      throw new Error("Submitted book part changed ownership");
    return part.status === "failed";
  });
  // An explicit selection supersedes even a first download. A pending
  // add still needs observation, but must not acquire another writer.
  const restricted = !!(fixed || audioEdition);
  const allowed = () => {
    if (!wanted() || !feedEligible) return false;
    if (progress.attachment || restricted || repair || ctx.automatic!()) return true;
    held = true;
    return false;
  };
  if (!adding && !allowed()) return facts;

  const query = `${book.title} ${book.author}`.trim();
  const ordinary = !audioEdition && !payload.considerUpgrade && !payload.forceAgent && !payload.priorFailure && !ctx.customModel;
  const rejected = ctx.history();
  const {eligible,review:reviewSources} = sourcePolicy(ctx,rejected,ctx.active);
  const search = (first: number, distinct?:(member:Member)=>boolean) =>
    selectWithIndexerRecovery(ctx.search!, { query, media, jobId: job.id, bookId: book.id, probe:!!distinct,
      feedCandidateIds: distinct || rejected.recovering ? undefined : payload.feedCandidateIds },
      async (batch, fresh, inbox) => {
        const owned = audioEdition ? ctx.ownedAudio!() : undefined;
        const rows = wanted() ? batch.map(result => ({...releaseOfferFromResult(result),result})) : [];
        const {selections,...facts} = await reviewSources(rows,{
          position:first, distinct, complete:fresh && ordinary && !distinct && !repair && !baseline,
          accept:!audioEdition ? undefined : offer => {
            if (spec && !matchesPerformance(offer.title,spec)) return false;
            const hash = offer.infoHash ? normalizeInfoHash(offer.infoHash) : null;
            return !owned!(hash,offer.url);
          },
        }, ({offers},allowDecisions) => ctx.search!.select({
          query, media, results:offers.map(row => row.result), audioEdition, performance: spec,
          rejectedUrls, rejectedGuids, rejectedInfoHashes,
          editionPreference: media === "audio" && !audioEdition ? ctx.editionPreference : undefined,
          forceAgent: payload.forceAgent === true, priorFailure: payload.priorFailure === true,
          book: { id: book.id, title: book.title, author: book.author },
        }, {rank:subject.rank},allowDecisions));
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

  const rules = fingerprint([book.id,book.title,book.author,media,audioEdition,payload.repairReviewJobId,
    baseline?.fingerprint,ctx.editionPreference]);
  const registrationBaseline = fingerprint([
    job.id, ctx.generation, book.id, media, audioEdition, payload.repairReviewJobId,
    baseline?.fingerprint, ctx.editionPreference,
  ]);
  const reconcile = () => reconcileBookRegistration(ctx, progress,
    registrationBaseline, () => allowed() && !failedPart, repair ? "recovery" : baseline ? "upgrade" : "initial");
  const locked = !!(adding || approved?.submitted?.length);
  const log = `[acquire] job=${job.id} book=${book.id} media=${media}`;
  const selectionFor = (baseline:string, saved = progress.read()) => selectionCheckpoint(rejected,
    [baseline,saved?.baseline ?? rules,saved?.context.backup ?? false,saved?.first ?? 0],
    () => saved?.approved?.assessment);
  type Entry = NonNullable<typeof initial>["attempts"][number];
  const assess = async ({selection,ids}:Entry, _attempt:number, origin:ReviewOrigin,
    {first,index,position,attempts}:ReviewWindow<Entry>) => {
    if (!feedWanted()) return "done" as const;
    const saved = progress.read();
    if (!saved) throw Error("Missing book discovery");
    const decision = saved.context.review;
    const approval = origin === "approved" ? saved.approved : undefined;
    if (origin === "approved" && (approval?.position !== index || saved.position !== position))
      throw Error("Mismatched book selection checkpoint");
    // Feed polling can refresh URLs, but never change a submitted part.
    const lookup = ids && !(approval && locked) ? feedInventory(ctx.search!,media,ids) : undefined;
    const parts = lookup && ids ? selection.parts.map((part,i) =>
      lookup(ids[i]!,releaseOfferFromResult(part).key).result) : selection.parts;
    const {key, hash, offers} = editionIdentity(parts);
    const previous = rejected.find(key,hash);
    if (previous) return previous;
    if (!offers.every(eligible)) return new RejectedRelease("blocked",key,hash);
    ctx.log(`${log} selection=${index} mode=${decision.mode} confidence=${decision.confidence.toFixed(2)}` +
      ` trigger=${decision.trigger} parts=${parts.length} reason=${JSON.stringify(decision.reason)}`);
    let assessment: BookQualityAssessment | null = null;
    if (baseline) {
      if (ctx.currentEditionHas!(baseline.id,parts))
        return new RejectedRelease("not-improved",key,hash);
      assessment = approval?.assessment ?? await ctx.assess!({
        title:book.title,author:book.author,description:book.description?.slice(0,8000) ?? null,
        editionPreference:ctx.editionPreference,phase:"release",media,current:baseline.facts,
        candidate: { manifestation: selection.manifestation, parts: parts.map(({title, provider, sizeBytes}) =>
          ({ title, provider, sizeBytes })) },
      });
      if (!assessment) {
        noResultReason = "No book quality reviewer configured";
        return "retry" as const;
      }
    }
    const listings = offers.map(({key:id,provider},index) => ({id,provider,externalId:parts[index]!.guid ?? id}));
    const facts = assessment ?? {initial:selection.parts.map(part => ({
      id:releaseOfferFromResult(part).key,mediaType:part.mediaType,infoHash:part.infoHash,
    }))};
    const denial = candidateRejection("release",!!baseline,subject.assess(items[0]!,listings,{phase:"release"},facts));
    if (denial) {
      noResultReason = assessment?.reason ?? "Selected edition does not cover the requested format";
      return new RejectedRelease(baseline ? "not-improved" : denial,key,hash);
    }
    const bookUpgrade = baseline && assessment ? {baseline,preflight:assessment} : undefined;
    return {release:{position,parts,bookUpgrade,key,hash},parts:offers,groupKey:key,assessment,
      pin:()=>progress.save({first,attempts,baseline:saved.baseline,context:saved.context,approved:{position:index,assessment,submitted:[]}})};
  };

  const identity = initial && approved && editionIdentity(initial.current.selection.parts);
  if (adding && !identity) throw Error("Missing pending registration approval");
  type Release = Evidence<typeof assess>["release"];
  const pending = initial && adding && approved && identity ? {
    position:initial.position,key:adding.key,infoHash:adding.cache.infoHash,
    async reconcile() {
      const settled = await reconcile();
      if (!settled) throw Error("Missing book registration settlement");
      return settled;
    },
    read(position:number):Release {
      if (position !== initial.position) throw Error("Mismatched book registration position");
      return {position,parts:initial.current.selection.parts,key:identity.key,hash:identity.hash,
        bookUpgrade:baseline && approved.assessment ? {baseline,preflight:approved.assessment} : undefined};
    },
  } : undefined;
  const registration = async (release:Release,settled?:RegistrationProof) => {
    if (!allowed()) return "done" as const;
    const {position,parts,bookUpgrade} = release;
    if (initial && adding && position === initial.position) {
      if (!settled || !identity || !approved) throw Error("Unsettled book registration");
      // Verify the original approval, not a new preference applied mid-edition.
      const cursor = selectionFor(adding.baseline,initial).cursor(approved.assessment);
      const submitted = approved.submitted?.length || settled.proof === "bound";
      if (settled.stopped || (!submitted && rules !== initial.baseline) || !identity.offers.every(eligible) ||
          (baseline && !bookUpgrade) || failedPart)
        return new RejectedRelease("blocked",release.key,settled.stopped ? settled.infoHash : release.hash);
      if (cursor.kind !== "resume" || cursor.position !== position ||
          cursor.choice.rankingId !== initial.rankingId || cursor.choice.key !== release.key)
        throw Error("Mismatched book selection checkpoint");
      if (!feedWanted()) return "done" as const;
    }
    const saved = progress.read();
    if (!saved?.approved || saved.position !== position) throw Error("Mismatched book selection checkpoint");
    const {selection,ids} = saved.current;
    const decision = saved.context.review;
    return [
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
        parts: parts.map((selected,index) => ({
          selected, alternatives:selection.matchingCopies?.[index] ?? [], inboxId:ids?.[index],
        })),
      },
      {
        automatic: !fixed,
        reject(failed) {
          const {key,hash} = release;
          return new RejectedRelease(failed.conflict ? "coverage" : "blocked",key,
            hash ?? (parts.length === 1 ? failed.release.info_hash : undefined));
        },
        bind(releases) {
          if (releases.length) return progress.bind(release.key,position,releases);
          snatchSucceeded = true;
          return "done";
        },
        requiresDemand,
        assertWanted() {
          if (!allowed()) throw new DemandEnded();
        },
        bookUpgrade,
        bookRepair: repair ? { reviewJobId: payload.repairReviewJobId! } : undefined,
        audioEditionRequestId: audioEdition ? job.id : undefined,
        onLog: (line) => ctx.log(`${log} ${line}`),
        preferAgentImport: !audioEdition && decision.mode === "agent",
        assertActive: ctx.active,
        operationKey: `acquire:${job.id}:${media}:${position}:${release.key}`,
        // Only feedInventory may refresh an approved listing's download URL.
        approved: selection.parts.map((part,index) => bookCopyKey(part,
          selection.matchingCopies?.[index] ?? [], ids?.[index], ids ? parts[index]?.url : part.url)),
      },{media,read:progress.read,save:progress.save},registrationBaseline
    ] satisfies Parameters<BookRegistration>;
  };

  const pin = progress.attachment;
  if (pin && (pin.position !== initial?.position || pin.key !== identity?.key))
    throw Error("Mismatched acquisition attachment");
  const binding = pin && {key:pin.key,position:pin.position,infoHash:pin.parts[0]!.hash};
  const review:ReviewPolicy<Entry,number,Release> = {
    initial:initial && {...initial,rankingId:approved ? initial.rankingId : undefined},
    discovery:{attempt:n=>n},position:n=>n,fixed:restricted,assess,
    refill:{backup:initial?.context.backup,attached:!!pin,rulesMatch:initial?.baseline === rules,locked},
    get checkpoint() { return selectionFor(registrationBaseline); },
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
      } : await search(first,distinct);
      assertActive();
      if (!allowed()) return {choices:[]};
      if (review.error) ctx.log(`${log} decision_error=${JSON.stringify(review.error)} trigger=${review.trigger}`);
      if (!choices.length && !distinct) {
        ctx.log(`${log} no_result mode=${review.mode} trigger=${review.trigger} reason=${JSON.stringify(review.reason)}`);
        noResultReason = `${media}: ${review.reason ?? "no candidate selected"}`;
      }
      return {choices,retryInMs,retain(attempts) {
        progress.save({attempts,first,baseline:rules,context:{review,backup:false}});
      }};
    },
  };
  const effects:RejectionEffects = {
    groupKey:adding && identity?.key,
    clear:()=>{ if (progress.attachment) progress.clear(); },
    group() {
      const current = progress.attachment;
      return current && {key:current.key,members:current.parts.map(({part,release,hash})=>({
        key:String(release),hash,
        fail:message=>ctx.failPart(part,release,message),
      }))};
    },
  };
  return {
    ...facts, store:ctx, review, effects,
    files:bookImportStages(ctx.files,{type:"acquire",id:job.id}),
    transfer:{
      registration,
      observation(attachment:NonNullable<BookProgress["attachment"]>,canReplace:Replacement) {
        return progress.observation(attachment,demand,
          ()=>canReplace(attachment.position,attachment.parts.map(({hash})=>({hash}))));
      },
    },
    async failed(error:unknown) {
      if (isExecutionInterruption(error)) throw error;
      if (error instanceof DemandEnded) {
        await reconcile();
        return;
      }
      if (progress.attachment) throw error;
      const message = (error as Error).message;
      ctx.log(`${log} snatch_error=${JSON.stringify(message)}`);
      if (progress.read()?.adding) throw error;
      throw new Error(`Auto-acquire failed for book ${book.id}; ${media}: ${message}`,{cause:error});
    },
    checkpoints:{
      registration:pending,
      transfer:pin && binding && {...binding,read:()=>progress.restore(pin)},
      inspection:progress.inspecting && pin && binding ? {...binding,inventory:()=>progress.inventory(pin,demand)} : undefined,
    },
  };
}
