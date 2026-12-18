import { discover, rankedChoices, searchPositions, searchSources, type Discovery, type SearchInput } from "@podible/engine/choices";
import type { MovieRun } from "../movies/acquisition-input";
import type { TvRun } from "../tv/acquisition-input";
import { acceptCandidate } from "@podible/engine/rules";
import { evaluateVideoQuality, videoFactsSchema } from "@podible/video/quality";
import { completeTvSource, reusableTvSources, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { assertDownloadObservation, DOWNLOAD_STALL_MS } from "../media/download-lifecycle";
import { TorrentNotFoundError, type TorrentSnapshot } from "../media/torrent-client";
import { capacityStop } from "../media/download-capacity";
import { isExecutionInterruption } from "../runtime/execution-control";
import { RejectedRelease, type Alternatives } from "@podible/engine/acquisition";
import { z } from "zod";
import { refreshFeedOffer, refreshFeedOffers } from "../media/feed-offers";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import type { ReleaseSearch } from "../media/offers";
import { durableStep } from "./context";
import { providerStep, waitForIndexers } from "./provider-step";
import { readSelection, rememberSelectedCopies } from "../media/selected-copies";
import { rankings } from "../media/ranking";
import { selectionCheckpoint } from "./selection";
import { ProviderFailure } from "../media/provider-failure";
import { nextProviderDelay, providerDelay } from "../media/indexer-errors";

type Alternative<T> = { offer:ReleaseOffer; review:T };

type Picked<T> = {
  offer:ReleaseOffer | null;
  review:T;
  matchingOffers?:ReleaseOffer[];
  alternatives?:Alternative<T>[];
  deferred?:ReleaseSearch["deferred"];
};

export type Attempt = {source:TvSource | null; skipFileIndexes:number[]; attempt:number; prefix:string};
type ReviewRules = {allowDecisions:boolean; limited:boolean; repair:number|null; discovered?(offers:ReleaseOffer[]):void};
type Search<T> = {
  search(wave:number):Promise<ReleaseSearch>;
  review(offers:ReleaseOffer[], options:ReviewRules):Promise<Picked<T>>;
  starting?(source:SearchInput<ReleaseOffer>["kind"]):void;
  waiting?(providers:string[],wave:number):void;
};

function videoSelection<P,T extends {reason:string},R,Local=never>(run: MovieRun | TvRun, spec:{
  media:"movie" | "tv";
  rules:unknown[];
  schema:z.ZodType<T>;
  input:SearchInput<ReleaseOffer>;
  maximumBytes?:number|null;
  discovery:Discovery<P>;
  position(plan:P):number;
  query(position:number,replacing:boolean):Search<T>;
  decision(result:Picked<T>,rankingId?:string):object;
  release(plan:P,offer:ReleaseOffer,review:T,restored:boolean):R;
  reject?(review:T):string|undefined;
  repair?():number|null;
  miss(reason?:string):{message:string; decision?:object; report?(message:string,blocked:boolean):void; step?:string};
  promotion?:{valid():unknown; stop(message:string):"done"; stale:string; exhausted:string; defer(review:T,copies:ReleaseOffer[]):T};
  packs?:ReturnType<typeof packEvidence> & {
    source(plan:P):TvSource|null;
    reuse(source:TvSource,skip:number[]):P;
    retained(plan:P,source:TvSource):Local;
    sibling(plan:P,row:LivePack,reason:string):Local;
  };
}) {
  const {ctx,history,active,acquisition:{id:acquisitionId},emit} = run;
  const {repo} = ctx;
  const {rules,schema,input,maximumBytes,discovery,packs,promotion} = spec;
  const scope = {media:spec.media,targetId:run.target.id};
  const checkpoint = selectionCheckpoint(history, [scope, acquisitionId, rules]);
  const owner = scope.media + ":" + acquisitionId;
  const entry = z.strictObject({offer:releaseOfferSchema,review:schema});
  const plans = rankings(entry,z.null());
  function readRanking(key: string, id: string, baseline?: string) {
    const saved = plans.read(repo.rankings, id, owner);
    if ((baseline !== undefined && saved.baseline !== baseline) || saved.current?.offer.key !== key)
      throw new Error("Mismatched selection checkpoint");
    return { ...saved.current, alternatives: saved.remaining, rankingId: id };
  }
  const load = (key:string,id?:string) => {
    if (id) return readRanking(key, id, checkpoint.baseline);
    // Already-submitted choices from before the shared ranking record.
    const group = readSelection(repo,scope,acquisitionId,key);
    const old = z.object({alternatives:entry.array().max(searchPositions.length-1).optional()});
    return { offer:group.selected, review:schema.parse(group.review), ...old.parse(group.review) };
  };
  function save(position:number, offer:ReleaseOffer, review:T, copies:ReleaseOffer[] | "defer", alternatives:Alternative<T>[] = []) {
    const attempts = rankedChoices([{offer,review},...alternatives],
      choice => ({key:choice.offer.key,transfer:choice.offer.infoHash?.toLowerCase()}),position);
    return repo.transaction(() => {
      if (copies !== "defer") rememberSelectedCopies(repo, scope, acquisitionId, offer, copies);
      const id = plans.save(repo.rankings,{acquisitionId:owner,baseline:checkpoint.baseline,first:position,
        position,attempts,context:null});
      checkpoint.save(position, offer.key, load(offer.key,id),id);
      return id;
    });
  }
  const fixed = input.kind === "fixed";
  const withinLimit = (offer:ReleaseOffer) => fixed || (offer.sizeBytes ?? 0) <= (maximumBytes ?? Infinity);
  const eligible = (offer:ReleaseOffer) => withinLimit(offer) && !history.excludes(offer.key,offer.infoHash) &&
    !repo.releaseHealth.isOfferBlocked(offer);
  const prefixFor = (position:number) => scope.media+":attempt:"+position;
  async function choose(position:number) {
    const sources = searchSources(input,history,eligible);
    const inScope = (offer:ReleaseOffer) => input.kind === "search" ||
      (input.kind === "fixed" ? input.offer.key === offer.key : input.offers.some(o => o.key === offer.key));
    // Older rankings can include researched backups from outside the feed.
    // A saved alternative must pass the same scope check as a fresh choice.
    let saved = checkpoint.restoreChoice(position,load);
    if (!saved && position > 0) {
      const previous = checkpoint.restoreChoice(position,load,true);
      if (previous && previous !== "skip" && !fixed && input.kind !== "feed-only") {
        const [next,...rest] = (previous.alternatives ?? []).filter(({offer}) =>
          eligible(offer) && (inScope(offer) || sources[0]?.kind === "search"));
        if (next) {
          save(position,next.offer,next.review,[],rest);
          saved = next;
        }
      }
    }
    if (saved) {
      if (saved === "skip" || history.excludes(saved.offer.key,saved.offer.infoHash)) return "retry" as const;
      const offer = refreshFeedOffer(repo,scope.media,saved.offer);
      const reason = !inScope(offer) && !sources.some(source => source.kind === "search") ? "coverage" :
        repo.releaseHealth.isOfferBlocked(offer) ? "blocked" : !withinLimit(offer) ? "oversize" : null;
      if (reason) return new RejectedRelease(reason,offer.key,offer.infoHash ?? undefined);
      return {offer,review:saved.review,restored:true};
    }
    const options = spec.query(position,false), prefix = prefixFor(position);
    for (const [index,source] of sources.entries()) {
      active();
      options.starting?.(source.kind);
      // Keep the first receipt stable. A recovery search in this same
      // position must not replay the preceding feed miss.
      const base = index ? prefix+":replacement" : prefix;
      const phase = (wave:number) => wave ? base+":indexer-wave:"+wave : base;
      const choice = await discover({
        search: wave => providerStep<ReleaseSearch>(ctx,phase(wave)+":search",async () =>
          source.kind === "search" ? options.search(wave) : {offers:source.offers,warnings:[]}),
        async review(batch,wave) {
          const offers = refreshFeedOffers(repo,scope.media,batch.offers).filter(eligible);
          const repair = spec.repair?.() ?? null;
          const key = phase(wave)+":select"+(repair === null ? "" : ":nuke:"+repair);
          const result = await durableStep(ctx,key,async () => {
            active();
            // Alias searches may expand the inventory. Only the provider's
            // response can add a listing, never a recommendation itself.
            const inventory = new Map(offers.map(o => [o.key,o]));
            const picked = await options.review(offers,{
              discovered: source.kind === "search" ? found => {
                for (const row of found) if (!inventory.has(row.key) && eligible(row)) inventory.set(row.key,row);
              } : undefined,
              limited:source.kind !== "search",repair,
              allowDecisions:position === 0 && !wave && input.kind === "search" && repair === null &&
                offers.length === batch.offers.length && !batch.deferred?.length && !batch.warnings.length,
            });
            if (input.kind === "fixed" && picked.offer?.key !== input.offer.key)
              throw new Error("The selected manual release did not pass semantic review");
            // A review chooses a key. The provider owns the download identity.
            const {review} = picked;
            const offer = picked.offer && inventory.get(picked.offer.key);
            if (offer === undefined) throw new Error("Selection references an unknown release");
            if (offer && history.excludes(offer.key,offer.infoHash)) throw new Error("Selection repeated a retained failed release");
            const optional = (candidate:ReleaseOffer) => {
              const known = inventory.get(candidate.key);
              return known && known.key !== offer?.key && eligible(known) ? [known] : [];
            };
            const copies = (picked.matchingOffers ?? []).flatMap(optional);
            const alternatives = fixed || promotion ? [] :
              (picked.alternatives ?? []).flatMap(alt => optional(alt.offer).map(offer => ({...alt,offer})));
            const selection = {offer,review,matchingOffers:copies,deferred:picked.deferred};
            repo.transaction(() => {
              active();
              const id = !offer ? undefined : promotion
                ? save(position,offer,promotion.defer(review,copies),"defer")
                : save(position,offer,review,copies,alternatives);
              run.repo.decision(acquisitionId,{...spec.decision(selection,id),attempt:position});
            });
            return selection;
          });
          const invalidated = !result.offer && repair === null && spec.repair?.() != null;
          return {result,picked:!!result.offer,invalidated,deferred:result.deferred};
        },
        async wait(deferred,wave) {
          active();
          options.waiting?.(deferred.map(row => row.provider),wave);
          await waitForIndexers(ctx,phase(wave)+":wait-indexers",deferred,wave);
        },
      });
      if (choice.offer && repo.releaseHealth.isOfferBlocked(choice.offer))
        return new RejectedRelease("blocked",choice.offer.key,choice.offer.infoHash ?? undefined);
      if (choice.offer || index === sources.length-1) return {offer:choice.offer,review:choice.review,restored:false};
    }
    throw new Error("Missing search scope");
  }
  // A stalled choice still owns its download. Do not advance the cursor,
  // consume a position or quiesce the client just to find out what else exists.
  async function canReplace(plan:P, hash:string) {
    const position = spec.position(plan);
    if (input.kind === "fixed" || input.kind === "feed-only" ||
        position+1 >= Math.min(discovery.end ?? Infinity,searchPositions.length)) return false;
    const current = checkpoint.restoreChoice(position,load);
    if (!current || current === "skip") return false;
    const replacement = (offer:ReleaseOffer) => offer.key !== current.offer.key &&
      offer.infoHash?.toLowerCase() !== hash.toLowerCase() && eligible(offer);
    const backups = (current.alternatives ?? []).filter(row => replacement(row.offer) && !spec.reject?.(row.review));
    const rules = {allowDecisions:false,limited:false,repair:null};
    try {
      if (!backups.length) {
        const query = spec.query(position,true);
        query.starting?.("search");
        const batch = await query.search(0);
        active();
        const offers = refreshFeedOffers(repo,scope.media,batch.offers).filter(replacement);
        if (offers.length) {
          const pick = await query.review(offers,{...rules,repair:spec.repair?.() ?? null});
          active();
          const offer = offers.find(candidate => candidate.key === pick.offer?.key);
          if (offer && replacement(offer) && !spec.reject?.(pick.review)) backups.push({offer,review:pick.review});
        }
        if (!backups.length && batch.deferred?.length) return {retryInMs:nextProviderDelay(batch.deferred)!};
      }
      // Never relinquish a live pack on the strength of a partial replacement.
      if (packs && packs.count > 1) {
        const proposed = backups[0]?.offer, missing = packs.missing();
        let split = false;
        if (!missing.length) return false;
        for (const item of missing) {
          const query = packs.single(item);
          if (proposed && (await query.review([proposed],rules)).offer?.key === proposed.key) continue;
          if (!packs.splittable) return false;
          const candidates = (await query.search(0)).offers.filter(replacement);
          if (!candidates.length) return false;
          const pick = await query.review(candidates,rules);
          if (!candidates.some(row => row.key === pick.offer?.key)) return false;
          split = true;
        }
        active();
        if (split) return true;
      }
    } catch (error) {
      if (error instanceof ProviderFailure && error.retryable) return {retryInMs:providerDelay(error.retryAfterMs)};
      throw error;
    }
    if (!backups.length) return false;
    active();
    save(position,current.offer,current.review,"defer",backups);
    return true;
  }

  async function finish(reason?:string) {
    if (promotion) return promotion.stop(promotion.exhausted);
    if (packs && await packs.split()) return "done" as const;
    const miss = spec.miss(reason);
    if (miss.decision) run.repo.decision(acquisitionId,miss.decision);
    const message = history.capacityBlocked ? capacityStop : miss.message;
    if (miss.report) miss.report(message,history.capacityBlocked);
    else emit("blocked","blocked",message);
    const close = () => run.repo.finishAcquisition(acquisitionId);
    if (miss.step) await durableStep(ctx,miss.step,close);
    else close();
    return "done" as const;
  }

  async function select(plan:P, alternatives:Alternatives<P>) {
    if (promotion && !promotion.valid()) return promotion.stop(promotion.stale);
    const source = packs?.source(plan);
    if (packs && source) return history.excludes(source.offerKey,source.ref.nativeId) ? "retry" as const : packs.retained(plan,source);
    const position = spec.position(plan);
    const choice = await choose(position);
    if (choice === "retry") return choice;
    if (choice instanceof RejectedRelease) {
      if (choice.reason === "blocked" && spec.repair)
        emit(position+":nuked-selection","replacing","Confirmed defective release excluded; looking for another source");
      return choice;
    }
    const {offer,review} = choice;
    if (offer) {
      const rejection = spec.reject?.(review);
      if (!rejection) return spec.release(plan,offer,review,choice.restored);
      emit(position+":reject","retained",rejection);
      return new RejectedRelease("not-improved",offer.key,offer.infoHash ?? undefined);
    }
    if (packs && !promotion) {
      const available = await packs.available();
      if (available.length) {
        alternatives.insertRetained(...available.map(row => packs.reuse(row.source,row.skipFileIndexes)));
        return "retry" as const;
      }
      const prefix = prefixFor(position);
      const live = await durableStep(ctx,prefix+":pack-candidate-v2",packs.candidates);
      for (const row of live) {
        if (!packs.blocked(row.source) && (await packs.coverPack(prefix+":pack-coverage:"+row.id,row.source)).length === packs.count)
          return packs.sibling(plan,row,review.reason);
      }
      if ((!position && packs.scopedRetry) || position+1 < (discovery.end ?? 0)) return "retry" as const;
    }
    return finish(review.reason);
  }
  return {select,canReplace,discovery,readRanking,exhausted:() => finish()};
}

const movieReview = z.object({facts:videoFactsSchema,reason:z.string()});

export function movieSelection(run:MovieRun) {
  const {ctx,services,target,movie,settings,manual,initial,policy,current,emit} = run;
  const maximumBytes = settings.movies.maximumReleaseBytes;
  return videoSelection(run,{
    media:"movie",schema:movieReview,maximumBytes,
    rules:[ctx.repo.jobExecutionGeneration(run.job.id),run.configuration,target.revision,initial.currentVersionId,
      policy,maximumBytes,manual.manualOffer?.key,manual.feedOffers?.map(o => o.key)],
    discovery:{attempt:(position:number) => position},position:(attempt:number) => attempt,
    input:manual.manualOffer ? {kind:"fixed",offer:manual.manualOffer} :
      manual.feedOffers ? {kind:"feed",offers:manual.feedOffers} : {kind:"search"},
    repair:() => run.replacingNukedCurrent() ? initial.currentVersionId ?? target.active_version_id : null,
    query:(attempt,replacing) => ({
      search:() => services.search(movie),
      starting(source) {
        emit(`${attempt}:${replacing ? "backup" : "search"}`,source === "feed" ? "selecting" : "searching",
          source === "feed" ? "Considering releases received from indexer feeds" :
          manual.feedOffers ? "Searching for a replacement after a failed feed download" :
          attempt || replacing ? "Searching for another release; previous downloads are retained" : "Searching movie releases");
      },
      waiting(providers,wave) {
        emit(`${attempt}:waiting-indexers:${wave}`,"searching","Waiting for deferred indexers: "+providers.join(", "));
      },
      async review(offers,{allowDecisions,repair}) {
        emit(attempt+":select","selecting","Checking movie identity, cut and quality");
        const {offerKey,facts,reason,matchingOffers,alternatives} = await services.decider.select({
          movie,policy,offers,allowDecisions,current:repair === null ? current : null,
        });
        const offer = offers.find(row => row.key === offerKey);
        if (offerKey && !offer) throw new Error("Selection references an unknown release");
        return {offer:offer ?? null,review:{facts,reason},matchingOffers,alternatives};
      },
    }),
    decision({offer,review,matchingOffers}) {
      run.assertChoice();
      return {...manual,selection:{...review,offerKey:offer?.key ?? null,matchingOffers}};
    },
    reject({facts}) {
      const quality = evaluateVideoQuality(policy,facts);
      if (!acceptCandidate("release",{eligibility:quality.eligibility,improvesOrRepairs:() => run.improvesOrRepairs(facts)}))
        return quality.reasons.join("; ") || "Release does not improve the current version";
    },
    release:(attempt,offer,review,restored) => ({attempt,prefix:"movie:attempt:"+attempt,offer,selection:{...review,offerKey:offer.key},restored}),
    miss:reason => ({
      step:reason === undefined ? "movie:finish-exhausted" : "movie:finish-no-candidate",
      message:reason === undefined ? "Acquisition attempts exhausted; inspect releases or retry to search again" : current ? reason : "No matching release has been found yet. Watching incoming indexer releases automatically.",
      report:(message,blocked) => emit("blocked",current ? "retained" : blocked || reason === undefined ? "blocked" : "waiting",message),
    }),
  });
}

type LivePack = {id:number; evidence:string; jobs:number[]; source:TvSource};
type Episode = TvRun["episodes"][number];
type PackReview = {reason:string; matchingOffers?:ReleaseOffer[]};

function packEvidence(run:TvRun,single:(item:Episode) => Search<PackReview>) {
  const {repo,ctx,acquisition:{id},target,services,entry,episodes,snapshot,active,intake,history} = run;
  const {client} = services;
  const identity = (source:TvSource) => source.ref.clientId+":"+source.ref.nativeId;
  const tried = new Set(snapshot.reuseSources.map(row => identity(row.source)));
  const unused = (source:TvSource) => !tried.has(identity(source)) && !history.excludes(source.offerKey,source.ref.nativeId);
  const blocked = (source:TvSource) => ctx.repo.releaseHealth.isOfferBlocked({key:source.offerKey,infoHash:source.ref.nativeId});
  const livePacks = () => {
    const rows = repo.siblingPackEvidence(target.id,id).map(row => ({
      id:row.torrent_id,evidence:row.source_json,jobs:JSON.parse(row.job_ids_json) as number[],
    }));
    const statuses = ctx.repo.getJobStatuses(rows.flatMap(row => row.jobs));
    return rows.flatMap(row => {
      const jobs = row.jobs.filter(job => ["queued","running"].includes(statuses.get(job) ?? ""));
      return jobs.length ? [{...row,jobs}] : [];
    });
  };
  // A paused add may still be waiting for its writer to start it.
  const canWaitForPack = (seen:TorrentSnapshot) => !seen.complete && seen.state !== "seeding" &&
    !seen.seedOnly && !seen.integrityError && seen.errorKind !== "storage";
  const coverPack = (name:string,source:TvSource) => durableStep(ctx,name,async () => {
    active();
    try {
      const matches = await services.decider(entry).matchPack?.({entry,episodes,title:source.title,files:source.manifest.files});
      return [...new Set(matches)].filter(item => snapshot.episodeIds.includes(item));
    } catch { return []; }
  });
  return {
    count:episodes.length,single,missing:run.missing,splittable:!intake.stalledPacks,
    scopedRetry:!!intake.searchGroup && !intake.feedOffers?.length,
    blocked,livePacks,canWaitForPack,coverPack,stallDeadlineMs:services.timing?.stallMs ?? DOWNLOAD_STALL_MS,
    async available() {
      active();
      const retained = await reusableTvSources(ctx.repo,target.id,id,snapshot.episodeIds);
      const fresh = retained.sources.filter(row => unused(row.source));
      for (const row of fresh) tried.add(identity(row.source));
      return fresh;
    },
    async candidates() {
      active();
      const viable:LivePack[] = [];
      for (const row of livePacks()) {
        const parsed = tvSourceSchema.safeParse(JSON.parse(row.evidence));
        if (!parsed.success) continue;
        const source = parsed.data;
        if (source.ref.clientId !== client.id || blocked(source) || !unused(source)) continue;
        active();
        try {
          const seen = await client.inspect(source.ref);
          assertDownloadObservation(seen,source.ref,source.location);
          if (seen.sizeBytes === source.manifest.size && !seen.integrityError && !seen.seedOnly &&
              (completeTvSource(source,seen) || canWaitForPack(seen))) viable.push({...row,source});
        } catch (error) {
          if (!(error instanceof TorrentNotFoundError)) throw error;
        }
      }
      return viable;
    },
    async split() {
      const committed = await durableStep(ctx,"tv:split-stalled-pack",() => ctx.repo.transaction(() => {
        active();
        const prior = repo.acquisition(id);
        // The application transaction can precede the workflow receipt.
        if (prior?.finished_at) return Boolean(JSON.parse(prior.decision_json ?? "{}").splitStalledPack);
        const missing = new Set(run.missing().map(item => item.id));
        const split = history.splitAfterStall(intake.stalledPacks ? "already-split" : "splittable",snapshot.episodeIds,missing);
        if (!split) return false;
        repo.decision(id,{...intake,splitStalledPack:true});
        repo.finishAcquisition(id);
        for (const group of split.groups) run.recover(group,split.stalled);
        repo.event(target.id,id,"tv-acquisition:"+id+":pack-fallback","replacing",
          "Pack downloads stalled; searching for the remaining episodes in smaller groups");
        return true;
      }));
      if (committed) ctx.onAcquisitionChange?.();
      return committed;
    },
  };
}

type LocalPack = {kind:"reuse";plan:Attempt;reusable:TvSource} |
  {kind:"sibling";plan:Attempt;source:TvSource;downloadId:number;evidence:string;jobs:number[];reason:string};

export function tvSelection(run:TvRun) {
  const {ctx,entry,episodes,policy,history,settings,promotion,intake,sharedSearch,services,snapshot,packProbes} = run;
  const maximumBytes = settings.tv.maximumReleaseBytes;
  const review = (wanted:Episode[]):Search<PackReview>["review"] => async (offers,{limited,allowDecisions,discovered}) => {
    const facts = {entry,episodes:wanted,policy,offers,excludedHashes:history.excludedTransfers,maximumReleaseBytes:maximumBytes ?? undefined};
    if (!promotion) {
      const result = await services.decider(entry,limited ? "feed-only" : undefined).select({
        ...facts,allowDecisions,discovered,excludedOfferKeys:history.excludedOfferKeys,
      });
      return {...result,review:{reason:result.reason}};
    }
    // Feed order owns promotion. Semantic review can only supply private copy evidence.
    const offer = offers[0] ?? null;
    const pick = {offer,review:{reason:"Checking season pack from the release inbox"}};
    if (offer && offers.length > 1) {
      try {
        const result = await services.decider(entry,"feed-only").select({...facts,allowDecisions:false});
        if (result.offer && result.matchingOffers?.length) {
          const keys = new Set([result.offer,...result.matchingOffers].map(row => row.key));
          if (keys.has(offer.key)) return {...pick,matchingOffers:offers.filter(row => row.key !== offer.key && keys.has(row.key))};
        }
      } catch (error) {
        if (isExecutionInterruption(error)) throw error;
      }
    }
    return pick;
  };
  const evidence = packEvidence(run,item => ({search:() => sharedSearch("stall",true,[item]),review:review([item])}));
  let next = 0;
  const reuse = (source:TvSource,skipFileIndexes:number[]):Attempt =>
    ({source,skipFileIndexes,attempt:next,prefix:"tv:reuse:"+next++});
  const choices = videoSelection(run,{
    media:"tv",maximumBytes,
    schema:z.object({reason:z.string(),matchingOffers:releaseOfferSchema.array().optional()}),
    rules:[ctx.repo.jobExecutionGeneration(run.job.id),run.expected,snapshot.episodeIds,policy,promotion?.fingerprint,intake.feedOffers?.map(o => o.key)],
    input:intake.feedOffers?.length ? {kind:promotion ? "feed-only" : "feed",offers:intake.feedOffers} : {kind:"search"},
    discovery:{
      retained:snapshot.reuseSources.map(row => reuse(row.source,row.skipFileIndexes)),
      attempt:(attempt):Attempt => ({source:null,skipFileIndexes:[],attempt,prefix:"tv:attempt:"+attempt}),
      end:packProbes.length || undefined,
    },
    position:(plan:Attempt) => plan.attempt,
    packs:{
      ...evidence,reuse,source:plan => plan.source,
      retained:(plan,reusable):LocalPack => ({kind:"reuse",plan,reusable}),
      sibling:(plan,{id,source,evidence,jobs},reason):LocalPack => ({kind:"sibling",plan,source,downloadId:id,evidence,jobs,reason}),
    },
    promotion:promotion ? {
      valid:run.promotionScope,stop:run.stopPromotion,defer:(review,matchingOffers) => ({...review,matchingOffers}),
      stale:"TV season pack is no longer opted in or in scope; existing episodes retained",
      exhausted:"No complete non-regressing TV season pack found in this feed batch",
    } : undefined,
    query:(attempt,replacing) => ({
      starting:() => run.emit(attempt+":searching","searching","Searching releases for "+entry.title),
      search:wave => sharedSearch(wave ? attempt+":retry:"+(wave-1) : attempt+":initial",
        replacing || attempt > 0,packProbes[attempt] ? [packProbes[attempt]] : episodes),
      review:review(episodes),
    }),
    decision({offer,review},rankingId) {
      if (promotion && rankingId) intake.promotionRankingId = rankingId;
      return {...intake,selection:{title:offer?.title ?? null,provider:offer?.provider ?? null,reason:review.reason}};
    },
    release:(plan,offer,{reason},restored) => ({kind:"new" as const,plan,offer,reason,restored}),
    miss:reason => ({
      message:reason ?? "TV acquisition alternatives exhausted; current episodes and completed torrent data retained",
      decision:reason === undefined ? undefined : {...intake,selection:{title:null,reason},blockedCode:history.capacityBlocked ? "stopped" : "no-match"},
    }),
  });
  const {coverPack,canWaitForPack,livePacks,stallDeadlineMs} = evidence;
  return {...choices,coverPack,canWaitForPack,livePacks,stallDeadlineMs};
}
