import { candidatePolicy, discover, inventory, savedChoice, rankedGroups, replacementAvailable, searchSources, type Discovery, type SearchInput } from "@podible/engine/choices";
import type { MovieRun } from "../movies/acquisition-input";
import type { TvRun } from "../tv/acquisition-input";
import { acceptCandidate } from "@podible/engine/rules";
import { evaluateVideoQuality, videoFactsSchema } from "@podible/video/quality";
import { completeTvSource, reusableTvSources, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { assertDownloadObservation, DOWNLOAD_STALL_MS } from "../media/download-lifecycle";
import { TorrentNotFoundError, type TorrentSnapshot } from "../media/torrent-client";
import { capacityStop } from "../media/download-capacity";
import { isExecutionInterruption } from "../runtime/execution-control";
import { RejectedRelease, type Alternatives, type Approval } from "@podible/engine/acquisition";
import { z } from "zod";
import { refreshFeedOffer, refreshFeedOffers } from "../media/feed-offers";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import type { ReleaseSearch } from "../media/offers";
import { providerStep, waitForIndexers } from "./provider-step";
import { rememberSelectedCopies } from "../media/selected-copies";
import { rankings } from "../media/ranking";
import { admission, selectionCheckpoint } from "./selection";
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
  miss(reason?:string):{message:string; decision?:object; report?(message:string,blocked:boolean):void};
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
  function readRanking(key: string, id: string, position?: number) {
    const saved = plans.read(repo.rankings, id, owner, position === undefined ? undefined : {baseline:checkpoint.baseline,position});
    if (saved.current.offer.key !== key)
      throw new Error("Mismatched selection checkpoint");
    return { ...saved.current, alternatives: saved.remaining, rankingId: id };
  }
  function save(position:number, offer:ReleaseOffer, review:T, copies:ReleaseOffer[] | "defer", alternatives:Alternative<T>[] = []) {
    const attempts = rankedGroups([{offer,review},...alternatives],
      ({offer}) => [{key:offer.key,hash:offer.infoHash}],position);
    if (copies !== "defer") rememberSelectedCopies(repo, scope, acquisitionId, offer, copies);
    return plans.save(repo.rankings,{acquisitionId:owner,baseline:checkpoint.baseline,first:position,
      position,attempts,context:null});
  }
  const fixed = input.kind === "fixed";
  const {reason,eligible} = candidatePolicy(history,admission(repo).blocked,fixed ? undefined : maximumBytes ?? undefined);
  async function choose(position:number, cursor:Alternatives<P>["cursor"]) {
    const sources = searchSources(input,history,eligible);
    const saved = savedChoice<ReleaseOffer,Alternative<T>>(input,sources,cursor,position,readRanking,reason);
    if (saved) {
      const {selected:{offer,review},failure,existing,remaining} = saved;
      if (failure === "excluded") return "retry" as const;
      if (failure) return new RejectedRelease(failure,offer.key,offer.infoHash ?? undefined);
      const approval:Approval = existing ? {existing} :
        {checkpoint,position,pin:() => save(position,offer,review,[],remaining)};
      return {offer:refreshFeedOffer(repo,scope.media,offer),review,restored:true,approval};
    }
    const options = spec.query(position,false);
    for (const [index,source] of sources.entries()) {
      active();
      options.starting?.(source.kind);
      const choice = await discover({
        search: wave => providerStep<ReleaseSearch>(ctx,async () =>
          source.kind === "search" ? options.search(wave) : {offers:source.offers,warnings:[]}),
        async review(batch,wave) {
          const pool = inventory(refreshFeedOffers(repo,scope.media,batch.offers),eligible);
          const repair = spec.repair?.() ?? null;
          active();
          const picked = await options.review(pool.offers,{
            discovered:source.kind === "search" ? pool.discovered : undefined,
            limited:source.kind !== "search",repair,
            allowDecisions:position === 0 && !wave && input.kind === "search" && repair === null &&
              pool.offers.length === batch.offers.length && !batch.deferred?.length && !batch.warnings.length,
          });
          const {offer,review,matchingOffers:copies,alternatives} = pool.resolve(picked,input.kind === "fixed" ? input.offer : undefined);
          if (offer && history.excludes(offer.key,offer.infoHash)) throw new Error("Selection repeated a retained failed release");
          const result = {offer,review,matchingOffers:copies,deferred:picked.deferred};
          const persist = () => {
            active();
            const id = !offer ? undefined : promotion
              ? save(position,offer,promotion.defer(review,copies),"defer")
              : save(position,offer,review,copies,alternatives);
            run.repo.decision(acquisitionId,{...spec.decision(result,id),attempt:position});
            return id;
          };
          if (!offer) repo.transaction(persist);
          const invalidated = !result.offer && repair === null && spec.repair?.() != null;
          return {result:{...result,approval:{checkpoint,position,pin:persist}},picked:!!result.offer,invalidated,deferred:result.deferred};
        },
        async wait(deferred,wave) {
          active();
          options.waiting?.(deferred.map(row => row.provider),wave);
          await waitForIndexers(ctx,deferred,wave);
        },
      });
      if (choice.offer || index === sources.length-1) return {...choice,restored:false};
    }
    throw new Error("Missing search scope");
  }
  // A stalled choice still owns its download. Do not advance the cursor,
  // consume a position or quiesce the client just to find out what else exists.
  async function canReplace(plan:P, hash:string) {
    const position = spec.position(plan);
    const cursor = checkpoint.cursor();
    if (cursor.kind !== "resume" || cursor.position !== position) return false;
    const current = readRanking(cursor.choice.key,cursor.choice.rankingId,position);
    const member = (offer:ReleaseOffer) => ({key:offer.key,hash:offer.infoHash,url:offer.url});
    const rules = {allowDecisions:false,limited:false,repair:null};
    async function probe<U>(query:Search<U>, distinct:(part:ReturnType<typeof member>)=>boolean) {
      query.starting?.("search");
      const batch = await query.search(0);
      active();
      const pool = inventory(refreshFeedOffers(repo,scope.media,batch.offers),o => distinct(member(o)) && eligible(o));
      const pick = pool.offers.length ? await query.review(pool.offers,{
        ...rules,repair:spec.repair?.() ?? null,discovered:pool.discovered,
      }) : null;
      active();
      const resolved = pick && pool.resolve(pick);
      const choices = resolved?.offer ? [{offer:resolved.offer,review:resolved.review},...resolved.alternatives] : [];
      return {choices,retryInMs:nextProviderDelay([...(batch.deferred ?? []),...(pick?.deferred ?? [])]) ?? undefined};
    }
    try {
      return await replacementAvailable<Alternative<T>,Episode>({
        allowed:input.kind !== "fixed" && input.kind !== "feed-only",
        position,end:discovery.end,current:[{...member(current.offer),hash}],
        remaining:current.alternatives,members:row => [member(row.offer)],
        eligible:row => eligible(row.offer) && !spec.reject?.(row.review),
        search:distinct => probe(spec.query(position,true),distinct),
        coverage:packs && packs.count > 1 ? {
          missing:packs.missing(),
          async covers({offer},item) {
            const result = await packs.single(item).review([offer],rules);
            active();
            return result.offer?.key === offer.key;
          },
          separately:!packs.splittable ? undefined : async (item,distinct) => {
            const {choices,retryInMs} = await probe(packs.single(item),distinct);
            return choices.some(row => eligible(row.offer)) || (retryInMs ? {retryInMs} : false);
          },
        } : undefined,
        retain(backups) {
          active();
          repo.transaction(() => {
            const rankingId = save(position,current.offer,current.review,"defer",backups);
            checkpoint.save({position,key:current.offer.key,rankingId});
          });
        },
      });
    } catch (error) {
      if (error instanceof ProviderFailure && error.retryable) return {retryInMs:providerDelay(error.retryAfterMs)};
      throw error;
    }
  }

  async function finish(reason?:string) {
    if (promotion) return promotion.stop(promotion.exhausted);
    if (packs && await packs.split()) return "done" as const;
    const miss = spec.miss(reason);
    if (miss.decision) run.repo.decision(acquisitionId,miss.decision);
    const message = history.capacityBlocked ? capacityStop : miss.message;
    if (miss.report) miss.report(message,history.capacityBlocked);
    else emit("blocked","blocked",message);
    active();
    run.repo.finishAcquisition(acquisitionId);
    return "done" as const;
  }

  async function select(plan:P, alternatives:Alternatives<P>) {
    if (promotion && !promotion.valid()) return promotion.stop(promotion.stale);
    const source = packs?.source(plan);
    if (packs && source) return history.excludes(source.offerKey,source.ref.nativeId) ? "retry" as const :
      {release:packs.retained(plan,source),approval:{retained:true} as const,parts:[{key:source.offerKey,infoHash:source.ref.nativeId}]};
    const position = spec.position(plan);
    const choice = await choose(position,alternatives.cursor);
    if (choice === "retry") return choice;
    if (choice instanceof RejectedRelease) {
      if (choice.reason === "blocked" && spec.repair)
        emit(position+":nuked-selection","replacing","Confirmed defective release excluded; looking for another source");
      return choice;
    }
    const {offer,review} = choice;
    if (offer) {
      const rejection = spec.reject?.(review);
      if (!rejection) return {release:spec.release(plan,offer,review,choice.restored),parts:[offer],approval:choice.approval};
      emit(position+":reject","retained",rejection);
      return new RejectedRelease("not-improved",offer.key,offer.infoHash ?? undefined);
    }
    if (packs && !promotion) {
      const available = await packs.available();
      if (available.length) {
        alternatives.insertRetained(...available.map(row => packs.reuse(row.source,row.skipFileIndexes)));
        return "retry" as const;
      }
      const live = await packs.candidates();
      for (const row of live) {
        if (!packs.blocked(row.source) && (await packs.coverPack(row.source)).length === packs.count)
          return {release:packs.sibling(plan,row,review.reason),
            approval:{retained:true} as const,parts:[{key:row.source.offerKey,infoHash:row.source.ref.nativeId}]};
      }
      if ((!position && packs.scopedRetry) || position+1 < (discovery.end ?? 0)) return "retry" as const;
    }
    return finish(review.reason);
  }
  return {select,canReplace,discovery:{...discovery,resume:checkpoint.cursor},readRanking,exhausted:() => finish()};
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
  async function coverPack(source:TvSource) {
    active();
    try {
      const matches = await services.decider(entry).matchPack?.({entry,episodes,title:source.title,files:source.manifest.files});
      return [...new Set(matches)].filter(item => snapshot.episodeIds.includes(item));
    } catch { return []; }
  }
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
      const committed = ctx.repo.transaction(() => {
        active();
        const prior = repo.acquisition(id);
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
      });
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
