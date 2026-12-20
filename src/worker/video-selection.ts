import { rankReviewed, searchSources, type Discovery, type Member, type SearchInput } from "@podible/engine/choices";
import { createHash } from "node:crypto";
import type { MovieRun, TvRun } from "./video-attempt";
import { acceptCandidate } from "@podible/engine/rules";
import { videoFactsSchema } from "@podible/video/quality";
import { completeTvSource, reusableTvSources, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { assertDownloadObservation, DOWNLOAD_STALL_MS } from "../media/download-lifecycle";
import { TorrentNotFoundError, type TorrentSnapshot } from "../media/torrent-client";
import { capacityStop } from "../media/download-capacity";
import { isExecutionInterruption } from "../runtime/execution-control";
import { NoMatch, reviewedPage, RejectedRelease, type Terminal } from "@podible/engine/acquisition";
import { z } from "zod";
import { refreshFeedOffer, refreshFeedOffers } from "../media/feed-offers";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import type { ReleaseSearch } from "../media/offers";
import { rememberSelectedCopies } from "../media/selected-copies";
import { nextProviderDelay } from "@podible/application/providers";
import { rankings } from "../media/ranking";
import { probeReplacement, searchRanked, selectionCheckpoint, sourceMember, sourcePolicy } from "./selection";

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
  titleWide?:boolean;
  search(wave:number):Promise<ReleaseSearch>;
  review(offers:ReleaseOffer[], options:ReviewRules):Promise<Picked<T>>;
  starting?(source:SearchInput<ReleaseOffer>["kind"]):void;
  waiting?(providers:string[],wave:number):void;
};

function videoEvidence<P,T extends {reason:string},R,Local=never>(run: MovieRun | TvRun, spec:{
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
  fixedMiss?():void;
  miss(reason?:string):{message:string; decision?:object; report?(message:string,blocked:boolean):void};
  promotion?:{readonly retained?:string; valid():unknown; stale:string; exhausted:string; defer(review:T,copies:ReleaseOffer[]):T};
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
  const checkpoint = selectionCheckpoint(history,[scope,acquisitionId,rules]);
  const owner = scope.media + ":" + acquisitionId;
  const entry = z.strictObject({offer:releaseOfferSchema,review:schema});
  const plans = rankings(entry,releaseOfferSchema.array().max(50).nullable(), ({offer}) => [sourceMember(offer)]);
  const readRanking = (key:string,id:string) => plans.read(repo.rankings,id,owner,{member:{key}}).current;
  const reserve = plans.reserve(repo.rankings,owner,checkpoint);
  const fixed = input.kind === "fixed";
  const {reason,eligible,review:reviewSources} = sourcePolicy(repo,history,active,fixed ? undefined : maximumBytes);
  const sources = () => searchSources(input,history,eligible);
  function reviewBatch<U>(query:Search<U>, position:number, distinct?:(member:Member)=>boolean) {
    return (offers:ReleaseOffer[],complete:boolean,limited:boolean) => {
      const repair = spec.repair?.() ?? null;
      return reviewSources(refreshFeedOffers(repo,scope.media,offers),{
        position,distinct,complete:complete && input.kind === "search" && repair === null,
      },async (pool,allowDecisions) => {
        if (distinct && !pool.offers.length) return {selections:[],pick:undefined};
        const picked = await query.review(pool.offers,{
          discovered:limited ? undefined : pool.discovered,limited,repair,allowDecisions,
        });
        const resolved = pool.resolve(picked,fixed ? input.offer : undefined);
        const {offer,review,alternatives} = resolved;
        const proposed = offer ? [{offer,review},...alternatives] : [];
        const releases = proposed.map(({offer:{key:id,provider,seeders,sizeBytes,infoHash},review})=>({
          id,provider,externalId:id,seeders,sizeBytes,infoHash,
          facts:spec.media === "movie" ? movieReview.parse(review).facts : undefined,
        }));
        const selections = rankReviewed(proposed,releases.map(row=>[row]),
          offers=>run.subject.rank(offers,{policy:run.policy,releases,maximumBytes:fixed ? undefined : maximumBytes}));
        const [top,...remaining] = selections;
        if (top && history.excludes(top.offer.key,top.offer.infoHash)) throw Error("Selection repeated a retained failed release");
        const pick = {...resolved,offer:top?.offer ?? null,review:top?.review ?? review,alternatives:remaining,
          matchingOffers:top?.offer === offer ? resolved.matchingOffers : []};
        return {pick,selections,deferred:picked.deferred,
          invalidated:!distinct && !top && repair === null && spec.repair?.() != null};
      });
    };
  }
  function search<U>(query:Search<U>, position:number, distinct?:(member:Member)=>boolean,
    plan?:ReturnType<typeof sources>) {
    active();
    return searchRanked(ctx,{sources:plan, probe:!!distinct, ...query, review:reviewBatch(query,position,distinct)});
  }

  const includes = (source:ReturnType<typeof sources>[number],offer:ReleaseOffer) =>
    source.kind === "search" || source.offers.some(row => row.key === offer.key);
  type Row = Alternative<T> & {pick?:Picked<T> & {unreviewed:ReleaseOffer[]}};
  const ranked = reviewedPage<Row,P,R|Local,Episode>({
    discovery,position:spec.position,checkpoint,probe:probeReplacement,fixed:fixed || input.kind === "feed-only",
    members:plans.members,eligible:row => eligible(row.offer) && !spec.reject?.(row.review),
    accept:({offer}) => eligible(offer) && includes(sources()[0]!,offer),
    restore() {
      const page = plans.restore(repo.rankings,owner,history,()=>checkpoint.cursor());
      const {current,position,context:saved} = page;
      const reviewSaved = saved?.length ? async (distinct:(member:Member)=>boolean) => {
        const review = reviewBatch(spec.query(position,true),position,distinct);
        const result = await review(saved,false,true);
        return {choices:result.selections,retryInMs:nextProviderDelay(result.deferred ?? []) ?? undefined};
      } : undefined;
      return {...page,rankingId:page.cursor.choice.rankingId,reviewSaved,retain(backups) {
        active();
        return reserve(position,plans.rank([current,...backups],position),null);
      }};
    },
    local(plan) {
      if (promotion && !promotion.valid()) return new NoMatch(promotion.stale);
      const source = packs?.source(plan);
      if (packs && source) return history.excludes(source.offerKey,source.ref.nativeId) ? "retry" :
        {release:packs.retained(plan,source),approval:{retained:true},parts:[{key:source.offerKey,infoHash:source.ref.nativeId}]};
    },
    async search(first,distinct) {
      const position = distinct ? first-1 : first;
      const query = spec.query(position,!!distinct);
      const {pick,selections:choices,retryInMs} = await search(query,position,distinct,distinct ? undefined : sources());
      if (distinct) return {choices,retryInMs};
      if (!pick) throw Error("Missing source review");
      if (!pick.offer) {
        if (!packs) repo.transaction(() => run.repo.decision(acquisitionId,{...spec.decision(pick),attempt:position}));
        return {choices,miss:new NoMatch(pick.review.reason)};
      }
      const unreviewed = query.titleWide && input.kind === "search" ? pick.unreviewed : [];
      return {choices:[{...choices[0]!,pick:{...pick,unreviewed}},...choices.slice(1)]};
    },
    async assess(choice,plan,origin,remaining) {
      const restored = origin !== "fresh";
      if (promotion && !promotion.valid()) return new NoMatch(promotion.stale);
      const position = spec.position(plan), pick = choice.pick;
      const {review} = choice;
      const offer = restored ? refreshFeedOffer(repo,scope.media,choice.offer) : choice.offer;
      const failure = restored && (reason(offer) ?? (!sources().some(s=>includes(s,offer)) ? "coverage" : undefined));
      if (failure === "excluded") return "retry" as const;
      if (failure === "blocked" && spec.repair)
        emit(position+":nuked-selection","replacing","Confirmed defective release excluded; looking for another source");
      if (failure) return new RejectedRelease(failure,offer.key,offer.infoHash ?? undefined);
      const rejection = spec.reject?.(review);
      if (rejection) {
        emit(position+":reject","retained",rejection);
        return new RejectedRelease("not-improved",offer.key,offer.infoHash ?? undefined);
      }
      return {release:spec.release(plan,offer,review,restored),parts:[offer],pin() {
        active();
        const copies = pick?.matchingOffers ?? [];
        if (!promotion) rememberSelectedCopies(repo,scope,acquisitionId,offer,copies);
        const attempts = promotion ? [{offer,review:promotion.defer(review,copies)}] : [{offer,review},...remaining];
        const {rankingId:id} = reserve(position,plans.rank(attempts,position),pick?.unreviewed.length ? pick.unreviewed : null);
        if (pick) run.repo.decision(acquisitionId,{...spec.decision(pick,id),attempt:position});
        return id;
      }};
    },
    coverage:position => packs && packs.count > 1 ? {
      missing:packs.missing(),
      async covers({offer},item) {
        const result = await packs.single(item).review([offer],{allowDecisions:false,limited:false,repair:null});
        active();
        return result.offer?.key === offer.key;
      },
      separately:!packs.splittable ? undefined : async (item,distinct) => {
        const {selections:choices,retryInMs} = await search(packs.single(item),position,distinct);
        return choices.some(row => eligible(row.offer)) || (retryInMs ? {retryInMs} : false);
      },
    } : undefined,
  });

  const terminal:Terminal = {
    transaction:write=>repo.transaction(write),
    closed:()=>!!run.repo.acquisition(acquisitionId)?.finished_at,
    continuation:promotion ? undefined : packs?.group,
    facts:()=>({held:!!promotion?.retained}),
    record(result,reason) {
      if (result === "fulfilled") return;
      if (result === "continued") return packs!.record();
      if (result === "fixed") return spec.fixedMiss?.();
      if (promotion) return emit("promotion-retained","retained",promotion.retained ?? (reason === promotion.stale ? reason : promotion.exhausted));
      const miss = spec.miss(reason);
      if (miss.decision) run.repo.decision(acquisitionId,miss.decision);
      const message = history.capacityBlocked ? capacityStop : miss.message;
      if (miss.report) miss.report(message,history.capacityBlocked);
      else emit("blocked","blocked",message);
    },
    close(result) { if (result !== "fulfilled") run.repo.finishAcquisition(acquisitionId); },
  };

  const fallback = packs && !promotion ? {
    scoped:packs.scopedRetry,
    retained:async () => (await packs.available()).map(row => packs.reuse(row.source,row.skipFileIndexes)),
    async *nearby(plan:P,reason:string) {
      for await (const row of packs.candidates()) {
        if (packs.blocked(row.source)) continue;
        const covered = await packs.coverPack(row.source);
        yield {covered:covered.map(packs.episodeKey),proposal:{
          release:packs.sibling(plan,row,reason),approval:{retained:true} as const,
          parts:[{key:row.source.offerKey,infoHash:row.source.ref.nativeId}],
        }};
      }
    },
  } : undefined;
  return {...ranked,fallback,terminal,canReplace:(plan:P,hash:string) => ranked.canReplace(spec.position(plan),[{hash}]),readRanking};
}

const movieReview = z.object({facts:videoFactsSchema,reason:z.string()});

export function movieSelection(run:MovieRun) {
  const {ctx,services,target,movie,settings,manual,initial,policy,current,emit} = run;
  const maximumBytes = settings.movies.maximumReleaseBytes;
  return videoEvidence(run,{
    media:"movie",schema:movieReview,maximumBytes,
    rules:[ctx.repo.jobExecutionGeneration(run.job.id),run.configuration,target.revision,initial.currentVersionId,
      policy,maximumBytes,manual.manualOffer?.key,manual.feedOffers?.map(o => o.key)],
    discovery:{attempt:(position:number) => position},position:(attempt:number) => attempt,
    input:manual.manualOffer ? {kind:"fixed",offer:manual.manualOffer} :
      manual.feedOffers ? {kind:"feed",offers:manual.feedOffers} : {kind:"search"},
    repair:() => run.replacingNukedCurrent() ? initial.currentVersionId ?? target.active_version_id : null,
    query:(attempt,replacing) => ({
      titleWide:true,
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
      const quality = run.subject.assess(run.subject.items[0]!,[],{phase:"release"},{policy,facts,current,confirmedDefect:run.replacingNukedCurrent()});
      if (!acceptCandidate("release",{eligibility:quality.eligibility,improvesOrRepairs:() => quality.improvesOrRepairs}))
        return quality.reasons.join("; ") || "Release does not improve the current version";
    },
    release:(attempt,offer,review,restored) => ({attempt,prefix:"movie:attempt:"+attempt,offer,selection:{...review,offerKey:offer.key},restored}),
    fixedMiss:()=>emit("manual-rejected",current ? "retained" : "blocked",
      "The selected release couldn't be used. Choose another release to try again."),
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
    } catch (error) {
      if (isExecutionInterruption(error)) throw error;
      return [];
    }
  }
  return {
    count:episodes.length,episodeKey:run.episodeKey,single,missing:run.missing,splittable:!intake.stalledPacks,
    scopedRetry:!!intake.searchGroup && !intake.feedOffers?.length,
    blocked,livePacks,canWaitForPack,coverPack,stallDeadlineMs:services.timing?.stallMs ?? DOWNLOAD_STALL_MS,
    async available() {
      active();
      const retained = await reusableTvSources(ctx.repo,target.id,id,snapshot.episodeIds);
      const fresh = retained.sources.filter(row => unused(row.source));
      for (const row of fresh) tried.add(identity(row.source));
      return fresh;
    },
    async *candidates() {
      active();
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
              (completeTvSource(source,seen) || canWaitForPack(seen))) yield {...row,source};
        } catch (error) {
          if (!(error instanceof TorrentNotFoundError)) throw error;
        }
      }
    },
    group:intake.stalledPacks ? undefined : {
      items:snapshot.episodeIds.map(String),split:{history,missing:()=>new Set(run.missing().map(item=>String(item.id)))},
      enqueue:(ids:readonly string[],excluded:{key:string;hash:string}[])=>run.recover(ids.map(Number),excluded),
    },
    record() {
      repo.decision(id,{...intake,splitStalledPack:true});
      run.emit("pack-fallback","replacing","Pack downloads stalled; searching for the remaining episodes in smaller groups");
    },
  };
}

type LocalPack = {kind:"reuse";plan:Attempt;reusable:TvSource} |
  {kind:"sibling";plan:Attempt;source:TvSource;downloadId:number;evidence:string;jobs:number[];reason:string};

export function tvSelection(run:TvRun) {
  const {ctx,entry,episodes,policy,history,settings,promotion,intake,services,snapshot,packProbes} = run;
  const sharedSearch = async (wave: string, scoped = false, queryEpisodes = episodes) => {
    const key=intake.searchGroup && !scoped ? `tv-search:${intake.searchGroup}:${wave}` : null;
    const fingerprint=createHash("sha256").update(JSON.stringify([ctx.getSettings(),entry.key,entry.title])).digest("hex");
    const saved=key ? ctx.repo.getJsonState<{fingerprint:string;capturedAt:number;value:Awaited<ReturnType<typeof services["search"]>>}>(key) : null;
    if(saved?.fingerprint===fingerprint && !saved.value.deferred?.length &&
        Date.now()-saved.capturedAt>=0 && Date.now()-saved.capturedAt<30*60_000) return saved.value;
    const value=await services.search(entry, undefined, key ? undefined : queryEpisodes);
    run.active();
    if(key && !value.deferred?.length) ctx.repo.setJsonState(key,{fingerprint,capturedAt:Date.now(),value});
    return value;
  };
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
  const choices = videoEvidence(run,{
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
      get retained() { return run.retained; },
      valid:run.promotionScope,defer:(review,matchingOffers) => ({...review,matchingOffers}),
      stale:"TV season pack is no longer opted in or in scope; existing episodes retained",
      exhausted:"No complete non-regressing TV season pack found in this feed batch",
    } : undefined,
    query:(attempt,replacing) => ({
      // Only the shared title wave is reusable inventory. Episode queries
      // carry their reviewed groups, not raw hits from a prior missing set.
      titleWide:!!intake.searchGroup && !replacing && attempt === 0,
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
