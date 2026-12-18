import { discover, rankedChoices, searchPositions, searchSources, type CandidateHistory, type SearchInput } from "@podible/engine/choices";
import { RejectedRelease } from "@podible/engine/acquisition";
import { z } from "zod";
import { refreshFeedOffer, refreshFeedOffers } from "../media/feed-offers";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import type { ReleaseSearch } from "../media/offers";
import { durableStep, type WorkerContext } from "./context";
import { providerStep, waitForIndexers } from "./provider-step";
import { readSelection, rememberSelectedCopies } from "../media/selected-copies";
import type { BooksRepo } from "../repo";
import { rankings } from "../media/ranking";
import { selectionCheckpoint } from "./selection";
import { ProviderFailure } from "../media/provider-failure";
import { nextProviderDelay, providerDelay } from "../media/indexer-errors";

export type Alternative<T> = { offer:ReleaseOffer; review:T };

type Picked<T> = {
  offer:ReleaseOffer | null;
  review:T;
  matchingOffers?:ReleaseOffer[];
  alternatives?:Alternative<T>[];
  deferred?:ReleaseSearch["deferred"];
};

type Search<T> = {
  ctx: WorkerContext;
  prefix: string;
  position: number;
  input: SearchInput<ReleaseOffer>;
  maximumBytes?: number | null;
  active():void;
  search(wave:number):Promise<ReleaseSearch>;
  review(offers:ReleaseOffer[], options:{allowDecisions:boolean; limited:boolean; repair:number|null; discovered?(offers:ReleaseOffer[]):void}):Promise<Picked<T>>;
  record(result:Picked<T>,rankingId?:string):void;
  starting?(source:SearchInput<ReleaseOffer>["kind"]):void;
  waiting?(providers:string[],wave:number):void;
  repair?():number|null;
  deferCopies?(review:T,copies:ReleaseOffer[]):T;
};

export function reviewedSelection<T extends object>(repo: BooksRepo, history: CandidateHistory, scope: {
  media: "movie" | "tv"; targetId: number;
}, acquisitionId: number, rules: unknown, schema: z.ZodType<T>) {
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
  function restoreChoice(position: number, eligible: (offer:ReleaseOffer) => boolean) {
      let saved = checkpoint.restoreChoice(position,load);
      if (!saved && position > 0) {
        const previous = checkpoint.restoreChoice(position,load,true);
        if (!previous || previous === "skip") return;
        const [next,...rest] = (previous.alternatives ?? []).filter(({offer}) =>
          !history.excludes(offer.key,offer.infoHash) && !repo.releaseHealth.isOfferBlocked(offer) && eligible(offer));
        if (!next) return;
        save(position,next.offer,next.review,[],rest);
        saved = next;
      }
      if (!saved || saved === "skip") return saved;
      if (history.excludes(saved.offer.key, saved.offer.infoHash)) return "skip" as const;
      return { offer: refreshFeedOffer(repo, scope.media, saved.offer), review: saved.review };
  }

  async function choose(options:Search<T>) {
    const {ctx,position,prefix,input,active} = options;
    const withinLimit = (offer:ReleaseOffer) => (offer.sizeBytes ?? 0) <= (options.maximumBytes ?? Infinity);
    const fixed = input.kind === "fixed";
    const eligible = (offer:ReleaseOffer) => !history.excludes(offer.key,offer.infoHash) &&
      !repo.releaseHealth.isOfferBlocked(offer) && (fixed || withinLimit(offer));
    const sources = searchSources(input,history,eligible);
    const inScope = (offer:ReleaseOffer) => input.kind === "search" ||
      (input.kind === "fixed" ? input.offer.key === offer.key : input.offers.some(o => o.key === offer.key));
    // Older rankings can include researched backups from outside the feed.
    // A saved alternative must pass the same scope check as a fresh choice.
    const saved = restoreChoice(position,offer => !fixed && input.kind !== "feed-only" && withinLimit(offer) &&
      (inScope(offer) || sources[0]?.kind === "search"));
    if (saved === "skip") return "retry" as const;
    if (saved) {
      if (!inScope(saved.offer) && !sources.some(source => source.kind === "search"))
        return new RejectedRelease("coverage",saved.offer.key,saved.offer.infoHash ?? undefined);
      if (repo.releaseHealth.isOfferBlocked(saved.offer))
        return new RejectedRelease("blocked",saved.offer.key,saved.offer.infoHash ?? undefined);
      if (!fixed && !withinLimit(saved.offer))
        return new RejectedRelease("oversize",saved.offer.key,saved.offer.infoHash ?? undefined);
      return {...saved,restored:true};
    }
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
          const repair = options.repair?.() ?? null;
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
            const alternatives = fixed || options.deferCopies ? [] :
              (picked.alternatives ?? []).flatMap(alt => optional(alt.offer).map(offer => ({...alt,offer})));
            const selection = {offer,review,matchingOffers:copies,deferred:picked.deferred};
            repo.transaction(() => {
              active();
              let id:string|undefined;
              if (offer) {
                id = options.deferCopies
                  ? save(position,offer,options.deferCopies(review,copies),"defer")
                  : save(position,offer,review,copies,alternatives);
              }
              options.record(selection,id);
            });
            return selection;
          });
          const invalidated = !result.offer && repair === null && options.repair?.() != null;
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
  async function canReplace(options:Search<T>, hash:string, acceptable:(review:T)=>boolean,
    coverage?: (eligible:(offer:ReleaseOffer)=>boolean, proposed?:ReleaseOffer) => Promise<"full"|"split"|false>) {
    const {position,input,active} = options;
    if (input.kind === "fixed" || input.kind === "feed-only" || position+1 >= searchPositions.length) return false;
    const current = checkpoint.restoreChoice(position,load);
    if (!current || current === "skip") return false;
    const eligible = (offer:ReleaseOffer) => offer.key !== current.offer.key &&
      offer.infoHash?.toLowerCase() !== hash.toLowerCase() &&
      (offer.sizeBytes ?? 0) <= (options.maximumBytes ?? Infinity) &&
      !history.excludes(offer.key,offer.infoHash) && !repo.releaseHealth.isOfferBlocked(offer);
    const backups = (current.alternatives ?? []).filter(candidate => eligible(candidate.offer) && acceptable(candidate.review));
    if (!backups.length) {
      try {
        options.starting?.("search");
        const batch = await options.search(0);
        active();
        const offers = refreshFeedOffers(repo,scope.media,batch.offers).filter(eligible);
        if (offers.length) {
          const pick = await options.review(offers,{allowDecisions:false,limited:false,repair:options.repair?.() ?? null});
          active();
          const offer = offers.find(candidate => candidate.key === pick.offer?.key);
          if (offer && eligible(offer) && acceptable(pick.review)) backups.push({offer,review:pick.review});
        }
        if (!backups.length && batch.deferred?.length) return {retryInMs:nextProviderDelay(batch.deferred)!};
      } catch (error) {
        if (error instanceof ProviderFailure && error.retryable) return {retryInMs:providerDelay(error.retryAfterMs)};
        throw error;
      }
    }
    if (coverage) {
      try {
        const result = await coverage(eligible,backups[0]?.offer);
        active();
        if (result !== "full") return result === "split";
      } catch (error) {
        if (error instanceof ProviderFailure && error.retryable) return {retryInMs:providerDelay(error.retryAfterMs)};
        throw error;
      }
    }
    if (!backups.length) return false;
    active();
    save(position,current.offer,current.review,"defer",backups);
    return true;
  }
  return {choose,readRanking,canReplace};
}
