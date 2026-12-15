import { rankedChoices, searchPositions, type CandidateHistory } from "@podible/engine/choices";
import { z } from "zod";
import { refreshFeedOffer } from "../media/feed-offers";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import { readSelection, rememberSelectedCopies } from "../media/selected-copies";
import type { BooksRepo } from "../repo";
import { rankings, selectionCheckpoint } from "./selection";

export type Alternative<T> = { offer:ReleaseOffer; review:T };

export function reviewedSelection<T extends object>(repo: BooksRepo, history: CandidateHistory, scope: {
  media: "movie" | "tv"; targetId: number;
}, acquisitionId: number, rules: unknown, schema: z.ZodType<T>) {
  const checkpoint = selectionCheckpoint(history, [scope, acquisitionId, rules]);
  const owner = scope.media + ":" + acquisitionId;
  const entry = z.strictObject({offer:releaseOfferSchema,review:schema});
  const plans = rankings(entry,z.null());
  function readRanking(key: string, id: string, baseline?: string) {
    const saved = plans.read(repo, id, owner);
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
      const id = plans.save(repo,{acquisitionId:owner,baseline:checkpoint.baseline,first:position,
        position,attempts,context:null});
      checkpoint.save(position, offer.key, load(offer.key,id),id);
      return id;
    });
  }
  return {
    save,
    readRanking,
    restoreChoice(position: number, eligible: (offer:ReleaseOffer) => boolean) {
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
    },
  };
}
