import { rankedChoices, searchPositions, type CandidateHistory } from "@podible/engine/choices";
import { z } from "zod";
import { refreshFeedOffer } from "../media/feed-offers";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import { readSelection, rememberSelectedCopies } from "../media/selected-copies";
import type { BooksRepo } from "../repo";
import { selectionCheckpoint } from "./selection";

export type Alternative<T> = { offer:ReleaseOffer; review:T };

export function reviewedSelection<T extends object>(repo: BooksRepo, history: CandidateHistory, scope: {
  media: "movie" | "tv"; targetId: number;
}, acquisitionId: number, rules: unknown, schema: z.ZodType<T>) {
  const checkpoint = selectionCheckpoint(history, [scope, acquisitionId, rules]);
  const ranking = z.object({
    alternatives:z.array(z.strictObject({offer:releaseOfferSchema,review:schema})).max(searchPositions.length-1).optional(),
  });
  const evidence = (group: ReturnType<typeof readSelection>) => ({
    offer:group.selected, review:schema.parse(group.review), ...ranking.parse(group.review),
  });
  const load = (key:string) => evidence(readSelection(repo,scope,acquisitionId,key));
  function save(position:number, offer:ReleaseOffer, review:T, copies:ReleaseOffer[], alternatives:Alternative<T>[] = []) {
    const remaining = rankedChoices([{offer,review},...alternatives],
      choice => ({key:choice.offer.key,transfer:choice.offer.infoHash?.toLowerCase()})).slice(1,searchPositions.length-position);
    const receipt = {...schema.parse(review), ...(remaining.length ? {alternatives:remaining} : {})};
    repo.transaction(() => {
      const group = rememberSelectedCopies(repo, scope, acquisitionId, offer, copies, receipt);
      checkpoint.save(position, offer.key, evidence(group));
    });
  }
  return {
    save,
    restoreChoice(position: number, eligible: (offer:ReleaseOffer) => boolean) {
      let saved = checkpoint.restoreChoice(position,load);
      if (!saved && position > 0) {
        const previous = checkpoint.restoreChoice(position,load,true);
        if (!previous || previous === "skip") return;
        const [next,...rest] = (previous.alternatives ?? []).filter(({offer}) =>
          !history.find(offer.key,offer.infoHash) && !repo.releaseHealth.isOfferBlocked(offer) && eligible(offer));
        if (!next) return;
        save(position,next.offer,next.review,[],rest);
        saved = next;
      }
      if (!saved || saved === "skip") return saved;
      if (history.find(saved.offer.key, saved.offer.infoHash)) return "skip" as const;
      return { offer: refreshFeedOffer(repo, scope.media, saved.offer), review: saved.review };
    },
  };
}
