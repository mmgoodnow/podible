import type { CandidateHistory } from "@podible/engine/choices";
import type { z } from "zod";
import { refreshFeedOffer } from "../media/feed-offers";
import type { ReleaseOffer } from "../media/release-offer";
import { readSelection, rememberSelectedCopies } from "../media/selected-copies";
import type { BooksRepo } from "../repo";
import { selectionCheckpoint } from "./selection";

export function reviewedSelection<T>(repo: BooksRepo, history: CandidateHistory, scope: {
  media: "movie" | "tv"; targetId: number;
}, acquisitionId: number, rules: unknown, schema: z.ZodType<T>) {
  const checkpoint = selectionCheckpoint(history, [scope, acquisitionId, rules]);
  const evidence = (group: ReturnType<typeof readSelection>) =>
    ({ offer: group.selected, review: schema.parse(group.review) });
  return {
    save(position: number, offer: ReleaseOffer, review: T, copies: ReleaseOffer[]) {
      repo.transaction(() => {
        const group = rememberSelectedCopies(repo, scope, acquisitionId, offer, copies, schema.parse(review));
        checkpoint.save(position, offer.key, evidence(group));
      });
    },
    restoreChoice(position: number) {
      const saved = checkpoint.restoreChoice(position, key => evidence(readSelection(repo, scope, acquisitionId, key)));
      if (!saved || saved === "skip") return saved;
      if (history.find(saved.offer.key, saved.offer.infoHash)) return "skip" as const;
      return { offer: refreshFeedOffer(repo, scope.media, saved.offer), review: saved.review };
    },
  };
}
