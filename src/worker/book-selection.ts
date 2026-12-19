import { z } from "zod";
import type { BooksRepo } from "../repo";
import { reviewedBooks, bookRankings } from "../media/book-ranking";
import { releaseOfferFromResult } from "../media/release-offer";
import { selectionRankings } from "./selection";

const plans = selectionRankings(bookRankings, ({selection,ids}) => {
  if (ids && ids.length !== selection.parts.length) throw new Error("Mismatched book ranking");
  return selection.parts.map(part => ({key:releaseOfferFromResult(part).key}));
});

const decision = reviewedBooks.shape.decision;

function reviewOf(review:Omit<z.infer<typeof decision>,"selections">,
  choices:ReturnType<typeof plans.read>["attempts"]) {
  return reviewedBooks.parse({
    decision:{...review,selections:choices.map(c => c.selection)},
    partIds:choices.every(c => c.ids === null) ? null : choices.map(c => c.ids),
  });
}

export function saveBookRanking(repo:BooksRepo, sourceJob:number, plan:z.infer<typeof reviewedBooks> & {
  ranking:{rules:string; backup:boolean; first?:number}; approved?:{position:number};
}, previous?:string) {
  const {rules:baseline,backup,first = 0} = plan.ranking;
  const position = plan.approved?.position ?? 0;
  const {selections,...review} = plan.decision;
  if (!selections[position] || (plan.partIds && (plan.partIds.length !== selections.length ||
      selections.some((_,i) => !plan.partIds![i]))))
    throw new Error("Mismatched book ranking");
  return plans.save(repo,"discovery:"+sourceJob,{baseline,first,offset:position,
    attempts:selections.map((selection,i) => ({selection,ids:plan.partIds?.[i] ?? null})),
    context:{review,backup}},previous).rankingId;
}

export function restoreBookRanking(repo:BooksRepo, sourceJob:number, id:string, position:number) {
  const plan = plans.read(repo,"discovery:"+sourceJob,id,{offset:position});
  const review = reviewOf(plan.context.review,plan.attempts);
  const rules = plan.baseline, backup = plan.context.backup;
  return {...review, ranking:{rules,backup,...(plan.first && {first:plan.first})}};
}
