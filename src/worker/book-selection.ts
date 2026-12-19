import { z } from "zod";
import type { BooksRepo } from "../repo";
import { reviewedBooks, bookRankings } from "../media/book-ranking";
import type { CandidateHistory } from "@podible/engine/choices";
import type { TorznabResult } from "../media/indexer-gateway";
import type { selectSearchCandidates } from "../library/agents";

const decision = reviewedBooks.shape.decision;

function reviewOf(review:Omit<z.infer<typeof decision>,"selections">,
  choices:ReturnType<typeof bookRankings.read>["attempts"]) {
  return reviewedBooks.parse({
    decision:{...review,selections:choices.map(c => c.selection)},
    partIds:choices.every(c => c.ids === null) ? null : choices.map(c => c.ids),
  });
}

export function rankBooks({selections,...review}:Awaited<ReturnType<typeof selectSearchCandidates>>,
  inbox:Map<TorznabResult,number>|undefined, first:number, history:CandidateHistory) {
  const choices = selections.map(selection => ({
    selection:decision.shape.selections.element.parse(selection),
    ids:inbox ? selection.parts.map(part => {
      const id = inbox.get(part);
      if (id === undefined) throw new Error("Unknown release in RSS selection");
      return id;
    }) : null,
  }));
  const result = reviewOf(review,bookRankings.rank(choices,first,history));
  return {...result.decision,partIds:result.partIds};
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
  return bookRankings.save(repo.rankings,{acquisitionId:"discovery:"+sourceJob,baseline,first,position:first+position,
    attempts:selections.map((selection,i) => ({selection,ids:plan.partIds?.[i] ?? null})),
    context:{review,backup}},previous);
}

export function restoreBookRanking(repo:BooksRepo, sourceJob:number, id:string, position:number) {
  const plan = bookRankings.read(repo.rankings,id,"discovery:"+sourceJob,{offset:position});
  const review = reviewOf(plan.context.review,plan.attempts);
  const rules = plan.baseline, backup = plan.context.backup;
  return {...review, ranking:{rules,backup,...(plan.first && {first:plan.first})}};
}
