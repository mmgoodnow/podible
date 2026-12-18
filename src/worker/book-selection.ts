import { z } from "zod";
import type { BooksRepo } from "../repo";
import { fingerprint } from "../media/ranking";
import { reviewedBooks, bookRankings as plans } from "../media/book-ranking";

const decision = reviewedBooks.shape.decision;

function reviewOf(review:Omit<z.infer<typeof decision>,"selections">,
  choices:ReturnType<typeof plans.read>["attempts"]) {
  return reviewedBooks.parse({
    decision:{...review,selections:choices.map(c => c.selection)},
    partIds:choices.every(c => c.ids === null) ? null : choices.map(c => c.ids),
  });
}

export function rankingDigest(plan: unknown, rules: string, backup: boolean) {
  return fingerprint([rules, backup, reviewedBooks.parse(plan)]);
}

export function saveBookRanking(repo:BooksRepo, sourceJob:number, plan:z.infer<typeof reviewedBooks> & {
  ranking:{rules:string; backup:boolean; first?:number}; approved?:{position:number};
}, previous?:string) {
  const {rules:baseline,backup,first = 0} = plan.ranking;
  const position = plan.approved?.position ?? 0;
  const {selections,...review} = plan.decision;
  if (!selections[position] || (plan.partIds && (plan.partIds.length !== selections.length ||
      selections.some((s,i) => s.parts.length !== plan.partIds![i]?.length))))
    throw new Error("Mismatched book ranking");
  const input = {acquisitionId:"discovery:"+sourceJob,baseline,first,position:first+position,
    attempts:selections.map((selection,i) => ({selection,ids:plan.partIds?.[i] ?? null})),
    context:{review,backup}};
  // Approval and registration change the cursor, not the private offers.
  if (previous && fingerprint({v:1,...input}) === previous) {
    plans.read(repo.rankings,previous,input.acquisitionId,{offset:position});
    return previous;
  }
  return plans.save(repo.rankings,input);
}

export function restoreBookRanking(repo:BooksRepo, sourceJob:number, id:string, position:number) {
  const plan = plans.read(repo.rankings,id,"discovery:"+sourceJob,{offset:position});
  const review = reviewOf(plan.context.review,plan.attempts);
  const rules = plan.baseline, backup = plan.context.backup;
  return {...review, ranking:{rules,backup,digest:rankingDigest(review,rules,backup),...(plan.first && {first:plan.first})}};
}

export function readBookChoices(repo:BooksRepo, id:string, rules?:string) {
  const plan = plans.read(repo.rankings,id);
  const sourceJob = Number(plan.acquisitionId.slice("discovery:".length));
  if (!Number.isSafeInteger(sourceJob) || sourceJob <= 0 || plan.acquisitionId !== "discovery:"+sourceJob)
    throw new Error("Missing source of saved choices");
  return { sourceJob, first:plan.position + 1, review:plan.baseline === rules && plan.remaining.length
    ? reviewOf(plan.context.review,plan.remaining) : undefined };
}
