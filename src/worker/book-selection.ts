import { z } from "zod";
import type { BooksRepo } from "../repo";
import { fingerprint, rankingId } from "../media/ranking";
import { reviewedBooks, bookRankings as plans } from "../media/book-ranking";

const decision = reviewedBooks.shape.decision;

function reviewOf(review:Omit<z.infer<typeof decision>,"selections">,
  choices:ReturnType<typeof plans.read>["attempts"]) {
  return reviewedBooks.parse({
    decision:{...review,selections:choices.map(c => c.selection)},
    partIds:choices.every(c => c.ids === null) ? null : choices.map(c => c.ids),
  });
}

const remaining = reviewedBooks.extend({
  v:z.literal(1), sourceJob:z.number().int().positive(), position:z.number().int().nonnegative(),
  rules:z.string().length(64),
}).strict();

const key = (id:string) => "release-selection:book:" + rankingId.parse(id);

export function rankingDigest(plan: unknown, rules: string, backup: boolean) {
  return fingerprint([rules, backup, reviewedBooks.parse(plan)]);
}

export function saveBookRanking(repo:BooksRepo, sourceJob:number, baseline:string, position:number,
  plan:z.infer<typeof reviewedBooks>, backup:boolean, first = 0) {
  const {selections,...review} = plan.decision;
  if (!selections[position] || (plan.partIds && (plan.partIds.length !== selections.length ||
      selections.some((s,i) => s.parts.length !== plan.partIds![i]?.length))))
    throw new Error("Mismatched book ranking");
  return plans.save(repo,{acquisitionId:"discovery:"+sourceJob,baseline,first,position:first+position,
    attempts:selections.map((selection,i) => ({selection,ids:plan.partIds?.[i] ?? null})),
    context:{review,backup}});
}

export function restoreBookRanking(repo:BooksRepo, sourceJob:number, id:string, position:number) {
  const plan = plans.read(repo,id,"discovery:"+sourceJob);
  if (!plan.current || plan.position !== plan.first+position) throw new Error("Mismatched book ranking");
  const review = reviewOf(plan.context.review,plan.attempts);
  const rules = plan.baseline, backup = plan.context.backup;
  return {...review, ranking:{rules,backup,digest:rankingDigest(review,rules,backup),...(plan.first && {first:plan.first})}};
}

export function readBookChoices(repo:BooksRepo, id:string, rules?:string) {
  if (plans.has(repo,id)) {
    const plan = plans.read(repo,id);
    const sourceJob = Number(plan.acquisitionId.slice("discovery:".length));
    if (!Number.isSafeInteger(sourceJob) || sourceJob <= 0 || plan.acquisitionId !== "discovery:"+sourceJob)
      throw new Error("Missing source of saved choices");
    return { sourceJob, first:plan.position + 1, review:plan.baseline === rules && plan.remaining.length
      ? reviewOf(plan.context.review,plan.remaining) : undefined };
  }
  // A transfer already running before shared rankings can still fail.
  const next = remaining.parse(repo.getJsonState(key(id)));
  if (fingerprint(next) !== id) throw new Error("Mismatched book alternatives");
  return { sourceJob:next.sourceJob, first:next.position + 1, review:rules === next.rules && next.decision.selections.length
    ? reviewedBooks.parse(next) : undefined };
}
