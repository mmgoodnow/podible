import { createHash } from "node:crypto";
import { rankedWindow, type CandidateHistory } from "@podible/engine/choices";
import { recoveryReservation } from "@podible/engine/parts";
import { z } from "zod";
import type { BooksRepo } from "../repo";

export function fingerprint(plan: unknown) {
  return createHash("sha256").update(JSON.stringify(plan)).digest("hex");
}

export const rankingId = z.string().regex(/^[0-9a-f]{64}$/);
const owner = z.enum(["parent","child","stop"]);
const recoveryPrefix = "recover:choices:";
export const recoveryKey = (id:string) => recoveryPrefix + rankingId.parse(id);
export const recoveryRanking = (key:string|null) => key?.startsWith(recoveryPrefix)
  ? rankingId.parse(key.slice(recoveryPrefix.length)) : undefined;

// All children of this ranking position carry the same digest. A job
// created before explicit reservations also counts as an existing handoff.
export function choiceRecovery(repo:BooksRepo, id:string) {
  const key = recoveryKey(id);
  return recoveryReservation(() => {
    const saved = repo.getJsonState(key);
    if (saved !== null) return owner.parse(saved);
    return repo.hasJobKey(key) ? "child" : undefined;
  }, value => repo.reserveRecovery(key,value));
}
type PrivateState = Pick<BooksRepo,"getJsonState" | "setJsonState">;

// Worker evidence can contain private download URLs. Reference immutable
// rankings by digest from the operation, its children and the public decision.
export function rankings<T, C>(attempt: z.ZodType<T>, context: z.ZodType<C>) {
  const schema = z.strictObject({
    v:z.literal(1), acquisitionId:z.string().min(1), baseline:rankingId,
    first:z.number().int().nonnegative(), position:z.number().int().nonnegative(),
    attempts:z.array(attempt).min(1), context,
  });
  const key = (id:string) => "acquisition:ranking:" + rankingId.parse(id);
  return {
    save(repo:PrivateState, input:Omit<z.infer<typeof schema>,"v">) {
      const plan = schema.parse({...input,v:1});
      rankedWindow(plan);
      const id = fingerprint(plan);
      const prior = repo.getJsonState(key(id));
      if (prior == null) repo.setJsonState(key(id),plan);
      else if (fingerprint(prior) !== id) throw new Error("Mismatched selection checkpoint");
      return id;
    },
    read(repo:PrivateState, id:string, acquisitionId?:string) {
      const raw = repo.getJsonState(key(id));
      if (!raw || fingerprint(raw) !== id) throw new Error("Mismatched selection checkpoint");
      const plan = schema.parse(raw);
      if (acquisitionId !== undefined && plan.acquisitionId !== acquisitionId)
        throw new Error("Ranking belongs to a different acquisition");
      return {...plan,...rankedWindow(plan)};
    },
    has(repo:PrivateState, id:string) { return repo.getJsonState(key(id)) != null; },
  };
}

// Persist the private evidence and the public decision in the same transaction.
// Refresh temporary URLs only after validating the original evidence.
export function selectionCheckpoint(history: CandidateHistory, rules: unknown) {
  const baseline = fingerprint(rules);
  const cursor = (position: number, key: string, evidence: unknown) =>
    fingerprint([baseline, position, key, evidence]);
  return {
    baseline,
    save(position: number, key: string, evidence: unknown, rankingId?: string) {
      history.select({key, position, baseline, cursor:cursor(position, key, evidence),rankingId});
    },
    restoreChoice<T extends object>(position: number, load: (key: string, rankingId?:string) => T, fromRejected = false): T | "skip" | undefined {
      const choice = fromRejected ? history.predecessor(position,baseline) : history.restoreChoice(position,baseline);
      if (!choice || choice === "skip") return choice;
      const evidence = load(choice.key,choice.rankingId);
      if (cursor(choice.position, choice.key, evidence) !== choice.cursor) throw new Error("Mismatched selection checkpoint");
      return evidence;
    },
  };
}
