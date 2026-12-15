import type { CandidateHistory } from "@podible/engine/choices";
import { fingerprint } from "../media/ranking";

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
