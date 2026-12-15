import { createHash } from "node:crypto";
import type { CandidateHistory } from "@podible/engine/choices";

export function fingerprint(plan: unknown) {
  return createHash("sha256").update(JSON.stringify(plan)).digest("hex");
}

// Persist the private evidence and the public decision in the same transaction.
// Refresh temporary URLs only after validating the original evidence.
export function selectionCheckpoint(history: CandidateHistory, rules: unknown) {
  const baseline = fingerprint(rules);
  const cursor = (position: number, key: string, evidence: unknown) =>
    fingerprint([baseline, position, key, evidence]);
  return {
    baseline,
    save(position: number, key: string, evidence: unknown) {
      history.select({key, position, baseline, cursor:cursor(position, key, evidence)});
    },
    restoreChoice<T extends object>(position: number, load: (key: string) => T, fromRejected = false): T | "skip" | undefined {
      const choice = fromRejected ? history.predecessor(position,baseline) : history.restoreChoice(position,baseline);
      if (!choice || choice === "skip") return choice;
      const evidence = load(choice.key);
      if (cursor(choice.position, choice.key, evidence) !== choice.cursor) throw new Error("Mismatched selection checkpoint");
      return evidence;
    },
  };
}
