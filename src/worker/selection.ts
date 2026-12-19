import type { CandidateHistory, Choice } from "@podible/engine/choices";
import { fingerprint } from "../media/ranking";
import type { Admission } from "@podible/engine/acquisition";
import type { BooksRepo } from "../repo";

export function admission(repo:BooksRepo): Admission {
  return {transaction:write => repo.transaction(write),
    blocked:part => repo.releaseHealth.isOfferBlocked({key:part.key,infoHash:part.infoHash ?? null})};
}

export function selectionReceipt(baseline:string, position:number, key:string, evidence:unknown, rankingId?:string): Choice {
  return {baseline,position,key,rankingId,cursor:fingerprint([baseline,position,key,evidence])};
}

// Persist the private evidence and the public decision in the same transaction.
// Refresh temporary URLs only after validating the original evidence.
export function selectionCheckpoint(history: CandidateHistory, rules: unknown) {
  const baseline = fingerprint(rules);
  return {
    baseline,
    save(position: number, key: string, evidence: unknown, rankingId?: string, transferId?:string) {
      const choice = selectionReceipt(baseline,position,key,evidence,rankingId);
      if (transferId !== undefined) choice.transferId = transferId;
      history.select(choice);
    },
    restoreChoice<T extends object | string>(position: number, load: (key: string, rankingId:string|undefined, position:number) => T, fromRejected = false): T | "skip" | undefined {
      const choice = fromRejected ? history.predecessor(position,baseline) : history.restoreChoice(position,baseline);
      if (!choice || choice === "skip") return choice;
      const evidence = load(choice.key,choice.rankingId,choice.position);
      if (selectionReceipt(baseline,choice.position,choice.key,evidence).cursor !== choice.cursor)
        throw new Error("Mismatched selection checkpoint");
      return evidence;
    },
  };
}
