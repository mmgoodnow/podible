import type { CandidateHistory, Choice } from "@podible/engine/choices";
import { fingerprint } from "../media/ranking";
import type { Admission, RejectedRelease } from "@podible/engine/acquisition";
import type { BooksRepo } from "../repo";

export function admission(repo:BooksRepo): Admission {
  return {transaction:write => repo.transaction(write),
    blocked:part => repo.releaseHealth.isOfferBlocked({key:part.key,infoHash:part.infoHash ?? null})};
}

type Member = Pick<Choice,"key"|"position"|"transferId"|"choiceId"|"part"> & {rankingId:string};

// The ranking ID already commits to every offer and its order. Bind the
// selected member and any later approval without serializing the offers again.
export function selectionCheckpoint(history: CandidateHistory, rules: unknown) {
  const baseline = fingerprint(rules);
  function receipt(member:Member, approval:unknown): Choice {
    const {position,key,rankingId,transferId,choiceId,part} = member;
    const cursor = fingerprint([baseline,position,key,rankingId,transferId,choiceId,part,approval]);
    return {...member,baseline,cursor};
  }
  return {
    baseline,
    save(member:Member, approval?:unknown) {
      history.select(receipt(member,approval));
    },
    reject(member:Member, offer:RejectedRelease, action:"next"|"stop") {
      history.record(offer,action,receipt(member,null));
    },
    resume(approval?:unknown) {
      return history.resume(baseline,choice => receipt(choice,approval).cursor === choice.cursor);
    },
  };
}
