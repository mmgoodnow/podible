import type { AcquisitionPlan, OutcomeKind } from "@podible/engine/acquisition";
import type { Transition } from "@podible/operations/store";
import type { CandidateHistory } from "@podible/engine/choices";
import type { ItemScope } from "@podible/engine/item";
import type { RankingStore } from "@podible/lifecycle/rankings";
import type { RegistrationCheck } from "./settle-add";
import type { acquisitionJournal, AcquisitionWaits } from "./transfer-wait";

type State = Extract<Transition, { to: "ready" | "waiting" }>["state"];
export type Intent =
  | { intent: "settle"; check: RegistrationCheck }
  | { intent: "terminal"; transition: Transition }
  | (AcquisitionPlan & {
      requiresCommit?: boolean;
      demand?: { outcome?: OutcomeKind; wanted(): boolean; complete(): boolean; state(): State };
    });

export type AcquisitionProgress = {
  journal: ReturnType<typeof acquisitionJournal>;
  waits: AcquisitionWaits;
  commit(write: () => void): void;
};

export type SelectionGrant = {
  scope(): ItemScope;
  rankings: Pick<RankingStore, "read" | "save">;
  history(): CandidateHistory;
};
