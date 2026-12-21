import { drive, fulfill, remainingDemand, type Program } from "@podible/engine/acquisition";
import type { Claim, OperationStore, Transition } from "../db/operations";
import { jobPolicy } from "../job-types";
import type { Intent } from "./acquisition-types";
import type { AcquisitionKind, BaseTurn, Turn } from "./binding";
import { reconcileRegistration } from "./settle-add";
import { acquisitionTurn, acquisitionJournal } from "./transfer-wait";

type Result = Transition | "parked";
type Control = Parameters<typeof reconcileRegistration>[0] & {
  operations: Pick<OperationStore, "get" | "advance" | "checkpoint" | "wake">;
};

type Reader = (turn: Turn<AcquisitionKind>) => Intent | null | Promise<Intent | null>;

// All six acquisition routes drive the same program. The controller owns
// checkpoint identity and the terminal fence, never the family adapters.
export async function* acquisitionProgram(
  control: Control, claim: Claim, turn: Omit<Turn<AcquisitionKind>, "commit">, read: Reader,
): Program<Result> {
  const { operations } = control;
  let write: (() => void) | undefined;
  const input = await read({
    ...turn,
    commit(effect) {
      turn.check();
      if (write) throw Error("Conflicting terminal writes");
      write = effect;
    },
  });
  if (!input) return { to: "done" };
  if (input.intent === "terminal") return input.transition;
  if (input.intent === "settle") {
    if (claim.stage !== "settle-add") throw Error("Unexpected registration settlement");
    return reconcileRegistration(control, input.check, {
      assertCurrent() {
        turn.check();
        const current = operations.get(claim.id);
        if (current?.kind !== claim.kind || current.input_json !== claim.input_json ||
            current.stage !== "settle-add" || current.state_json !== claim.state_json)
          throw Error("Registration operation changed");
      },
      cancel(settle) {
        operations.advance(claim, () => {
          settle();
          return { to: "cancelled" };
        });
      },
    });
  }
  if (claim.stage === "settle-add") throw Error("Cannot replace a pending registration");
  yield* fulfill(input);
  if (operations.get(claim.id)?.status === "cancelled") return "parked";

  // The last verified write and job acknowledgement share the lease fence.
  operations.advance(claim, () => {
    turn.active();
    switch (remainingDemand(input.demand)) {
      case "resume": return { to: "ready", stage: turn.journal.initial, state: input.demand!.state() };
      case "cancel": return { to: "cancelled" };
    }
    if (input.requiresCommit && !write) throw Error("Missing lifecycle transition");
    write?.();
    return { to: "done" };
  });
  return "parked";
}

export async function advanceAcquisition(control: Control, claim: Claim, kind: AcquisitionKind,
  base: BaseTurn, copyReady: (id: string) => void, read: Reader) {
  if (claim.kind !== kind || base.job.type !== kind) throw Error("Acquisition claim does not match its handler");
  const initial = jobPolicy[kind].stage;
  const turn = await acquisitionTurn(control.operations, claim, waits => {
    const resume = claim.stage === "wait-provider" ? { ...claim, stage: initial } : claim;
    const journal = acquisitionJournal(control.operations, resume, initial, waits);
    return drive(acquisitionProgram(control, claim, {
      ...base, stage: resume.stage, journal, waits, copyReady,
    }, read));
  });
  return turn.parked ? turn.next : turn.result;
}
