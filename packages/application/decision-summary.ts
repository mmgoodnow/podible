import { rejectionReasons } from "@podible/engine/acquisition";
import { z } from "zod";

// The public projection never carries release IDs, URLs or reviewer text.
export const decisionOutcome = z.union([
  z.object({ outcome:z.literal("selected"), reason:z.null() }),
  z.object({ outcome:z.enum(["next","stop"]), reason:z.enum(rejectionReasons) }),
]);
export const historyLimit = 8;
const observation = { at:z.iso.datetime(), items:z.number().int().positive().safe() };
export const decisionSummary = z.union([
  decisionOutcome.options[0].extend(observation),
  decisionOutcome.options[1].extend(observation),
]);
export type DecisionSummary = z.infer<typeof decisionSummary>;
export type DecisionCount = z.infer<typeof decisionOutcome> & {count:number};
