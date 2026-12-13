import { isRunControlError } from "reflow-ts";
import { LostLease } from "./lease";

// These errors mean the caller is no longer entitled to make a decision.
// Never turn them into a failed match, an outage or permission to try a fallback.
export function isExecutionInterruption(error: unknown) {
  return error instanceof LostLease || isRunControlError(error);
}
