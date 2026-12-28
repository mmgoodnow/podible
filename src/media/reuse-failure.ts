import { OperationDeferred } from "@podible/operations/store";
import { OperationFailure } from "../job-outcome";
import { LostLease } from "../runtime/lease";
import { MetainfoHttpError } from "./metainfo-client";
import { reuseFailure, type ReuseFailure } from "@podible/application/reuse-failure";

// The operation stores only an app-owned code, never a provider message.
export class ReuseStepFailure extends OperationFailure {
  static fail(stage: ReuseFailure["stage"], error: unknown): never {
    if (error instanceof LostLease || error instanceof OperationDeferred) throw error;
    const code = stage === "metainfo" && error instanceof MetainfoHttpError &&
      reuseFailure(error.code)?.stage === "metainfo" ? error.code : "reuse-" + stage;
    throw new ReuseStepFailure(code, error);
  }
}
