import { LostLease } from "../runtime/lease";
import { MetainfoHttpError } from "./metainfo-client";
import { reuseFailure, type ReuseFailure } from "@podible/application/reuse-failure";

// The operation stores only an app-owned code, never a provider message.
export class ReuseStepFailure extends Error {
  private constructor(readonly code: string, cause: unknown) {
    super(code, { cause });
  }
  static fail(stage: ReuseFailure["stage"], error: unknown): never {
    if (error instanceof LostLease) throw error;
    const code = stage === "metainfo" && error instanceof MetainfoHttpError &&
      reuseFailure(error.code)?.stage === "metainfo" ? error.code : "reuse-" + stage;
    throw new ReuseStepFailure(code, error);
  }
}
