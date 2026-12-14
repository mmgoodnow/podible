import { LostLease } from "../runtime/lease";
import { MetainfoHttpError } from "./metainfo-client";

export type ReuseFailure = { stage: "metainfo"; httpStatus: number | null } | { stage: "inventory" };

export function reuseFailure(code: unknown): ReuseFailure | null {
  if (code === "reuse-inventory") return { stage: "inventory" };
  if (code === "reuse-metainfo") return { stage: "metainfo", httpStatus: null };
  const match = typeof code === "string" && /^podible:metainfo-http:([1-5][0-9]{2})$/.exec(code);
  return match ? { stage: "metainfo", httpStatus: Number(match[1]) } : null;
}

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
