import type { OperationStore } from "../db/operations";
import { copyInput as input, dispatch } from "@podible/application/reuse-command";
import { z } from "zod";
import type { CrossSeedScope } from "./cross-seed-state";

// Read historical failures after retiring the independent dispatch clock.
export const copyDispatchId = z.string().regex(/^dispatch-selected-copies:[a-f0-9]{64}$/);

export function failedCopyDispatches(repo: { operations: Pick<OperationStore, "failed"> }) {
  return repo.operations.failed(dispatch.kind).map(row => {
    let scope: CrossSeedScope | undefined;
    let invalid = row.failure==="invalid-copy-evidence";
    try {
      const parsed = input.parse(JSON.parse(row.input_json));
      if ("scope" in parsed) scope = parsed.scope;
    } catch { invalid = true; }
    return { id: copyDispatchId.parse(row.id), scope, attempts: row.failures,
      invalid };
  });
}
