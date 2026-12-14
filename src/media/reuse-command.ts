import { createHash } from "node:crypto";
import { z } from "zod";
import { inventoryScopeSchema } from "./file-inventory";

export const dispatch = { kind: "dispatch-selected-copies", stage: "enqueue", concurrency: 1, leaseMs: 30_000, limit: 8, accepts: isCopyCommand };
export const copyInput = z.object({
  scope: inventoryScopeSchema,
  acquisitionId: z.number().int().positive(),
  selectedKey: z.string().min(1).optional(),
}).strict();

export function copyId(inputJson: string) {
  return dispatch.kind + ":" + createHash("sha256").update(inputJson).digest("hex");
}

export function isCopyCommand(row: { kind: string; stage: string; id: string; input_json: string }) {
  if (row.kind !== dispatch.kind || row.stage !== dispatch.stage || row.id !== copyId(row.input_json)) return false;
  try {
    const { scope, selectedKey } = copyInput.parse(JSON.parse(row.input_json));
    return (scope.media === "audio" || scope.media === "ebook") === (selectedKey === undefined);
  } catch {
    return false;
  }
}
