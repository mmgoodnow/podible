import { digestText } from "./reuse-digest";
import { z } from "zod";
import { libraryFormats } from "./formats";

// Existing database scopes group versions; they are not individual episodes.
export const inventoryScopeSchema = z.object({
  media: z.enum(libraryFormats), targetId: z.number().int().positive().safe(),
}).strict();
export const reusePayload = z.strictObject({ operationId: z.uuid() });
export const reuseId = (operationId: string) => "reuse:" + operationId;

export const dispatch = { kind: "dispatch-selected-copies", stage: "enqueue", concurrency: 1, leaseMs: 30_000, limit: 8, accepts: isCopyCommand };
export const publicationCopies = z.object({
  scope: inventoryScopeSchema,
  acquisitionId: z.number().int().positive(),
  selectedKey: z.string().min(1).optional(),
}).strict();
export const itemCopies = z.strictObject({
  workId:z.string().min(1),acquisitionId:z.string().uuid(),selectedKey:z.string().min(1),digest:z.string().regex(/^[a-f0-9]{64}$/),
});
export const copyInput = z.union([publicationCopies,itemCopies]);

export function copyId(inputJson: string) {
  return dispatch.kind + ":" + digestText(inputJson);
}

export function isCopyCommand(row: { kind: string; stage: string; id: string; input_json: string }) {
  if (row.kind !== dispatch.kind || row.stage !== dispatch.stage || row.id !== copyId(row.input_json)) return false;
  try {
    const payload = copyInput.parse(JSON.parse(row.input_json));
    if ("workId" in payload) return true;
    const {scope,selectedKey} = payload;
    return (scope.media === "audio" || scope.media === "ebook") === (selectedKey === undefined);
  } catch {
    return false;
  }
}
