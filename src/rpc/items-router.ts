import { z } from "zod";
import { defineMethod, defineRouter, userMutation } from "./framework";

const resultSchema = z.strictObject({ requestId: z.string().uuid(), acquisitionId: z.string().min(1).nullable() });
function change(summary: string) {
  return defineMethod(userMutation, summary, z.strictObject({ requestId: z.string().uuid() }), resultSchema);
}

export const itemsRouter = defineRouter({
  request: defineMethod(userMutation, "Request catalog items and share any pending acquisitions.",
    z.strictObject({ family:z.string().min(1).max(64), catalogId:z.string().min(1).max(512) }),
    resultSchema
  ),
  upgrade: change("Look for a better version while keeping the current one available."),
  reuse: defineMethod(userMutation, "Check for a seed-only registration of the existing files.",
    z.strictObject({requestId:z.string().uuid()}), z.strictObject({requestId:z.string().uuid(),jobId:z.number().int().positive().nullable(),operationId:z.uuid().nullable().optional()})),
  withdraw: defineMethod(userMutation, "Withdraw only this user's request.",
    z.strictObject({requestId:z.string().uuid()}), z.strictObject({requestId:z.string().uuid(),jobId:z.number().int().positive().nullable()})),
});
