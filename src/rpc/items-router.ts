import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";

const resultSchema = z.strictObject({ requestId: z.string().uuid(), jobId: z.number().int().positive().nullable() });
function change(summary: string) {
  return defineMethod({
    auth: "user", summary, paramsSchema: z.strictObject({ requestId: z.string().uuid() }), resultSchema,
  });
}

export const itemsRouter = defineRouter({
  request: defineMethod({
    auth:"user", summary:"Request catalog items and share any pending acquisitions.",
    paramsSchema: z.strictObject({ family:z.string().min(1).max(64), catalogId:z.string().min(1).max(512) }),
    resultSchema,
  }),
  upgrade: change("Look for a better version while keeping the current one available."),
  reuse: change("Check for a seed-only registration of the existing files."),
  withdraw: change("Withdraw only this user's request."),
});
