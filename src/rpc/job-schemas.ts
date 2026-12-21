import { z } from "zod";
import { jobRowSchema } from "./schemas";

export const jobResult = z.object({ job: jobRowSchema });
// Sync receipts historically accept numbers, unlike the coercing positive job ID contract.
export const syncReceipt = z.object({ jobId: z.number() });
export const syncStatus = syncReceipt.extend({
  status: z.string(),
  error: z.string().nullable(),
});
