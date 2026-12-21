import { defineMethod, defineRouter, adminQuery } from "./framework";
import { transferMetricsStatusParamsSchema, transferMetricsStatusSchema } from "../media/transfer-metrics-types";
import { z } from "zod";
import { libraryInventorySchema } from "../media/library-inventory";

const count = z.number().int().nonnegative();
const publishedCountsSchema = z.object({ books: count, ebooks: count, audiobooks: count, movies: count,
  shows: count, seasons: count, episodes: count });

export const transferMetricsRouter = defineRouter({
  published: defineMethod(adminQuery,
    "Count published library records without measuring files or contacting the download client.",
    z.object({}).strict(), publishedCountsSchema),
  status: defineMethod(adminQuery,
    "Read saved cross-media transfer, seeding, tracker and reuse statistics; no daemon calls or control commands.",
    transferMetricsStatusParamsSchema, transferMetricsStatusSchema),
  library: defineMethod(adminQuery,
    "Inspect published managed library counts and canonical file allocation; no tree scans or daemon calls.",
    z.object({}).strict(), libraryInventorySchema),
});
