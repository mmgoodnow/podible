import { defineMethod, defineRouter } from "./framework";
import { transferMetricsStatusParamsSchema, transferMetricsStatusSchema } from "../media/transfer-metrics-types";
import { z } from "zod";
import { libraryInventorySchema } from "../media/library-inventory";

const count = z.number().int().nonnegative();
const publishedCountsSchema = z.object({ books: count, ebooks: count, audiobooks: count, movies: count,
  shows: count, seasons: count, episodes: count });

export const transferMetricsRouter = defineRouter({
  published: defineMethod({ auth: "admin", readOnly: true,
    summary: "Count published library records without measuring files or contacting the download client.",
    paramsSchema: z.object({}).strict(), resultSchema: publishedCountsSchema,
  }),
  status: defineMethod({ auth: "admin", readOnly: true,
    summary: "Read saved cross-media transfer, seeding, tracker and reuse statistics; no daemon calls or control commands.",
    paramsSchema: transferMetricsStatusParamsSchema, resultSchema: transferMetricsStatusSchema,
  }),
  library: defineMethod({ auth: "admin", readOnly: true,
    summary: "Inspect published managed library counts and canonical file allocation; no tree scans or daemon calls.",
    paramsSchema: z.object({}).strict(), resultSchema: libraryInventorySchema,
  }),
});
