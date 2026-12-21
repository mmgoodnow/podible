import { defineMethod, defineRouter, publicQuery } from "./framework";
import { countMapSchema, emptyParamsSchema } from "./schemas";
import { z } from "zod";

export const systemRouter = defineRouter({
  health: defineMethod(publicQuery, "Service health; administrators also see queue and release counts.",
    emptyParamsSchema,
    z.object({
      ok: z.literal(true),
      jobs: countMapSchema.optional(),
      releases: countMapSchema.optional(),
      queueSize: z.number().int().nonnegative().optional(),
    })
  ),

  server: defineMethod(publicQuery, "Server runtime metadata (name, runtime, uptime, time).",
    emptyParamsSchema,
    z.object({
      name: z.literal("podible-backend"),
      runtime: z.literal("bun"),
      uptimeMs: z.number().nonnegative(),
      now: z.string(),
    })
  ),
});
