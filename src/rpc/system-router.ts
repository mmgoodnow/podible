import { defineMethod, defineRouter } from "./framework";
import { countMapSchema, emptyParamsSchema } from "./schemas";
import { z } from "zod";

export const systemRouter = defineRouter({
  health: defineMethod({
    auth: "public",
    readOnly: true,
    summary: "Service health; administrators also see queue and release counts.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      ok: z.literal(true),
      jobs: countMapSchema.optional(),
      releases: countMapSchema.optional(),
      queueSize: z.number().int().nonnegative().optional(),
    }),
  }),

  server: defineMethod({
    auth: "public",
    readOnly: true,
    summary: "Server runtime metadata (name, runtime, uptime, time).",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      name: z.literal("podible-backend"),
      runtime: z.literal("bun"),
      uptimeMs: z.number().nonnegative(),
      now: z.string(),
    }),
  }),
});
