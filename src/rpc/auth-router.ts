import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { emptyParamsSchema, nonEmptyStringSchema, okResultSchema, profileSchema, userProfileSchema } from "./schemas";

export const helpMethod = defineMethod({
  auth: "public",
  readOnly: true,
  summary: "List available RPC methods with read-only flags and auth levels.",
  paramsSchema: emptyParamsSchema,
  resultSchema: z.object({
    name: z.string(),
    version: z.string(),
    methodCount: z.number().int().nonnegative(),
    methods: z.array(
      z.object({
        name: z.string(),
        readOnly: z.boolean(),
        auth: z.enum(["public", "user", "admin"]).nullable(),
        description: z.string().nullable(),
      })
    ),
  }),
});

export const authRouter = defineRouter({
  beginAppLogin: defineMethod({
    auth: "public",
    summary: "Create a short-lived app login attempt and return a browser authorize URL.",
    paramsSchema: emptyParamsSchema.extend({
      redirectUri: nonEmptyStringSchema,
    }),
    resultSchema: z.object({
      attemptId: z.string(),
      state: z.string(),
      authorizeUrl: z.string().url(),
      expiresAt: z.string(),
    }),
  }),

  exchange: defineMethod({
    auth: "public",
    summary: "Exchange a one-time app auth code for a Podible bearer token.",
    paramsSchema: emptyParamsSchema.extend({
      code: nonEmptyStringSchema,
    }),
    resultSchema: z.object({
      accessToken: z.string(),
      expiresAt: z.string().nullable(),
      user: userProfileSchema,
    }),
  }),

  me: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Return the current authenticated user and session metadata.",
    paramsSchema: emptyParamsSchema,
    resultSchema: profileSchema,
  }),

  logout: defineMethod({
    auth: "user",
    summary: "Invalidate the current authenticated session.",
    paramsSchema: emptyParamsSchema,
    resultSchema: okResultSchema,
  }),
});
