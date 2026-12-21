import { z } from "zod";
import { defineMethod, defineRouter, publicMutation, publicQuery, userMutation, userQuery } from "./framework";
import { emptyParamsSchema, nonEmptyStringSchema, okResultSchema, profileSchema, userProfileSchema } from "./schemas";

export const helpMethod = defineMethod(publicQuery, "List available RPC methods with read-only flags and auth levels.",
  emptyParamsSchema,
  z.object({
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
  })
);

export const authRouter = defineRouter({
  beginAppLogin: defineMethod(publicMutation, "Create a short-lived app login attempt and return a browser authorize URL.",
    emptyParamsSchema.extend({
      redirectUri: nonEmptyStringSchema,
    }),
    z.object({
      attemptId: z.string(),
      state: z.string(),
      authorizeUrl: z.string().url(),
      expiresAt: z.string(),
    })
  ),

  exchange: defineMethod(publicMutation, "Exchange a one-time app auth code for a Podible bearer token.",
    emptyParamsSchema.extend({
      code: nonEmptyStringSchema,
    }),
    z.object({
      accessToken: z.string(),
      expiresAt: z.string().nullable(),
      user: userProfileSchema,
    })
  ),

  me: defineMethod(userQuery, "Return the current authenticated user and session metadata.",
    emptyParamsSchema, profileSchema),

  logout: defineMethod(userMutation, "Invalidate the current authenticated session.",
    emptyParamsSchema, okResultSchema),
});
