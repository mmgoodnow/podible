import { libraryFormats } from "@podible/application/formats";
import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { appSettingsSchema, emptyParamsSchema } from "./schemas";

const notifications = appSettingsSchema.shape.notifications;
const updateSettingsSchema = appSettingsSchema.extend({
  notifications: notifications.extend({
    email: notifications.shape.email.optional(),
    pushover: notifications.shape.pushover.partial({ lifecycleEnabled: true }),
  }),
});

export const settingsRouter = defineRouter({
  indexers: defineMethod(adminQuery, "List discovered Prowlarr indexers without endpoints or credentials.",
    emptyParamsSchema,
    z.object({
      state: z.enum(["not-configured", "available", "unavailable"]),
      indexers: z.array(z.object({
        id: z.number(), name: z.string(),
        search: z.array(z.enum(libraryFormats)),
        feeds: z.array(z.enum(libraryFormats)),
        retryAt: z.number().nullable(),
      })),
      duplicates: z.array(z.object({ index: z.number(), name: z.string() })),
    })
  ),
  get: defineMethod(adminQuery, "Read current application settings.", emptyParamsSchema, appSettingsSchema),

  update: defineMethod(adminMutation, "Replace application settings.",
    emptyParamsSchema.extend({
      settings: updateSettingsSchema,
    }),
    appSettingsSchema
  ),
});
