import { libraryFormats } from "@podible/application/formats";
import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { appSettingsSchema, emptyParamsSchema } from "./schemas";

const notifications = appSettingsSchema.shape.notifications;
const updateSettingsSchema = appSettingsSchema.extend({
  notifications: notifications.extend({
    email: notifications.shape.email.optional(),
    pushover: notifications.shape.pushover.partial({ lifecycleEnabled: true }),
  }),
});

export const settingsRouter = defineRouter({
  indexers: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "List discovered Prowlarr indexers without endpoints or credentials.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      state: z.enum(["not-configured", "available", "unavailable"]),
      indexers: z.array(z.object({
        id: z.number(), name: z.string(),
        search: z.array(z.enum(libraryFormats)),
        feeds: z.array(z.enum(libraryFormats)),
        retryAt: z.number().nullable(),
      })),
      duplicates: z.array(z.object({ index: z.number(), name: z.string() })),
    }),
  }),
  get: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Read current application settings.",
    paramsSchema: emptyParamsSchema,
    resultSchema: appSettingsSchema,
  }),

  update: defineMethod({
    auth: "admin",
    summary: "Replace application settings.",
    paramsSchema: emptyParamsSchema.extend({
      settings: updateSettingsSchema,
    }),
    resultSchema: appSettingsSchema,
  }),
});
