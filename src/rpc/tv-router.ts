import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery, userMutation, userQuery } from "./framework";
import { tvCatalogEntrySchema } from "../tv/types";
import { tvSearchResultSchema, tvSeriesDetailsSchema, tvSpecialEpisodeKeySchema, tvSpecialSchema } from "../tv/catalog";
import { tvRequestSelectionSchema } from "../tv/service";
import { episodeStatesSchema, tvRequestProgressSchema } from "../tv/request-progress";

const id = z.number().int().positive();
const empty = z.object({}).strict();
const view = z.object({
  requestId: id, targetId: id, entryId: id, externalRequestId: id.nullable(),
  entry: tvCatalogEntrySchema, requestedEpisodes: z.number().int().nonnegative(),
  availableEpisodes: z.number().int().nonnegative(), futureEpisodes: z.number().int().nonnegative(),
  withdrawn: z.boolean(), intentionallyAbsent: z.boolean(),
  seasonNumbers: z.array(z.number().int().nonnegative()),
  specialEpisodeKeys: z.array(tvSpecialEpisodeKeySchema),
  progress: tvRequestProgressSchema,
  acquisitions: z.array(z.object({
    id, jobId: id.nullable(), status: z.string(),
    error: z.string().nullable(), reason: z.string(), decision: z.unknown(),
  })),
  events: z.array(z.object({ stage: z.string(), message: z.string(), createdAt: z.string() })),
});
const requestParams = z.strictObject({ requestId: id });
const requestResult = z.object({ request: view });
const jobResult = z.object({ jobId: id });
const catalogStatus = z.object({ configured: z.boolean(), unavailableReason: z.string().nullable() });

export const tvRouter = defineRouter({
  search: defineMethod(userQuery, "Discover TV works using the shared TMDB credential.",
    z.object({ query: z.string().trim().min(1).max(200) }).strict(),
    catalogStatus.extend({ results: z.array(tvSearchResultSchema) })
  ),
  details: defineMethod(userQuery, "Read a TV work, canonical seasons, and individually requestable specials.",
    z.object({ tmdbId: id }).strict(),
    catalogStatus.extend({
      series: tvSeriesDetailsSchema.nullable(),
      showId: id.nullable(),
      seasons: z.array(z.object({ number: z.number(), available: z.number(), requested: z.boolean() })),
      specials: z.array(tvSpecialSchema.extend({ available: z.boolean(), requested: z.boolean() })),
    })
  ),
  request: defineMethod(userMutation, "Request whole canonical regular seasons and/or exact verified TVDB specials.",
    tvRequestSelectionSchema, requestResult),
  myRequests: defineMethod(userQuery, "Read only the current user's TV requests and safe progress.",
    empty, z.object({ requests: z.array(view) })),
  requestCards: defineMethod(userQuery, "Read compact TV cards without hydrating episodes or job histories.",
    empty,
    z.object({ requests: z.array(z.object({
      requestId: id, entryId: id,
      entry: tvCatalogEntrySchema.pick({ key: true, title: true, year: true, posterUrl: true, tmdbId: true }),
      requestedEpisodes: z.number(), availableEpisodes: z.number(), futureEpisodes: z.number(),
      intentionallyAbsent: z.boolean(), seasonNumbers: z.array(z.number()),
      episodeStates: episodeStatesSchema,
      acquisitions: z.array(z.object({ status: z.string() })),
    })) })
  ),
  myRequest: defineMethod(userQuery, "Read one of the current user's TV requests.",
    requestParams, requestResult),
  withdraw: defineMethod(userMutation, "Withdraw only the current user's request, preserving media and other demand.",
    requestParams, requestResult),
  retryMyRequest: defineMethod(userMutation,
    "Search missing aired episodes in the current user's active request; optionally scope to one episode.",
    requestParams.extend({ episodeId: id.optional() }), requestResult),
  status: defineMethod(adminQuery, "Inspect independent TV acquisition and its no-backfill activation boundary.",
    empty,
    z.object({ configured: z.boolean(), plexSectionId: z.string(), baselineId: z.number().nullable(), cursor: z.string().nullable(),
      lastSync: z.object({ jobId: id, status: z.string() }).nullable() })
  ),
  list: defineMethod(adminQuery, "Read actual independent TV requests, episode coverage and acquisition evidence.",
    z.object({ limit: z.number().int().min(1).max(100).default(25) }).strict(),
    z.object({ items: z.array(view) })
  ),
  get: defineMethod(adminQuery, "Inspect one independent TV request.",
    requestParams, view),
  sync: defineMethod(adminMutation, "Consume new approved Seerr TV requests; activation never downloads existing requests.",
    empty, jobResult),
  backfill: defineMethod(adminMutation,
    "Explicitly acquire all episodes in approved seasons from historical Seerr TV requests, retaining future intent.",
    z.object({ backfillRequestIds: z.array(id).min(1).max(5) }).strict(), jobResult),
  retry: defineMethod(adminMutation,
    "Explicitly re-request/recover TV seasons without deleting current episodes or seed data.",
    requestParams, z.object({ acquisitionId: id })),
});
