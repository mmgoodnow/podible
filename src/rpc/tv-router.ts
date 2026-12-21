import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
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
  acquisitions: z.array(z.object({ id, jobId: id.nullable(), status: z.string(), error: z.string().nullable(), reason: z.string(), decision: z.unknown() })),
  events: z.array(z.object({ stage: z.string(), message: z.string(), createdAt: z.string() })),
});

export const tvRouter = defineRouter({
  search: defineMethod({ auth: "user", readOnly: true, summary: "Discover TV works using the shared TMDB credential.",
    paramsSchema: z.object({ query: z.string().trim().min(1).max(200) }).strict(),
    resultSchema: z.object({ configured: z.boolean(), unavailableReason: z.string().nullable(), results: z.array(tvSearchResultSchema) }),
  }),
  details: defineMethod({ auth: "user", readOnly: true, summary: "Read a TV work, canonical seasons, and individually requestable specials.",
    paramsSchema: z.object({ tmdbId: id }).strict(),
    resultSchema: z.object({ configured: z.boolean(), unavailableReason: z.string().nullable(), series: tvSeriesDetailsSchema.nullable(),
      showId: id.nullable(), seasons: z.array(z.object({ number: z.number(), available: z.number(), requested: z.boolean() })),
      specials: z.array(tvSpecialSchema.extend({ available: z.boolean(), requested: z.boolean() })) }),
  }),
  request: defineMethod({ auth: "user", summary: "Request whole canonical regular seasons and/or exact verified TVDB specials.",
    paramsSchema: tvRequestSelectionSchema,
    resultSchema: z.object({ request: view }),
  }),
  myRequests: defineMethod({ auth: "user", readOnly: true, summary: "Read only the current user's TV requests and safe progress.",
    paramsSchema: empty, resultSchema: z.object({ requests: z.array(view) }),
  }),
  requestCards: defineMethod({ auth: "user", readOnly: true, summary: "Read compact TV cards without hydrating episodes or job histories.",
    paramsSchema: empty, resultSchema: z.object({ requests: z.array(z.object({
      requestId: id, entryId: id, entry: tvCatalogEntrySchema.pick({ key: true, title: true, year: true, posterUrl: true, tmdbId: true }),
      requestedEpisodes: z.number(), availableEpisodes: z.number(), futureEpisodes: z.number(),
      intentionallyAbsent: z.boolean(), seasonNumbers: z.array(z.number()),
      episodeStates: episodeStatesSchema,
      acquisitions: z.array(z.object({ status: z.string() })),
    })) }),
  }),
  myRequest: defineMethod({ auth: "user", readOnly: true, summary: "Read one of the current user's TV requests.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: z.object({ request: view }),
  }),
  withdraw: defineMethod({ auth: "user", summary: "Withdraw only the current user's request, preserving media and other demand.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: z.object({ request: view }),
  }),
  retryMyRequest: defineMethod({ auth: "user", summary: "Search missing aired episodes in the current user's active request; optionally scope to one episode.",
    paramsSchema: z.object({ requestId: id, episodeId: id.optional() }).strict(), resultSchema: z.object({ request: view }),
  }),
  status: defineMethod({ auth: "admin", readOnly: true, summary: "Inspect independent TV acquisition and its no-backfill activation boundary.",
    paramsSchema: empty,
    resultSchema: z.object({ configured: z.boolean(), plexSectionId: z.string(), baselineId: z.number().nullable(), cursor: z.string().nullable(),
      lastSync: z.object({ jobId: id, status: z.string() }).nullable() }),
  }),
  list: defineMethod({ auth: "admin", readOnly: true, summary: "Read actual independent TV requests, episode coverage and acquisition evidence.",
    paramsSchema: z.object({ limit: z.number().int().min(1).max(100).default(25) }).strict(), resultSchema: z.object({ items: z.array(view) }),
  }),
  get: defineMethod({ auth: "admin", readOnly: true, summary: "Inspect one independent TV request.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: view,
  }),
  sync: defineMethod({ auth: "admin", summary: "Consume new approved Seerr TV requests; activation never downloads existing requests.",
    paramsSchema: empty, resultSchema: z.object({ jobId: id }) }),
  backfill: defineMethod({ auth: "admin", summary: "Explicitly acquire all episodes in approved seasons from historical Seerr TV requests, retaining future intent.",
    paramsSchema: z.object({ backfillRequestIds: z.array(id).min(1).max(5) }).strict(),
    resultSchema: z.object({ jobId: id }) }),
  retry: defineMethod({ auth: "admin", summary: "Explicitly re-request/recover TV seasons without deleting current episodes or seed data.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: z.object({ jobId: id }),
  }),
});
