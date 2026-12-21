import { z } from "zod";

import { bookFormats } from "@podible/application/formats";
import { mediaSchema, positiveIntSchema } from "../book-contracts";
export {
  assetRowSchema, bookSeriesMembershipSchema, jobRowSchema, jobTypeSchema, libraryBookSchema, mediaSchema,
  positiveIntSchema, releaseRowSchema, stringRecordSchema, downloadProgressSchema, downloadRpcViewSchema,
  libraryPlaybackSchema, libraryBookWithPlaybackSchema, importInspectionFileSchema,
  openLibraryCandidateSchema, openLibraryCoverCandidateSchema,
} from "../book-contracts";
export { appSettingsSchema } from "@podible/application/settings-schema";

const emptyToUndefined = (value: unknown) => {
  if (value === undefined || value === null || value === "") return undefined;
  return value;
};

const booleanishSchema = z.union([
  z.boolean(),
  z.enum(["true", "false"]).transform((value) => value === "true"),
]);

function optionalArray(value: unknown) {
  const normalized = emptyToUndefined(value);
  if (normalized === undefined) return undefined;
  return Array.isArray(normalized) ? normalized : [normalized];
}

export const emptyParamsSchema = z.object({}).catchall(z.unknown());
export const nonEmptyStringSchema = z.string().trim().min(1);
export const optionalStringSchema = z.preprocess(emptyToUndefined, z.string().optional());
export const stringArraySchema = z.array(nonEmptyStringSchema);
export const optionalStringArraySchema = z.preprocess(optionalArray, stringArraySchema.optional());

export const optionalPositiveIntSchema = z.preprocess(emptyToUndefined, positiveIntSchema.optional());
export const positiveIntArraySchema = z.array(positiveIntSchema);
export const optionalPositiveIntArraySchema = z.preprocess(optionalArray, positiveIntArraySchema.optional());

export const optionalBooleanSchema = z.preprocess(emptyToUndefined, booleanishSchema.optional());
export const limitSchema = z.preprocess(emptyToUndefined, z.coerce.number().int().positive().max(200).optional()).transform((value) => value ?? 50);

export const mediaSelectionSchema = z
  .preprocess(value => optionalArray(value) ?? bookFormats, z.array(mediaSchema).min(1))
  .transform((value) => Array.from(new Set(value)));

export const countMapSchema = z.record(z.string(), z.number().int().nonnegative());
export const anyObjectSchema = z.object({}).passthrough();
export const okResultSchema = z.object({ ok: z.literal(true) });
export const jobIdResultSchema = z.object({ jobId: positiveIntSchema });
export const decisionModeSchema = z.enum(["deterministic", "agent"]);
export const decisionTriggerSchema = z.enum(["none", "forced", "prior_failure", "low_confidence"]);

export const torznabResultSchema = z.object({
  title: z.string(),
  provider: z.string(),
  mediaType: mediaSchema,
  sizeBytes: z.number().int().nullable(),
  url: z.string(),
  guid: z.string().nullable(),
  infoHash: z.string().nullable(),
  seeders: z.number().int().nullable(),
  leechers: z.number().int().nullable(),
  raw: anyObjectSchema,
});

const decision = {
  confidence: z.number(),
  mode: decisionModeSchema,
  trigger: decisionTriggerSchema,
  reason: z.string(),
  error: z.string().nullable(),
};

export const searchSelectionDecisionSchema = z.object({
  selections: z.array(
    z.object({
      manifestation: z.object({
        label: z.string().nullable(),
        editionNote: z.string().nullable(),
        language: z.string().nullable(),
      }),
      parts: z.array(torznabResultSchema),
    })
  ),
  ...decision,
});

export const manualImportSelectionDecisionSchema = z.object({
  selectedPaths: z.array(z.string()),
  ...decision,
});

export const userProfileSchema = z.object({
  id: positiveIntSchema,
  provider: z.enum(["plex", "local"]),
  username: z.string(),
  displayName: z.string().nullable(),
  thumbUrl: z.string().nullable(),
  isAdmin: z.boolean(),
});

export const sessionSummarySchema = z.object({
  kind: z.enum(["browser", "app"]),
  expiresAt: z.string().nullable(),
});

export const profileSchema = z.object({ user: userProfileSchema, session: sessionSummarySchema });
