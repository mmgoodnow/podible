import { z } from "zod";
import { bookFormats } from "@podible/application/formats";
import { READABLE_JOB_TYPES } from "./job-types";

export const positiveIntSchema = z.coerce.number().int().positive();
export const mediaSchema = z.enum(bookFormats);
export const jobTypeSchema = z.enum(READABLE_JOB_TYPES);
export const stringRecordSchema = z.record(z.string(), z.string());

const availability = ["wanted", "snatched", "downloading", "downloaded", "imported", "error"] as const;
const formatStatus = z.enum(availability);

export const bookSeriesMembershipSchema = z.object({
  key: z.string().nullable(),
  name: z.string(),
  position: z.string().nullable(),
});

export const libraryBookSchema = z.object({
  id: positiveIntSchema,
  title: z.string(),
  author: z.string(),
  coverUrl: z.string().nullable(),
  durationMs: z.number().int().nullable(),
  wordCount: z.number().int().nullable(),
  addedByUserId: z.number().int().positive().nullable(),
  addedByUser: z
    .object({
      id: positiveIntSchema,
      username: z.string(),
      displayName: z.string().nullable(),
      thumbUrl: z.string().nullable(),
    })
    .nullable(),
  addedAt: z.string(),
  updatedAt: z.string(),
  publishedAt: z.string().nullable(),
  description: z.string().nullable(),
  descriptionHtml: z.string().nullable(),
  language: z.string().nullable(),
  identifiers: stringRecordSchema,
  series: z.array(bookSeriesMembershipSchema),
  audioStatus: formatStatus,
  ebookStatus: formatStatus,
  status: z.enum([...availability, "partial"]),
  fullPseudoProgress: z.number(),
});

export const releaseRowSchema = z.object({
  id: positiveIntSchema,
  book_id: positiveIntSchema,
  provider: z.string(),
  provider_guid: z.string().nullable(),
  title: z.string(),
  media_type: mediaSchema,
  info_hash: z.string(),
  size_bytes: z.number().int().nullable(),
  url: z.string(),
  snatched_at: z.string(),
  status: z.enum(["snatched", "downloading", "downloaded", "imported", "failed", "cancelled"]),
  error: z.string().nullable(),
  updated_at: z.string(),
});

export const assetRowSchema = z.object({
  id: positiveIntSchema,
  book_id: positiveIntSchema,
  kind: z.enum(["single", "multi"]),
  mime: z.string(),
  total_size: z.number().int().nonnegative(),
  duration_ms: z.number().int().nullable(),
  source_release_id: z.number().int().positive().nullable(),
  created_at: z.string(),
  updated_at: z.string(),
});

export const jobRowSchema = z.object({
  id: positiveIntSchema,
  type: jobTypeSchema,
  status: z.enum(["queued", "running", "succeeded", "failed", "cancelled"]),
  book_id: z.number().int().positive().nullable(),
  book_title: z.string().nullable().optional(),
  release_id: z.number().int().positive().nullable(),
  payload_json: z.string().nullable(),
  error: z.string().nullable(),
  attempt_count: z.number().int().nonnegative(),
  max_attempts: z.number().int().positive(),
  next_run_at: z.string().nullable(),
  created_at: z.string(),
  updated_at: z.string(),
});

export const downloadViewSchema = z.object({
  // Acquisitions own transfers directly. Only historical writers have a contribution.
  contribution_id: positiveIntSchema.nullable(),
  registration_id: positiveIntSchema.nullable(),
  part: z.number().int().nonnegative(),
  stage: z.string().nullable(),
  current: z.boolean(),
  job_id: positiveIntSchema,
  job_type: jobTypeSchema,
  job_status: jobRowSchema.shape.status,
  job_error: z.string().nullable(),
  release_id: positiveIntSchema,
  release_status: releaseRowSchema.shape.status,
  release_error: z.string().nullable(),
  media_type: mediaSchema.nullable(),
  info_hash: z.string().nullable(),
  book_id: z.number().int().positive().nullable(),
});

const libraryPlaybackAudioSchema = z.object({
  recordingKey: z.string().optional(),
  manifestationId: positiveIntSchema,
  label: z.string().nullable(),
  editionNote: z.string().nullable(),
  streamUrl: z.string(),
  chaptersUrl: z.string(),
  transcriptUrl: z.string().nullable(),
  mimeType: z.string(),
  durationMs: z.number().int().nullable(),
  sizeBytes: z.number().int().nonnegative(),
});

export const libraryPlaybackSchema = z.object({
  audio: libraryPlaybackAudioSchema.nullable(),
  audioOptions: z.array(libraryPlaybackAudioSchema),
  ebook: z
    .object({
      assetId: positiveIntSchema,
      downloadUrl: z.string(),
      mimeType: z.string(),
      sizeBytes: z.number().int().nonnegative(),
    })
    .nullable(),
});

export const libraryBookWithPlaybackSchema = libraryBookSchema.extend({
  playback: libraryPlaybackSchema,
});

export const importInspectionFileSchema = z.object({
  sourcePath: z.string(),
  relativePath: z.string(),
  ext: z.string(),
  size: z.number().int().nonnegative(),
  mtimeMs: z.number().nonnegative(),
  supportedAudio: z.boolean(),
  supportedEbook: z.boolean(),
});

export const openLibraryCandidateSchema = z.object({
  openLibraryKey: z.string(),
  title: z.string(),
  author: z.string(),
  publishedAt: z.string().optional(),
  language: z.string().optional(),
  coverId: z.number().int().positive().optional(),
  coverEditionKey: z.string().regex(/^OL\d+M$/).optional(),
  editionTitle: z.string().optional(),
  identifiers: stringRecordSchema,
  series: z.array(bookSeriesMembershipSchema),
});

export const openLibraryCoverCandidateSchema = z.object({
  coverId: positiveIntSchema,
  coverUrl: z.string(),
  source: z.enum(["work", "edition"]),
  openLibraryKey: z.string(),
  editionKey: z.string().optional(),
  title: z.string().optional(),
  publishDate: z.string().optional(),
  publisher: z.string().optional(),
  language: z.string().optional(),
  isbn: z.string().optional(),
});

export const downloadProgressSchema = z.object({
  bytesDone: z.number().int().nullable(),
  sizeBytes: z.number().int().nullable(),
  leftBytes: z.number().int().nullable(),
  downRate: z.number().int().nullable(),
  fraction: z.number().nullable(),
  percent: z.number().int().nullable(),
});

export const downloadRpcViewSchema = downloadViewSchema.extend({
  fullPseudoProgress: z.number(),
  downloadProgress: downloadProgressSchema.optional(),
});
