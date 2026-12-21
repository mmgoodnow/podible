import type { Selectable } from "@podible/database";
import type { DB } from "@podible/database/schema";
import type { z } from "zod";
import type {
  assetRowSchema, bookSeriesMembershipSchema, downloadViewSchema, jobRowSchema, libraryBookSchema, releaseRowSchema,
} from "./book-contracts";

export type MediaType = import("@podible/application/formats").BookFormat;

export type ReleaseStatus = ReleaseRow["status"];

export type JobType = (typeof import("./job-types").JOB_TYPES)[number];

export type JobStatus = JobRow["status"];

type AnalysisStatus = "pending" | "succeeded" | "failed";


export type AuthProvider = "plex" | "local";
export type SessionKind = "browser" | "app";

export type PlexJwk = {
  kty: "OKP";
  crv: "Ed25519";
  x: string;
  kid: string;
  alg: "EdDSA";
  use?: "sig";
};

// Keep the projection explicit: schema additions must not expand host contracts.
type Row<Table extends keyof DB, Column extends keyof Selectable<DB[Table]>> =
  Pick<Selectable<DB[Table]>, Column>;

export type BookRow = Row<"books",
  "id" | "title" | "author" | "cover_path" | "duration_ms" | "word_count" | "added_by_user_id" |
  "added_at" | "updated_at" | "published_at" | "description" | "description_html" | "language" |
  "identifiers_json" | "series_json" | "openlibrary_metadata_version" | "openlibrary_hydrated_at">;

export type BookSeriesMembership = z.output<typeof bookSeriesMembershipSchema>;
export type LibraryBook = z.output<typeof libraryBookSchema>;
export type ReleaseRow = z.output<typeof releaseRowSchema>;
export type DownloadView = z.output<typeof downloadViewSchema>;

export type ReleaseSearchRow = Row<"release_searches",
  "id" | "user_id" | "book_id" | "media_type" | "query" | "results_json" | "expires_at" | "created_at"> &
  { id: string; media_type: MediaType };

export type AssetRow = z.output<typeof assetRowSchema> & {
  manifestation_id: number | null;
  /** Query projection, not an assets column. Negative preferences are staged upgrades. */
  manifestation_preferred_score?: number;
  sequence_in_manifestation: number;
  import_note: string | null;
};

export type ManifestationKind = MediaType;

export type ManifestationRow = {
  id: number;
  book_id: number;
  kind: ManifestationKind;
  label: string | null;
  edition_note: string | null;
  selection_note: string | null;
  language: string | null;
  duration_ms: number | null;
  total_size: number;
  preferred_score: number;
  created_at: string;
  updated_at: string;
};

export type AssetFileRow = {
  id: number;
  asset_id: number;
  path: string;
  source_path: string | null;
  // Stable fingerprint identity, retained when storage paths are relocated.
  identity_path?: string | null;
  size: number;
  start: number;
  end: number;
  duration_ms: number;
  title: string | null;
  updated_at: string;
};

// Historical download rows are readable, but not accepted by the RPC job codec.
export type JobRow = Omit<z.output<typeof jobRowSchema>, "type"> & { type: import("./job-types").ReadableJobType | "download" };

type AnalysisColumns = "manifestation_id" | "status" | "source" | "algorithm_version" | "fingerprint" | "error" | "updated_at";

export type ChapterAnalysisRow = Row<"chapter_analysis", AnalysisColumns |
  "chapters_json" | "debug_json" | "resolved_boundary_count" | "total_boundary_count"> & { status: AnalysisStatus };

export type ManifestationTranscriptRow = Row<"manifestation_transcripts", AnalysisColumns | "transcript_path"> &
  { status: AnalysisStatus };

export type UserRow = Row<"users",
  "id" | "provider" | "provider_user_id" | "username" | "display_name" | "thumb_url" | "is_admin" |
  "created_at" | "updated_at"> & { provider: AuthProvider };

export type SessionRow = Row<"sessions",
  "id" | "user_id" | "kind" | "token_hash" | "expires_at" | "created_at" | "last_seen_at"> &
  { kind: SessionKind };

export type SessionWithUserRow = SessionRow & Pick<UserRow,
  "provider" | "provider_user_id" | "username" | "display_name" | "thumb_url" | "is_admin">;
