import { audioEditionSchema, type AudioEdition, type PerformanceConstraints } from "@podible/books/performance";
import type { AssetFileRow, AssetRow, JobRow, ManifestationRow, ReleaseRow } from "../app-types";
import { bookOutcome, jobActive } from "../job-outcome";
import { ApplicationError } from "./error";

type BookLookup = { bookExists(): boolean };

function requireBook(d: BookLookup) {
  if (!d.bookExists()) throw new ApplicationError(-32000, "Book not found", { error: "not_found" });
}

type Status = {
  edition: AudioEdition;
  status: "idle" | "queued" | "searching" | "importing" | "ready" | "no_match" | "failed";
  jobId: number | null;
  manifestationId: number | null;
};

type Performance = { bookId: number } & PerformanceConstraints;
type EditionReads = BookLookup & {
  configured(): boolean;
  status(edition: AudioEdition, spec: PerformanceConstraints): Status;
};

export function audioEditionRequests(d: EditionReads, { bookId, ...spec }: Performance) {
  requireBook(d);
  return {
    enabled: d.configured(),
    requests: audioEditionSchema.options.map(edition => d.status(edition, spec)),
  };
}

type EditionRequest = BookLookup & {
  configured(): boolean;
  requestPerformance(edition: AudioEdition, spec: PerformanceConstraints): Status;
};

export function requestAudioEdition(d: EditionRequest, { bookId, edition, ...spec }: Performance & { edition: AudioEdition }) {
  requireBook(d);
  if (!d.configured()) throw new ApplicationError(-32602, "Targeted audiobook search is not configured");
  return d.requestPerformance(edition, spec);
}

type Analysis = {
  status: string;
  source: string;
  algorithmVersion: string;
  resolvedBoundaries: number;
  totalBoundaries: number;
  hasChapters: boolean;
  error: string | null;
  curationStatus: string | null;
  budget: string | null;
  unresolvedCount: number;
  unresolvedNodes: { title: string; failureKind: string; expectedStartTime: number | null; errors: string[] }[];
  eventLogPath: string | null;
  traceDir: string | null;
};

type Diagnostics = BookLookup & {
  manifestations(): Pick<ManifestationRow, "id" | "kind" | "label" | "edition_note" | "selection_note" |
    "language" | "duration_ms" | "total_size" | "preferred_score">[];
  analysis(id: number): Analysis | null;
  assets(id: number): Pick<AssetRow, "id" | "kind" | "mime" | "sequence_in_manifestation" | "import_note" | "source_release_id">[];
  release(id: number): Pick<ReleaseRow, "id" | "title" | "provider" | "status"> | null;
  files(id: number): Pick<AssetFileRow, "id" | "path" | "source_path" | "size" | "duration_ms">[];
};

export function bookDiagnostics(d: Diagnostics) {
  requireBook(d);
  return {
    manifestations: d.manifestations().map(edition => ({
      id: edition.id,
      kind: edition.kind,
      label: edition.label,
      editionNote: edition.edition_note,
      selectionNote: edition.selection_note,
      language: edition.language,
      durationMs: edition.duration_ms,
      sizeBytes: edition.total_size,
      preferredScore: edition.preferred_score,
      analysis: d.analysis(edition.id),
      containers: d.assets(edition.id).map(asset => ({
        id: asset.id,
        kind: asset.kind,
        mimeType: asset.mime,
        sequence: asset.sequence_in_manifestation,
        importNote: asset.import_note,
        release: asset.source_release_id ? d.release(asset.source_release_id) : null,
        files: d.files(asset.id).map(file => ({
          id: file.id,
          path: file.path,
          sourcePath: file.source_path,
          sizeBytes: file.size,
          durationMs: file.duration_ms,
        })),
      })),
    })),
  };
}

type Activity = BookLookup & {
  activity(): {
    jobs: Pick<JobRow, "id" | "type" | "status" | "updated_at" | "error" | "next_run_at">[];
    activeAcquisition: boolean;
    activeDownload: boolean;
  };
  waiting(ids: number[]): Set<number>;
  canWatch(): boolean;
};

export function bookActivity(d: Activity) {
  requireBook(d);
  const { jobs, activeAcquisition, activeDownload } = d.activity();
  const waiting = d.waiting(jobs.filter(job => job.type === "acquire" && jobActive(job.status)).map(job => job.id));
  return {
    activeAcquisition,
    watchDownload: activeDownload && d.canWatch(),
    jobs: jobs.map(job => ({
      id: job.id,
      type: job.type,
      status: job.status,
      ...bookOutcome(job, waiting.has(job.id)),
      updatedAt: job.updated_at,
    })),
  };
}

type EditionOptions = BookLookup & {
  origin: string;
  options(): {
    manifestation: Pick<ManifestationRow, "id" | "kind" | "label" | "edition_note">;
    containers: Pick<AssetRow, "id" | "source_release_id" | "manifestation_id" | "mime" | "total_size">[];
  }[];
};

export function bookEditions(d: EditionOptions) {
  requireBook(d);
  const options = d.options();
  return {
    audio: options
      .filter(({ manifestation }) => manifestation.kind === "audio")
      .map(({ manifestation: edition, containers }) => ({
        manifestationId: edition.id,
        releaseIds: Array.from(
          new Set(
            containers.flatMap((asset) =>
                asset.source_release_id ? [asset.source_release_id] : [],
              ),
          ),
        ),
      })),
    ebooks: options
      .filter(({ manifestation }) => manifestation.kind === "ebook")
      .flatMap(({ containers }) => containers)
      .filter(
        (asset) =>
          asset.mime === "application/epub+zip" ||
          asset.mime === "application/pdf",
      )
      .map((asset) => {
        const manifestation = options.find(entry => entry.manifestation.id === asset.manifestation_id)?.manifestation;
        return {
          assetId: asset.id,
          manifestationId: asset.manifestation_id,
          releaseId: asset.source_release_id,
          label:
            manifestation?.label ||
            (asset.mime === "application/pdf"
              ? "PDF edition"
              : "EPUB edition"),
          editionNote: manifestation?.edition_note ?? null,
          mimeType: asset.mime,
          sizeBytes: asset.total_size,
          downloadUrl: new URL(`/ebook/${asset.id}`, d.origin).href,
        };
      }),
  };
}

type Chapters = {
  target(): { bookId: number; kind: string } | null;
  chapters(): Promise<{ startTime: number; title: string }[] | null>;
};

export async function previewChapters(d: Chapters, input: { bookId: number; manifestationId: number }) {
  const target = d.target();
  if (!target || target.bookId !== input.bookId || target.kind !== "audio") {
    throw new ApplicationError(-32000, "Audio edition not found", { error: "not_found" });
  }
  return { chapters: await d.chapters() ?? [] };
}
