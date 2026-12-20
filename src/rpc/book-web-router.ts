import { bookOutcome, jobActive } from "../job-outcome";
import { z } from "zod";
import type { ChapterAnalysisRow } from "../app-types";
import { buildManifestationChapters } from "../library/media";
import { performanceFields, audioEditionSchema, audioEditionStatusSchema, queueAudioEditionRequest, readAudioEditionStatus } from "../library/audio-editions";
import { defineMethod, defineRouter } from "./framework";
import { positiveIntSchema } from "./schemas";
import { RpcError, type RpcContext } from "./shared";
import { canWatchTransfer } from "../runtime/acquisition-transfer";
import type { Access } from "../runtime/store-ports";

type BookLookup = { readonly catalog: Pick<Access<"catalog">["catalog"], "getBookRow"> };
type EditionReads = BookLookup & Access<"readSettings"> & {
  readonly assets: Pick<Access<"assets">["assets"], "editions">;
};
type Diagnostics = BookLookup & {
  readonly assets: Pick<Access<"assets">["assets"], "listManifestationsByBook" | "listAssetsByManifestation" | "getAssetFiles">;
  readonly chapters: Pick<Access<"chapters">["chapters"], "analysis">;
  readonly bookReleases: Pick<Access<"bookReleases">["bookReleases"], "get">;
};
type Activity = BookLookup & Access<"readBookActivity" | "jobWaits"> & Parameters<typeof canWatchTransfer>[0];
type EditionRequest = BookLookup & Access<"readSettings"> & Parameters<typeof queueAudioEditionRequest>[0];
export type BookWebStores = EditionReads & EditionRequest & Diagnostics & Activity
  & Parameters<typeof readAudioEditionStatus>[0]
  & Parameters<typeof buildManifestationChapters>[0];

const bookParams = z.object({ bookId: z.number().int().positive() });
const analysisSchema = z.object({
  status: z.string(),
  source: z.string(),
  algorithmVersion: z.string(),
  resolvedBoundaries: z.number(),
  totalBoundaries: z.number(),
  hasChapters: z.boolean(),
  error: z.string().nullable(),
  curationStatus: z.string().nullable(),
  budget: z.string().nullable(),
  unresolvedCount: z.number(),
  unresolvedNodes: z.array(z.object({
    title: z.string(),
    failureKind: z.string(),
    expectedStartTime: z.number().nullable(),
    errors: z.array(z.string()),
  })),
  eventLogPath: z.string().nullable(),
  traceDir: z.string().nullable(),
});

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}
function text(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value : null;
}
function number(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}
function analysisSummary(analysis: ChapterAnalysisRow | null) {
  if (!analysis) return null;
  let debug: Record<string, unknown> = {};
  try { debug = record(JSON.parse(analysis.debug_json ?? "{}")); } catch { /* Old debug reports may be incomplete. */ }
  const curation = record(debug.curation);
  const summary = record(curation.summary);
  const budget = record(summary.budget);
  const unresolved = Array.isArray(summary.unresolvedNodes) ? summary.unresolvedNodes : [];
  return {
    status: analysis.status,
    source: analysis.source,
    algorithmVersion: analysis.algorithm_version,
    resolvedBoundaries: analysis.resolved_boundary_count,
    totalBoundaries: analysis.total_boundary_count,
    hasChapters: Boolean(analysis.chapters_json),
    error: analysis.error,
    curationStatus: text(curation.status) ?? text(summary.status),
    budget: Object.keys(budget).length
      ? `${number(budget.agentCallsStarted) ?? "?"}/${number(budget.maxAgentCalls) ?? "?"} agent calls, ${number(budget.agentNodeTasksStarted) ?? "?"}/${number(budget.maxAgentNodeTasks) ?? "?"} hard nodes${budget.exhausted ? `; exhausted: ${text(budget.exhaustedReason) ?? "yes"}` : ""}`
      : null,
    unresolvedCount: unresolved.length,
    unresolvedNodes: unresolved.slice(0, 12).map((value) => {
      const node = record(value);
      return {
        title: text(node.title) ?? "Untitled",
        failureKind: text(node.failureKind) ?? "unknown",
        expectedStartTime: number(node.expectedStartTime),
        errors: Array.isArray(node.errors)
          ? node.errors.filter((error): error is string => typeof error === "string").slice(0, 3)
          : [],
      };
    }),
    eventLogPath: text(curation.eventLogPath),
    traceDir: text(curation.traceDir),
  };
}

export const bookWebRouter = defineRouter({
  audioEditionRequests: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Read safe acquisition status for the supported audiobook performances.",
    paramsSchema: bookParams.extend(performanceFields).strict(),
    resultSchema: z.object({ enabled: z.boolean(), requests: z.array(audioEditionStatusSchema) }),
    handler(ctx: RpcContext<EditionReads & Parameters<typeof readAudioEditionStatus>[0]>, { bookId,...spec }) {
      if (!ctx.repo.catalog.getBookRow(bookId)) throw new RpcError(-32000, "Book not found", { error: "not_found" });
      return {
        enabled: Boolean(ctx.repo.readSettings()?.agents.apiKey.trim()),
        requests: audioEditionSchema.options.map((edition) => readAudioEditionStatus(ctx.repo, bookId, edition,spec)),
      };
    },
  }),
  requestAudioEdition: defineMethod({
    auth: "user",
    summary: "Request a specific audiobook performance without replacing current playback.",
    paramsSchema: bookParams.extend({ edition: audioEditionSchema,...performanceFields }).strict(),
    resultSchema: audioEditionStatusSchema,
    handler(ctx: RpcContext<EditionRequest>, { bookId, edition,...spec }) {
      if (!ctx.repo.catalog.getBookRow(bookId)) throw new RpcError(-32000, "Book not found", { error: "not_found" });
      if (!ctx.repo.readSettings()?.agents.apiKey.trim())
        throw new RpcError(-32602, "Targeted audiobook search is not configured");
      return queueAudioEditionRequest(ctx.repo, bookId, edition,ctx.session!.user_id,spec);
    },
  }),
  diagnostics: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Inspect a book's manifestation tree and bounded curation diagnostics.",
    paramsSchema: bookParams,
    resultSchema: z.object({
      manifestations: z.array(z.object({
        id: positiveIntSchema,
        kind: z.enum(["audio", "ebook"]),
        label: z.string().nullable(),
        editionNote: z.string().nullable(),
        selectionNote: z.string().nullable(),
        language: z.string().nullable(),
        durationMs: z.number().nullable(),
        sizeBytes: z.number(),
        preferredScore: z.number(),
        analysis: analysisSchema.nullable(),
        containers: z.array(z.object({
          id: positiveIntSchema,
          kind: z.string(),
          mimeType: z.string(),
          sequence: z.number(),
          importNote: z.string().nullable(),
          release: z.object({
            id: positiveIntSchema,
            title: z.string(),
            provider: z.string(),
            status: z.string(),
          }).nullable(),
          files: z.array(z.object({
            id: positiveIntSchema,
            path: z.string(),
            sourcePath: z.string().nullable(),
            sizeBytes: z.number(),
            durationMs: z.number(),
          })),
        })),
      })),
    }),
    handler(ctx: RpcContext<Diagnostics>, { bookId }) {
      if (!ctx.repo.catalog.getBookRow(bookId))
        throw new RpcError(-32000, "Book not found", { error: "not_found" });
      return {
        manifestations: ctx.repo.assets.listManifestationsByBook(bookId).map((edition) => ({
          id: edition.id,
          kind: edition.kind,
          label: edition.label,
          editionNote: edition.edition_note,
          selectionNote: edition.selection_note,
          language: edition.language,
          durationMs: edition.duration_ms,
          sizeBytes: edition.total_size,
          preferredScore: edition.preferred_score,
          analysis: analysisSummary(ctx.repo.chapters.analysis(edition.id)),
          containers: ctx.repo.assets.listAssetsByManifestation(edition.id).map((asset) => {
            const release = asset.source_release_id ? ctx.repo.bookReleases.get(asset.source_release_id) : null;
            return {
              id: asset.id,
              kind: asset.kind,
              mimeType: asset.mime,
              sequence: asset.sequence_in_manifestation,
              importNote: asset.import_note,
              release: release ? { id: release.id, title: release.title, provider: release.provider, status: release.status } : null,
              files: ctx.repo.assets.getAssetFiles(asset.id).map((file) => ({
                id: file.id,
                path: file.path,
                sourcePath: file.source_path,
                sizeBytes: file.size,
                durationMs: file.duration_ms,
              })),
            };
          }),
        })),
      };
    },
  }),
  activity: defineMethod({
    auth: "user",
    readOnly: true,
    summary:
      "Show book acquisition progress without exposing provider credentials or logs.",
    paramsSchema: bookParams,
    resultSchema: z.object({
      activeAcquisition: z.boolean(),
      watchDownload: z.boolean(),
      jobs: z.array(
        z.object({
          id: positiveIntSchema,
          type: z.string(),
          status: z.enum([
            "queued",
            "running",
            "succeeded",
            "failed",
            "cancelled",
          ]),
          state: z.enum([
            "waiting_provider",
            "scheduled",
            "needs_attention",
            "failed",
            "queued",
            "running",
            "succeeded",
            "cancelled",
          ]),
          message: z.string(),
          nextRunAt: z.string().nullable(),
          updatedAt: z.string(),
        }),
      ),
    }),
    handler(ctx: RpcContext<Activity>, { bookId }) {
      if (!ctx.repo.catalog.getBookRow(bookId))
        throw new RpcError(-32000, "Book not found", { error: "not_found" });
      const { jobs, activeAcquisition,activeDownload } = ctx.repo.readBookActivity(bookId);
      const waits = ctx.repo.jobWaits(jobs.filter(job => job.type === "acquire" && jobActive(job.status)).map(job => job.id));
      return {
        activeAcquisition,
        watchDownload:activeDownload && canWatchTransfer(ctx.repo,ctx.session!.user_id,{media:"book",id:bookId}),
        jobs: jobs.map((job) => {
          return {
            id: job.id,
            type: job.type,
            status: job.status,
            ...bookOutcome(job, Boolean(waits.get(job.id)?.length)),
            updatedAt: job.updated_at,
          };
        }),
      };
    },
  }),
  editions: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List downloadable ebook editions with server-owned media URLs.",
    paramsSchema: bookParams,
    resultSchema: z.object({
      audio: z.array(
        z.object({
          manifestationId: positiveIntSchema,
          releaseIds: z.array(positiveIntSchema),
        }),
      ),
      ebooks: z.array(
        z.object({
          assetId: positiveIntSchema,
          manifestationId: positiveIntSchema.nullable(),
          releaseId: positiveIntSchema.nullable(),
          label: z.string(),
          editionNote: z.string().nullable(),
          mimeType: z.string(),
          sizeBytes: z.number(),
          downloadUrl: z.string(),
        }),
      ),
    }),
    handler(ctx: RpcContext<EditionReads>, { bookId }) {
      if (!ctx.repo.catalog.getBookRow(bookId))
        throw new RpcError(-32000, "Book not found", { error: "not_found" });
      const { options } = ctx.repo.assets.editions(bookId);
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
              downloadUrl: new URL(`/ebook/${asset.id}`, ctx.request.url).href,
            };
          }),
      };
    },
  }),
  chapters: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Preview chapters for an audio edition belonging to this book.",
    paramsSchema: bookParams.extend({
      manifestationId: z.number().int().positive(),
    }),
    resultSchema: z.object({
      chapters: z.array(z.object({ startTime: z.number(), title: z.string() })),
    }),
    async handler(ctx: RpcContext<Parameters<typeof buildManifestationChapters>[0]>, { bookId, manifestationId }) {
      const target = ctx.repo.assets.getManifestationWithContainers(manifestationId);
      if (
        !target ||
        target.manifestation.book_id !== bookId ||
        target.manifestation.kind !== "audio"
      ) {
        throw new RpcError(-32000, "Audio edition not found", {
          error: "not_found",
        });
      }
      const result = await buildManifestationChapters(
        ctx.repo,
        target.manifestation,
        target.containers,
      );
      return { chapters: result?.chapters ?? [] };
    },
  }),
});
