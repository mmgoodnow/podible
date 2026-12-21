import type { ChapterAnalysisRow } from "../../app-types";
import {
  audioEditionRequests, bookActivity, bookDiagnostics, bookEditions, previewChapters, requestAudioEdition,
} from "../../application/book-web";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import { explainFailure } from "../../job-outcome";
import { queueAudioEditionRequest, readAudioEditionStatus } from "../../library/audio-editions";
import type { BookAssets } from "../../library/book-assets";
import type { BookReleases } from "../../library/book-releases";
import type { ChapterStore } from "../../library/chapter-store";
import { buildManifestationChapters } from "../../library/media";
import { bookWebRouter } from "../../rpc/book-web-router";
import { canWatchTransfer } from "../acquisition-transfer";
import { bind, type RpcServices } from "./binding";

type Sources = Parameters<typeof queueAudioEditionRequest>[0]
  & Parameters<typeof canWatchTransfer>[0]
  & Omit<Parameters<typeof buildManifestationChapters>[0], "chapters">
  & Pick<JobStore, "readBookActivity" | "jobWaits">
  & Pick<SettingsStore, "readSettings">
  & {
    assets: Pick<BookAssets, "listManifestationsByBook" | "listAssetsByManifestation" | "getAssetFiles">;
    chapters: Pick<ChapterStore, "analysis" | "transcript">;
    bookReleases: Pick<BookReleases, "get">;
  };

// Historical debug reports can contain arbitrary model and provider data.
// Only the bounded diagnostic fields cross the operation boundary.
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

export function bindings(store: Sources, _services: RpcServices) {
  const { routes } = bookWebRouter;
  const { assets } = store;
  const exists = (id: number) => () => Boolean(store.catalog.getBookRow(id));
  const configured = () => Boolean(store.readSettings()?.agents.apiKey.trim());
  return [
    bind(routes.audioEditionRequests, audioEditionRequests, (_, { bookId }) => ({
      bookExists: exists(bookId),
      configured,
      status: (edition, spec) => readAudioEditionStatus(store, bookId, edition, spec),
    })),
    bind(routes.requestAudioEdition, requestAudioEdition, ({ userId }, { bookId }) => ({
      bookExists: exists(bookId),
      configured,
      requestPerformance: (edition, spec) => queueAudioEditionRequest(store, bookId, edition, userId, spec),
    })),
    bind(routes.diagnostics, bookDiagnostics, (_, { bookId }) => ({
      bookExists: exists(bookId),
      manifestations: () => assets.listManifestationsByBook(bookId).map(({
        id, kind, label, edition_note, selection_note, language, duration_ms, total_size, preferred_score,
      }) => ({ id, kind, label, edition_note, selection_note, language, duration_ms, total_size, preferred_score })),
      analysis: id => analysisSummary(store.chapters.analysis(id)),
      assets: id => assets.listAssetsByManifestation(id).map(({
        id, kind, mime, sequence_in_manifestation, import_note, source_release_id,
      }) => ({ id, kind, mime, sequence_in_manifestation, import_note, source_release_id })),
      release(id) {
        const release = store.bookReleases.get(id);
        return release && { id, title: release.title, provider: release.provider, status: release.status };
      },
      files: id => assets.getAssetFiles(id).map(({ id, path, source_path, size, duration_ms }) =>
        ({ id, path, source_path, size, duration_ms })),
    })),
    bind(routes.activity, bookActivity, ({ userId }, { bookId }) => ({
      bookExists: exists(bookId),
      activity() {
        const { activeAcquisition, activeDownload, jobs } = store.readBookActivity(bookId);
        return {
          activeAcquisition, activeDownload,
          jobs: jobs.map(({ id, type, status, updated_at, error, next_run_at }) => ({
            id, type, status, updated_at, error: explainFailure(error)?.code ?? null, next_run_at,
          })),
        };
      },
      waiting: ids => new Set([...store.jobWaits(ids)].filter(([, waits]) => waits.length).map(([id]) => id)),
      canWatch: () => canWatchTransfer(store, userId, { media: "book", id: bookId }),
    })),
    bind(routes.editions, bookEditions, ({ requestOrigin }, { bookId }) => ({
      bookExists: exists(bookId),
      origin: requestOrigin,
      options: () => assets.editions(bookId).options.map(({ manifestation: { id, kind, label, edition_note }, containers }) => ({
        manifestation: { id, kind, label, edition_note },
        containers: containers.map(({ id, source_release_id, manifestation_id, mime, total_size }) =>
          ({ id, source_release_id, manifestation_id, mime, total_size })),
      })),
    })),
    bind(routes.chapters, previewChapters, (_, { manifestationId }) => {
      let target: ReturnType<typeof assets.getManifestationWithContainers>;
      return {
        target() {
          target = assets.getManifestationWithContainers(manifestationId);
          return target && { bookId: target.manifestation.book_id, kind: target.manifestation.kind };
        },
        async chapters() {
          if (!target) return null;
          const result = await buildManifestationChapters(store, target.manifestation, target.containers);
          return result?.chapters.map(({ startTime, title }) => ({ startTime, title })) ?? null;
        },
      };
    }),
  ];
}
