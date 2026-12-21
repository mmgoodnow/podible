import type { JobStore } from "../../db/job-store";
import { bindWatchReads } from "./streams";
import type { Database } from "bun:sqlite";
import { settings } from "../persistence/accounts";
import { assets as files, bookReleases, catalog, chapters as analyses } from "../persistence/books";
import type { ChapterAnalysisRow } from "../../app-types";
import {
  audioEditionRequests, bookActivity, bookDiagnostics, bookEditions, previewChapters, requestAudioEdition,
} from "../../application/book-web";
import { explainFailure } from "../../job-outcome";
import { queueAudioEditionRequest, readAudioEditionStatus } from "../../library/audio-editions";
import { buildManifestationChapters } from "../../library/media";
import { bookWebRouter } from "../../rpc/book-web-router";
import { canWatchTransfer } from "../acquisition-transfer";
import { bind } from "./binding";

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

export function bindings(db: Database, jobs: JobStore) {
  const assets = files(db, jobs);
  const books = catalog(db, jobs);
  const config = settings(db);
  const chapters = analyses(db);
  const releases = bookReleases(db);
  const watch = bindWatchReads(db, jobs);
  const parts = jobs.acquisitionParts;
  const status = {
    discoveryDecision: jobs.discoveryDecision.bind(jobs),
    latestDiscovery: jobs.latestDiscovery.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    getJobs: jobs.getJobs.bind(jobs),
    acquisitionParts: { requestedParts: parts.requestedParts.bind(parts) },
    assets: { editions: assets.editions.bind(assets) },
  };
  const requests = {
    ...status, transaction: jobs.transaction.bind(jobs), admit: jobs.admit.bind(jobs),
    catalog: { recordRequest: books.recordRequest.bind(books) },
  };
  const playback = {
    assets: { getManifestationWithContainers: assets.getManifestationWithContainers.bind(assets) },
    chapters: { analysis: chapters.analysis.bind(chapters), transcript: chapters.transcript.bind(chapters) },
  };
  const { routes } = bookWebRouter;
  const exists = (id: number) => () => Boolean(books.getBookRow(id));
  const configured = () => Boolean(config.readSettings()?.agents.apiKey.trim());
  return [
    bind(routes.audioEditionRequests, audioEditionRequests, (_, { bookId }) => ({
      bookExists: exists(bookId),
      configured,
      status: (edition, spec) => readAudioEditionStatus(status, bookId, edition, spec),
    })),
    bind(routes.requestAudioEdition, requestAudioEdition, ({ userId }, { bookId }) => ({
      bookExists: exists(bookId),
      configured,
      requestPerformance: (edition, spec) => queueAudioEditionRequest(requests, bookId, edition, userId, spec),
    })),
    bind(routes.diagnostics, bookDiagnostics, (_, { bookId }) => ({
      bookExists: exists(bookId),
      manifestations: () => assets.listManifestationsByBook(bookId).map(({
        id, kind, label, edition_note, selection_note, language, duration_ms, total_size, preferred_score,
      }) => ({ id, kind, label, edition_note, selection_note, language, duration_ms, total_size, preferred_score })),
      analysis: id => analysisSummary(chapters.analysis(id)),
      assets: id => assets.listAssetsByManifestation(id).map(({
        id, kind, mime, sequence_in_manifestation, import_note, source_release_id,
      }) => ({ id, kind, mime, sequence_in_manifestation, import_note, source_release_id })),
      release(id) {
        const release = releases.get(id);
        return release && { id, title: release.title, provider: release.provider, status: release.status };
      },
      files: id => assets.getAssetFiles(id).map(({ id, path, source_path, size, duration_ms }) =>
        ({ id, path, source_path, size, duration_ms })),
    })),
    bind(routes.activity, bookActivity, ({ userId }, { bookId }) => ({
      bookExists: exists(bookId),
      activity() {
        const { activeAcquisition, activeDownload, jobs: rows } = jobs.readBookActivity(bookId);
        return {
          activeAcquisition, activeDownload,
          jobs: rows.map(({ id, type, status, updated_at, error, next_run_at }) => ({
            id, type, status, updated_at, error: explainFailure(error)?.code ?? null, next_run_at,
          })),
        };
      },
      waiting: ids => new Set([...jobs.jobWaits(ids)].filter(([, waits]) => waits.length).map(([id]) => id)),
      canWatch: () => canWatchTransfer(watch, userId, { media: "book", id: bookId }),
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
          const result = await buildManifestationChapters(playback, target.manifestation, target.containers);
          return result?.chapters.map(({ startTime, title }) => ({ startTime, title })) ?? null;
        },
      };
    }),
  ];
}
