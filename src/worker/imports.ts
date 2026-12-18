import { advance, RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { bookRecovery } from "./book-recovery";
import { selectManualImportPaths } from "../library/agents";
import { ImportSelectionError, importReleaseFromPath, inspectImportPath, type ImportInspectionFile } from "../library/importer";
import { bookDownloadClient } from "../media/book-torrents";
import { bookJobs } from "../media/formats";
import { isExecutionInterruption } from "../runtime/execution-control";
import { finalizeBookUpgrade, stageBookRepair } from "../library/quality-state";
import { audioEditionPart, finalizeAudioEdition } from "../library/audio-editions";
import { PENDING_EDITION_SCORE } from "../library/asset-selection";
import type { JobRow, ReleaseRow } from "../app-types";
import { assertWorkerActive, durableStep, workerLog, type WorkerContext } from "./context";

type ImportJobPayload = {
  basePath?: string | null;
  infoHash?: string;
  selectedPaths?: string[];
  reason?: string;
  userReportedIssue?: boolean;
  repairReviewJobId?: number;
  audioEditionRequestId?: number;
  rejectedSourcePaths?: string[];
  preferAgentFirst?: boolean;
  manifestationId?: number | null;
  sequenceInManifestation?: number | null;
};

function importableFilesForMedia(files: ImportInspectionFile[], mediaType: "audio" | "ebook"): ImportInspectionFile[] {
  return files.filter((file) => (mediaType === "audio" ? file.supportedAudio : file.supportedEbook));
}

function importNote(
  context: "wrong_file_review" | "agent_first" | "deterministic" | "agent_recovery",
  detail?: { mode?: string; trigger?: string; confidence?: number; reason?: string | null; selectedPaths?: string[] }
): string {
  const selectedCount = detail?.selectedPaths?.length;
  const selectedText =
    selectedCount === undefined ? "" : `; selected ${selectedCount} path${selectedCount === 1 ? "" : "s"}`;
  if (!detail?.reason) {
    return `${context}${selectedText}`;
  }
  const mode = detail.mode ? `${detail.mode}` : "unknown";
  const trigger = detail.trigger ? `, trigger ${detail.trigger}` : "";
  const confidence = typeof detail.confidence === "number" ? `, confidence ${detail.confidence.toFixed(2)}` : "";
  return `${context}: ${mode}${trigger}${confidence}: ${detail.reason}${selectedText}`;
}

async function inspectBookSource(ctx: WorkerContext, job: JobRow, payload: ImportJobPayload, release: ReleaseRow) {
  const settings = ctx.getSettings();
  if (payload.audioEditionRequestId !== undefined) {
    const { part } = audioEditionPart(ctx.repo, payload.audioEditionRequestId,
      payload.manifestationId ?? null, payload.sequenceInManifestation ?? null);
    if (!part || (part.importJobId ?? part.downloadJobId) !== job.id || part.releaseId !== release.id || release.media_type !== "audio" ||
        payload.userReportedIssue || payload.repairReviewJobId !== undefined)
      throw new Error("Import does not belong to the requested audiobook edition");
  }
  if (ctx.repo.assets.findAssetByProducer(job.id))
    return { release, payload, settings, basePath: null, importSource: null };
  // Reject known bad bytes before touching storage. Publication still
  // rechecks every contribution in case a report arrives during import.
  if (!payload.userReportedIssue) {
    // Only the download owns its remaining alternatives. A standalone
    // import of an explicit path cannot change the user's selection.
    if (job.type !== bookJobs.download) ctx.repo.releaseHealth.assertEligible("",release.info_hash);
    else if (ctx.repo.releaseHealth.isOfferBlocked({key:"",infoHash:release.info_hash}))
      return new RejectedRelease("blocked",String(release.id),release.info_hash);
  }
  // A report on an imported edition has no client to inspect for alternatives.
  if (payload.userReportedIssue && !payload.basePath && !ctx.repo.bookTorrents.get(release.info_hash))
    return new RejectedRelease("wrong-file",String(release.id),release.info_hash,"No attached transfer to review");
  const client = bookDownloadClient(ctx.repo, ctx.bookTorrentClient, release.id);
  const importSource = await durableStep(ctx, "import:source", async () => {
    const managed = ctx.repo.bookTorrents.get(release.info_hash);
    const inspected = payload.userReportedIssue
      ? {releaseId:release.id,nativeId:release.info_hash,clientId:managed?.client_id ?? null} : undefined;
    const source =
      !managed &&
      (payload.basePath || (Array.isArray(payload.selectedPaths) && payload.selectedPaths.length > 0))
        ? {
            basePath: payload.basePath ?? null,
            selectedPaths: Array.isArray(payload.selectedPaths) ? payload.selectedPaths : []
          }
        : await client.getImportSource(release.info_hash, () => assertWorkerActive(ctx));
    if (!source.basePath) throw new Error("Import source is not ready");
    return { ...source, inspected, freshDecisionReview: Boolean(managed && payload.preferAgentFirst && !payload.userReportedIssue &&
      payload.audioEditionRequestId === undefined && payload.repairReviewJobId === undefined && !ctx.modelProvider && settings.agents.apiKey.trim()) };
  });
  const basePath = importSource.basePath;
  if (!basePath) {
    throw new Error("Import source is not ready");
  }
  workerLog(
    ctx,
    `[import] job=${job.id} release=${release.id} start base_path=${JSON.stringify(basePath)} prefer_agent_first=${payload.preferAgentFirst === true} user_reported_issue=${payload.userReportedIssue === true}`
  );
  return { release, payload, settings, importSource, basePath };
}

class ImportReviewUnavailable extends Error {}

async function importBook(ctx: WorkerContext, job: JobRow, inspection: Evidence<typeof inspectBookSource>,
  assertWanted?: () => void): Promise<"done" | RejectedRelease> {
  const { release, payload, settings, importSource, basePath } = inspection;
  const identity = {
    producerJobId: job.id, manifestationId: payload.manifestationId, assertWanted,
    sequenceInManifestation: payload.sequenceInManifestation, assertActive: () => assertWorkerActive(ctx),
    canResumeFailed: () => {
      const current = ctx.repo.getJob(job.id);
      return current?.type === job.type && current.release_id === release.id &&
        (current.status === "queued" || current.status === "running") &&
        ctx.repo.bookReleases.importReopened(release.id, job.id);
    },
  };
  if (!importSource) {
    await importReleaseFromPath(ctx.repo, release, null, settings.libraryRoot, identity);
    return "done";
  }

  async function publish(step: string, selectedPaths: string[], note: string,
    { repairId, selection = "parts" }: { repairId?: number; selection?: "parts" | "inventory" } = {}) {
    await durableStep(ctx, step, () =>
      importReleaseFromPath(ctx.repo, release, basePath, settings.libraryRoot, {
        ...identity, selectedPaths, selection, importNote: note,
        ...(repairId === undefined ? {} : { manifestationId: repairId, sequenceInManifestation: 0 }),
      }));
  }

  if (payload.userReportedIssue === true) {
    let agentDecisionReason = "not_attempted";
    let agentDecisionError: string | null = null;
    try {
      const files = await durableStep(ctx, "import:review:inspect", () => inspectImportPath(basePath, settings.libraryRoot));
      const importableFiles = importableFilesForMedia(files, release.media_type);
      if (importableFiles.length <= 1) {
        agentDecisionReason = `deterministic:no_alternative_single_importable_file:${importableFiles.length}`;
      } else {
        const book = ctx.repo.catalog.getBookRow(release.book_id);
        const decision = await durableStep(ctx, "import:review:select", () =>
          selectManualImportPaths(
            settings,
            {
              mediaType: release.media_type,
              files,
              rejectedSourcePaths: Array.isArray(payload.rejectedSourcePaths) ? payload.rejectedSourcePaths : [],
              forceAgent: true,
              priorFailure: true,
              book: book ? { id: book.id, title: book.title, author: book.author } : null
            },
            { modelProvider: ctx.modelProvider }
          )
        );
        agentDecisionReason = `${decision.mode}:${decision.reason}`;
        agentDecisionError = decision.error;

        if (decision.selectedPaths.length > 0) {
          const repaired = await durableStep(ctx, "import:review:manifestation", () => ctx.repo.transaction(() => {
            if (!importSource.inspected) throw new Error("Missing repair source identity");
            const candidate = ctx.repo.assets.ensureManifestation(`book-repair:${job.id}`, {
              bookId: release.book_id, kind: release.media_type, preferredScore: PENDING_EDITION_SCORE,
              selectionNote: importNote("wrong_file_review", decision),
            });
            stageBookRepair(ctx.repo, { bookId: release.book_id, media: release.media_type,
              candidateId: candidate.id, parts: 1, reviewJobId: job.id }, importSource.inspected);
            return candidate.id;
          }));
          await publish("import:review:publish", decision.selectedPaths, importNote("wrong_file_review", decision), { repairId: repaired });
          workerLog(
            ctx,
            `[import] job=${job.id} release=${release.id} wrong_file_agent_reimport=success selected=${decision.selectedPaths.length}`
          );
          return "done";
        }
      }
    } catch (agentImportError) {
      if (!(agentImportError instanceof ImportSelectionError)) throw agentImportError;
      agentDecisionError = (agentImportError as Error).message || "agent import failed";
      agentDecisionReason = "agent_import_exception";
      workerLog(
        ctx,
        `[import] job=${job.id} release=${release.id} wrong_file_agent_error=${JSON.stringify(agentDecisionError)}`
      );
    }

    const terminalError = `Wrong-file review failed to produce alternate import. decision=${agentDecisionReason}; agentError=${agentDecisionError ?? "none"}`;
    return new RejectedRelease("wrong-file", String(release.id), release.info_hash, terminalError);
  }

  if (payload.preferAgentFirst === true || importSource.freshDecisionReview === true) {
    // Old source receipts have no flag; never add a new gate to an in-flight legacy import.
    const requireReviewedSelection = importSource.freshDecisionReview === true;
    try {
      const files = await durableStep(ctx, "import:agent-first:inspect", () => inspectImportPath(basePath, settings.libraryRoot));
      const book = ctx.repo.catalog.getBookRow(release.book_id);
      const ownedPaths = new Set(importSource.selectedPaths);
      const input = { mediaType: release.media_type, files: requireReviewedSelection ? files.filter(file => ownedPaths.has(file.sourcePath)) : files,
        releaseTitle: release.title, forceAgent: true, priorFailure: false,
        book: book ? { id: book.id, title: book.title, author: book.author } : null };
      const decision = await durableStep(ctx, "import:agent-first:select", () => selectManualImportPaths(settings, input, {
        modelProvider: ctx.modelProvider, freshImportDecisions: requireReviewedSelection && !ctx.modelProvider ? fetch : undefined,
      }).catch(error => {
        if (requireReviewedSelection || isExecutionInterruption(error)) throw error;
        throw new ImportReviewUnavailable((error as Error).message, { cause: error });
      }));
      if (decision.selectedPaths.length > 0) {
        if (requireReviewedSelection && decision.selectedPaths.some(file => !ownedPaths.has(file)))
          throw new Error("Book import review selected a file outside the owned torrent");
        await publish("import:agent-first:publish", decision.selectedPaths, importNote("agent_first", decision));
        workerLog(
          ctx,
          `[import] job=${job.id} release=${release.id} agent_first=success mode=${decision.mode} selected=${decision.selectedPaths.length}`
        );
        return "done";
      }
      workerLog(
        ctx,
        `[import] job=${job.id} release=${release.id} agent_first=no_selection mode=${decision.mode} reason=${JSON.stringify(decision.reason)}`
      );
      if (requireReviewedSelection) throw new Error("Book import review did not confirm a safe file; deterministic publish was not attempted");
    } catch (error) {
      if (!(error instanceof ImportReviewUnavailable)) throw error;
      const agentFirstError = (error as Error).message || "agent-first import failed";
      workerLog(
        ctx,
        `[import] job=${job.id} release=${release.id} agent_first_error=${JSON.stringify(agentFirstError)}`
      );
    }
  }

  try {
    await publish("import:deterministic:publish", importSource.selectedPaths, importNote("deterministic", importSource), {
      selection: "inventory",
    });
    return "done";
  } catch (firstError) {
    if (!(firstError instanceof ImportSelectionError)) throw firstError;
    if (payload.audioEditionRequestId !== undefined)
      return new RejectedRelease("invalid-files", String(release.id), release.info_hash, "No usable audio for the requested performance");
    const deterministicMessage = (firstError as Error).message || "deterministic import failed";
    workerLog(
      ctx,
      `[import] job=${job.id} release=${release.id} deterministic_error=${JSON.stringify(deterministicMessage)}`
    );

    let agentDecisionReason = "not_attempted";
    let agentDecisionError: string | null = null;
    try {
      const files = await durableStep(ctx, "import:recovery:inspect", () => inspectImportPath(basePath, settings.libraryRoot));
      const book = ctx.repo.catalog.getBookRow(release.book_id);
      const decision = await durableStep(ctx, "import:recovery:select", () =>
        selectManualImportPaths(
          settings,
          {
            mediaType: release.media_type,
            files,
            forceAgent: true,
            priorFailure: true,
            book: book ? { id: book.id, title: book.title, author: book.author } : null
          },
          { modelProvider: ctx.modelProvider }
        )
      );
      agentDecisionReason = `${decision.mode}:${decision.reason}`;
      agentDecisionError = decision.error;

      if (decision.selectedPaths.length > 0) {
        await publish("import:recovery:publish", decision.selectedPaths, importNote("agent_recovery", decision));
        workerLog(
          ctx,
          `[import] job=${job.id} release=${release.id} agent_recovery=success selected=${decision.selectedPaths.length}`
        );
        return "done";
      }
    } catch (agentImportError) {
      if (!(agentImportError instanceof ImportSelectionError)) throw agentImportError;
      agentDecisionError = (agentImportError as Error).message || "agent import failed";
      agentDecisionReason = "agent_import_exception";
      workerLog(ctx, `[import] job=${job.id} release=${release.id} agent_error=${JSON.stringify(agentDecisionError)}`);
    }

    const terminalError = `Import failed after deterministic+agent attempts. deterministic=${deterministicMessage}; decision=${agentDecisionReason}; agentError=${agentDecisionError ?? "none"}`;
    return new RejectedRelease("invalid-files", String(release.id), release.info_hash, terminalError);
  }
}

export async function processImportJob(ctx: WorkerContext, job: JobRow): Promise<"done"> {
  const payload:ImportJobPayload = {
    ...JSON.parse(job.payload_json ?? "{}"), ...ctx.repo.acquisitionParts.requireDestination(job),
  };
  if (!job.release_id) {
    throw new Error("Import job missing release_id");
  }

  const release = ctx.repo.bookReleases.get(job.release_id);
  if (!release) {
    throw new Error(`Release ${job.release_id} not found`);
  }
  if (job.book_id !== release.book_id) throw new Error("Import job does not own this book");
  await advance({stage:"inspect",ports:bookImportStages(ctx, job, release, payload),source:release});
  return "done";
}

export function bookImportStages(ctx: WorkerContext, job: JobRow, release: ReleaseRow, payload: ImportJobPayload,
  onCancelled?: () => void, assertWanted?: () => void) {
  return {
    items: [{ media: release.media_type, id: release.book_id }],
    assertActive: () => assertWorkerActive(ctx), recovery: bookRecovery(ctx, job, release, payload, onCancelled),
    inspect: (source: ReleaseRow) => inspectBookSource(ctx, job, payload, source),
    async claim(inspection: Evidence<typeof inspectBookSource>) {
      const result = await importBook(ctx, job, inspection, assertWanted);
      if (result instanceof RejectedRelease) return result;
      if (ctx.repo.bookReleases.get(release.id)?.status !== "imported") return "done" as const;
      const asset = ctx.repo.assets.findAssetByProducer(job.id);
      return asset?.manifestation_id ? { manifestationId: asset.manifestation_id } : "done" as const;
    },
    async publish({ manifestationId }: { manifestationId: number }) {
      if (payload.audioEditionRequestId !== undefined) {
        const requestId = payload.audioEditionRequestId;
        await durableStep(ctx, "import:audio-edition:publish", () => finalizeAudioEdition(ctx.repo, requestId, manifestationId, assertWanted));
      } else await durableStep(ctx, "import:quality:review", () => {
        // Recover committed files above, but defer a new review until a
        // reader returns. The activation transaction rechecks after review.
        assertWanted?.();
        return finalizeBookUpgrade(ctx.repo, ctx.getSettings(), manifestationId, ctx.modelProvider,
          () => assertWorkerActive(ctx), assertWanted);
      });
      return "done" as const;
    },
  };
}
