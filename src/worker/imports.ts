import { bookJobs } from "../media/formats";
import { importVersion, type Evidence } from "@podible/engine/acquisition";
import { selectManualImportPaths } from "../library/agents";
import { importReleaseFromPath, inspectImportPath, type ImportInspectionFile } from "../library/importer";
import { bookDownloadClient } from "../media/book-torrents";
import { isExecutionInterruption } from "../runtime/execution-control";
import { finalizeBookUpgrade, stageBookRepair } from "../library/quality-state";
import { audioEditionPart, finalizeAudioEdition } from "../library/audio-editions";
import type { JobRow, ReleaseRow } from "../app-types";
import { durableStep, workerLog, type WorkerContext } from "./context";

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
    if (part?.importJobId !== job.id || part.releaseId !== release.id || release.media_type !== "audio" ||
        payload.userReportedIssue || payload.repairReviewJobId !== undefined)
      throw new Error("Import does not belong to the requested audiobook edition");
  }
  const client = bookDownloadClient(ctx.repo, settings, ctx.bookTorrentClient);
  const importSource = await durableStep(ctx, "import:source", async () => {
    const managed = ctx.repo.bookTorrents.get(release.info_hash);
    const source =
      !managed &&
      (payload.basePath || (Array.isArray(payload.selectedPaths) && payload.selectedPaths.length > 0))
        ? {
            basePath: payload.basePath ?? null,
            selectedPaths: Array.isArray(payload.selectedPaths) ? payload.selectedPaths : []
          }
        : await client.getImportSource(release.info_hash);
    if (!source.basePath) throw new Error("Import source is not ready");
    return { ...source, freshDecisionReview: Boolean(managed && payload.preferAgentFirst && !payload.userReportedIssue &&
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

async function importBook(ctx: WorkerContext, job: JobRow, inspection: Evidence<typeof inspectBookSource>): Promise<"done"> {
  const { release, payload, settings, importSource, basePath } = inspection;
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
          const repaired = await durableStep(ctx, "import:review:manifestation", () => {
            // A pre-staging publish checkpoint may already own this import identity.
            const published = ctx.repo.assets.findAssetByImportKey(`import:${job.id}`);
            if (published) {
              if (published.book_id !== release.book_id || published.source_release_id !== release.id || !published.manifestation_id)
                throw new Error("Repair publication belongs to another book or release");
              return published.manifestation_id;
            }
            const candidate = ctx.repo.assets.ensureManifestation(`book-repair:${job.id}`, {
              bookId: release.book_id, kind: release.media_type, preferredScore: -1,
              selectionNote: importNote("wrong_file_review", decision),
            });
            stageBookRepair(ctx.repo, { bookId: release.book_id, media: release.media_type,
              candidateId: candidate.id, parts: 1, reviewJobId: job.id });
            return candidate.id;
          });
          await durableStep(ctx, "import:review:publish", () =>
            importReleaseFromPath(ctx.repo, release, basePath, settings.libraryRoot, {
              selectedPaths: decision.selectedPaths,
              manifestationId: repaired,
              sequenceInManifestation: 0,
              importNote: importNote("wrong_file_review", decision),
              importKey: `import:${job.id}`
            })
          );
          ctx.repo.bookReleases.setStatus(release.id, "imported", null);
          workerLog(
            ctx,
            `[import] job=${job.id} release=${release.id} wrong_file_agent_reimport=success selected=${decision.selectedPaths.length}`
          );
          return "done";
        }
      }
    } catch (agentImportError) {
      if (isExecutionInterruption(agentImportError)) throw agentImportError;
      agentDecisionError = (agentImportError as Error).message || "agent import failed";
      agentDecisionReason = "agent_import_exception";
      workerLog(
        ctx,
        `[import] job=${job.id} release=${release.id} wrong_file_agent_error=${JSON.stringify(agentDecisionError)}`
      );
    }

    const terminalError = `Wrong-file review failed to produce alternate import. decision=${agentDecisionReason}; agentError=${agentDecisionError ?? "none"}`;
    await durableStep(ctx, "import:review:recover", () =>
      ctx.repo.transaction(() => {
        ctx.repo.bookReleases.setStatus(release.id, "failed", terminalError);
        ctx.repo.createJob({
          type: bookJobs.acquire,
          bookId: release.book_id,
          idempotencyKey: `import:${job.id}:recover`,
          payload: {
            bookId: release.book_id,
            media: [release.media_type],
            priorFailure: true,
            repairReviewJobId: job.id,
            forceAgent: true,
            rejectedUrls: [release.url],
            rejectedGuids: release.provider_guid ? [release.provider_guid] : [],
            rejectedInfoHashes: release.info_hash ? [release.info_hash] : []
          }
        });
        ctx.repo.markJobCancelled(job.id, `${terminalError}; recoveryQueued=true`);
      })
    );
    workerLog(
      ctx,
      `[import] job=${job.id} release=${release.id} wrong_file_agent_reimport=none queued_acquire_forced_agent=1`
    );
    return "done";
  }

  if (payload.preferAgentFirst === true) {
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
      }));
      if (decision.selectedPaths.length > 0) {
        if (requireReviewedSelection && decision.selectedPaths.some(file => !ownedPaths.has(file)))
          throw new Error("Book import review selected a file outside the owned torrent");
        await durableStep(ctx, "import:agent-first:publish", () =>
          importReleaseFromPath(ctx.repo, release, basePath, settings.libraryRoot, {
            selectedPaths: decision.selectedPaths,
            manifestationId: payload.manifestationId ?? null,
            sequenceInManifestation: payload.sequenceInManifestation ?? null,
            importNote: importNote("agent_first", decision),
            importKey: `import:${job.id}`
          })
        );
        ctx.repo.bookReleases.setStatus(release.id, "imported", null);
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
      if (isExecutionInterruption(error) || requireReviewedSelection) throw error;
      const agentFirstError = (error as Error).message || "agent-first import failed";
      workerLog(
        ctx,
        `[import] job=${job.id} release=${release.id} agent_first_error=${JSON.stringify(agentFirstError)}`
      );
    }
  }

  try {
    await durableStep(ctx, "import:deterministic:publish", () =>
      importReleaseFromPath(ctx.repo, release, basePath, settings.libraryRoot, {
        selectedPaths: importSource.selectedPaths,
        manifestationId: payload.manifestationId ?? null,
        sequenceInManifestation: payload.sequenceInManifestation ?? null,
        importNote: importNote("deterministic", { selectedPaths: importSource.selectedPaths }),
        importKey: `import:${job.id}`
      })
    );
    ctx.repo.bookReleases.setStatus(release.id, "imported", null);
    return "done";
  } catch (firstError) {
    if (isExecutionInterruption(firstError)) throw firstError;
    if (payload.audioEditionRequestId !== undefined) throw firstError;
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
        await durableStep(ctx, "import:recovery:publish", () =>
          importReleaseFromPath(ctx.repo, release, basePath, settings.libraryRoot, {
            selectedPaths: decision.selectedPaths,
            manifestationId: payload.manifestationId ?? null,
            sequenceInManifestation: payload.sequenceInManifestation ?? null,
            importNote: importNote("agent_recovery", decision),
            importKey: `import:${job.id}`
          })
        );
        ctx.repo.bookReleases.setStatus(release.id, "imported", null);
        workerLog(
          ctx,
          `[import] job=${job.id} release=${release.id} agent_recovery=success selected=${decision.selectedPaths.length}`
        );
        return "done";
      }
    } catch (agentImportError) {
      if (isExecutionInterruption(agentImportError)) throw agentImportError;
      agentDecisionError = (agentImportError as Error).message || "agent import failed";
      agentDecisionReason = "agent_import_exception";
      workerLog(ctx, `[import] job=${job.id} release=${release.id} agent_error=${JSON.stringify(agentDecisionError)}`);
    }

    const terminalError = `Import failed after deterministic+agent attempts. deterministic=${deterministicMessage}; decision=${agentDecisionReason}; agentError=${agentDecisionError ?? "none"}`;
    await durableStep(ctx, "import:recovery:reacquire", () =>
      ctx.repo.transaction(() => {
        ctx.repo.bookReleases.setStatus(release.id, "failed", terminalError);
        ctx.repo.createJob({
          type: bookJobs.acquire,
          bookId: release.book_id,
          idempotencyKey: `import:${job.id}:recover`,
          payload: {
            bookId: release.book_id,
            media: [release.media_type],
            priorFailure: true,
            forceAgent: true,
            repairReviewJobId: payload.repairReviewJobId,
            rejectedUrls: [release.url],
            rejectedGuids: release.provider_guid ? [release.provider_guid] : [],
            rejectedInfoHashes: release.info_hash ? [release.info_hash] : []
          }
        });
        ctx.repo.markJobCancelled(job.id, `${terminalError}; recoveryQueued=true`);
      })
    );
    workerLog(ctx, `[import] job=${job.id} release=${release.id} agent_recovery=none queued_acquire_forced_agent=1`);
    return "done";
  }
}

export async function processImportJob(ctx: WorkerContext, job: JobRow): Promise<"done"> {
  const payload = job.payload_json ? (JSON.parse(job.payload_json) as ImportJobPayload) : {};
  if (!job.release_id) {
    throw new Error("Import job missing release_id");
  }

  const release = ctx.repo.bookReleases.get(job.release_id);
  if (!release) {
    throw new Error(`Release ${job.release_id} not found`);
  }
  const outcome = await importVersion({
    items: [{ media: release.media_type, id: release.book_id }],
    assertActive: ctx.assertOperationActive ?? (() => ctx.execution?.assertActive()),
    inspect: source => inspectBookSource(ctx, job, payload, source),
    async claim(inspection) {
      await importBook(ctx, job, inspection);
      if (ctx.repo.bookReleases.get(release.id)?.status !== "imported") return "done" as const;
      const asset = ctx.repo.assets.findAssetByImportKey(`import:${job.id}`);
      return asset?.manifestation_id ? { manifestationId: asset.manifestation_id } : "done" as const;
    },
    async publish({ manifestationId }) {
      if (payload.audioEditionRequestId !== undefined) {
        const requestId = payload.audioEditionRequestId;
        await durableStep(ctx, "import:audio-edition:publish", () => finalizeAudioEdition(ctx.repo, requestId, manifestationId));
      } else await durableStep(ctx, "import:quality:review", () =>
        finalizeBookUpgrade(ctx.repo, ctx.getSettings(), manifestationId, ctx.modelProvider,
          ctx.assertOperationActive ?? (() => ctx.execution?.assertActive())));
      return "done";
    },
  }, release);
  if (outcome === "retry") throw new Error("Import recovery must enqueue its own acquisition");
  return outcome;
}
