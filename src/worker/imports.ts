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

  const required = importSource.freshDecisionReview;
  const inventory = new Set(importSource.selectedPaths);
  type Review = "review" | "agent-first" | "recovery";
  const review = async (mode: Review) => {
    const first = mode === "agent-first";
    const repair = mode === "review";
    const prefix = "import:" + mode;
    const files = await durableStep(ctx, prefix + ":inspect", () => inspectImportPath(basePath, settings.libraryRoot));
    const count = importableFilesForMedia(files,release.media_type).length;
    if (repair && count <= 1) return "no alternative file";
    const book = ctx.repo.catalog.getBookRow(release.book_id);
    const decision = await durableStep(ctx, prefix + ":select", () => selectManualImportPaths(settings,{
      mediaType:release.media_type, forceAgent:true, priorFailure:!first,
      files:required ? files.filter(f => inventory.has(f.sourcePath)) : files,
      releaseTitle:first ? release.title : undefined,
      rejectedSourcePaths:repair ? payload.rejectedSourcePaths ?? [] : undefined,
      book:book && {id:book.id,title:book.title,author:book.author},
    },{
      modelProvider:ctx.modelProvider, freshImportDecisions:required && !ctx.modelProvider ? fetch : undefined,
    }).catch(error => {
      if (!first || required || isExecutionInterruption(error)) throw error;
      workerLog(ctx,`[import] job=${job.id} optional review unavailable`);
      return null;
    }));
    if (!decision || !decision.selectedPaths.length) {
      if (required) throw new Error("Book import review did not confirm a safe file; deterministic publish was not attempted");
      return decision ? decision.mode + ":" + decision.reason + "; agentError=" + (decision.error ?? "none") : "review unavailable";
    }
    if (required && decision.selectedPaths.some(path => !inventory.has(path)))
      throw new Error("Book import review selected a file outside the owned torrent");
    const note = importNote(repair ? "wrong_file_review" : first ? "agent_first" : "agent_recovery", decision);
    const repaired = repair ? await durableStep(ctx, prefix + ":manifestation", () => ctx.repo.transaction(() => {
      if (!importSource?.inspected) throw new Error("Missing repair source identity");
      const { id } = ctx.repo.assets.ensureManifestation("book-repair:" + job.id, {
        bookId:release.book_id, kind:release.media_type, preferredScore:PENDING_EDITION_SCORE, selectionNote:note,
      });
      stageBookRepair(ctx.repo,{bookId:release.book_id,media:release.media_type,
        candidateId:id,parts:1,reviewJobId:job.id},importSource.inspected);
      return id;
    })) : undefined;
    await durableStep(ctx,prefix + ":publish", () => importReleaseFromPath(ctx.repo,release,basePath,settings.libraryRoot,{
      ...identity,selectedPaths:decision.selectedPaths,selection:"parts",importNote:note,
      ...(repaired === undefined ? {} : {manifestationId:repaired,sequenceInManifestation:0}),
    }));
    return null;
  };

  const repair = payload.userReportedIssue === true;
  let reason = "Wrong-file review failed to produce alternate import";
  if (!repair) {
    // An optional review can decline. A concrete but invalid selection must
    // fail closed rather than silently publishing a different file.
    if ((payload.preferAgentFirst || required) && await review("agent-first") === null) return "done";
    try {
      await durableStep(ctx,"import:deterministic:publish", () =>
        importReleaseFromPath(ctx.repo,release,basePath,settings.libraryRoot,{
          ...identity,selectedPaths:importSource.selectedPaths,selection:"inventory",
          importNote:importNote("deterministic",importSource),
        }));
      return "done";
    } catch (error) {
      if (!(error instanceof ImportSelectionError)) throw error;
      if (payload.audioEditionRequestId !== undefined)
        return new RejectedRelease("invalid-files",String(release.id),release.info_hash,"No usable audio for the requested performance");
      reason = "Import failed after deterministic+agent attempts. deterministic=" + error.message;
    }
  }
  const detail = await review(repair ? "review" : "recovery").catch(error => {
    if (!(error instanceof ImportSelectionError)) throw error;
    return error.message;
  });
  return detail === null ? "done" : new RejectedRelease(repair ? "wrong-file" : "invalid-files",
    String(release.id),release.info_hash,reason + "; decision=" + detail);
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
