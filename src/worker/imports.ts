import { drive, fulfill, resume, RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { bookRecovery } from "./book-recovery";
import { selectManualImportPaths } from "../library/agents";
import { ImportSelectionError, importReleaseFromPath, inspectImportPath } from "../library/importer";
import { bookDownloadClient } from "../media/book-torrents";
import { bookJobs } from "../media/formats";
import { isExecutionInterruption } from "../runtime/execution-control";
import { finalizeBookUpgrade, stageBookRepair } from "../library/quality-state";
import { audioEditionPart, finalizeAudioEdition } from "../library/audio-editions";
import { PENDING_EDITION_SCORE } from "../library/asset-selection";
import type { JobRow, ReleaseRow } from "../app-types";
import { assertWorkerActive, workerLog, type WorkerContext } from "./context";

type ImportJobPayload = {
  basePath?: string | null;
  selectedPaths?: string[];
  userReportedIssue?: boolean;
  repairReviewJobId?: number;
  audioEditionRequestId?: number;
  rejectedSourcePaths?: string[];
  preferAgentFirst?: boolean;
  manifestationId?: number | null;
  sequenceInManifestation?: number | null;
};

type Review = "wrong_file_review" | "agent_first" | "agent_recovery";

function importNote(context: Review | "deterministic", detail: {
  mode?: string; trigger?: string; confidence?: number; reason?: string | null; selectedPaths: string[];
}) {
  const count = detail.selectedPaths.length;
  const suffix = `; selected ${count} path${count === 1 ? "" : "s"}`;
  if (!detail.reason) return context + suffix;
  const parts = [detail.mode || "unknown"];
  if (detail.trigger) parts.push("trigger " + detail.trigger);
  if (typeof detail.confidence === "number") parts.push("confidence " + detail.confidence.toFixed(2));
  return `${context}: ${parts.join(", ")}: ${detail.reason}${suffix}`;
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
    return { settings, importSource: null };
  // Reject known bad bytes before touching storage. Publication still
  // rechecks every contribution in case a report arrives during import.
  if (!payload.userReportedIssue) {
    // Only the download owns its remaining alternatives. A standalone
    // import of an explicit path cannot change the user's selection.
    if (job.type !== bookJobs.download) ctx.repo.releaseHealth.assertEligible("",release.info_hash);
    else if (ctx.repo.releaseHealth.isOfferBlocked({key:"",infoHash:release.info_hash}))
      return new RejectedRelease("blocked",String(release.id),release.info_hash);
  }
  const managed = ctx.repo.bookTorrents.get(release.info_hash);
  if (payload.userReportedIssue && !payload.basePath && !managed)
    return new RejectedRelease("wrong-file",String(release.id),release.info_hash,"No attached transfer to review");
  const inspected = payload.userReportedIssue
    ? {releaseId:release.id,nativeId:release.info_hash,clientId:managed?.client_id ?? null} : undefined;
  const source = !managed && (payload.basePath || payload.selectedPaths?.length)
    ? {basePath:payload.basePath,selectedPaths:payload.selectedPaths ?? []}
    : await bookDownloadClient(ctx.repo, ctx.bookTorrentClient, release.id).getImportSource(release.info_hash,() => assertWorkerActive(ctx));
  const basePath = source.basePath;
  if (!basePath) throw new Error("Import source is not ready");
  const importSource = {basePath, selectedPaths:source.selectedPaths, inspected,freshDecisionReview:Boolean(managed && payload.preferAgentFirst &&
    !payload.userReportedIssue && payload.audioEditionRequestId === undefined &&
    payload.repairReviewJobId === undefined && !ctx.modelProvider && settings.agents.apiKey.trim())};
  workerLog(
    ctx,
    `[import] job=${job.id} release=${release.id} start base_path=${JSON.stringify(basePath)} prefer_agent_first=${payload.preferAgentFirst === true} user_reported_issue=${payload.userReportedIssue === true}`
  );
  return { settings, importSource };
}

type Inspection = Evidence<typeof inspectBookSource> & {
  review?: Review;
  note?: string;
  failure?: RejectedRelease;
};

function selectionFailure(release: ReleaseRow, repair: boolean, detail: string, failure?: RejectedRelease) {
  const reason = repair ? "Wrong-file review failed to produce alternate import"
    : "Import failed after deterministic+agent attempts. deterministic=" + failure?.detail;
  return new RejectedRelease(repair ? "wrong-file" : "invalid-files", String(release.id),
    release.info_hash, reason + "; decision=" + detail);
}

async function selectFiles(ctx: WorkerContext, job: JobRow, release: ReleaseRow, payload: ImportJobPayload,
  inspection: Inspection, failure?: RejectedRelease): Promise<Inspection | RejectedRelease | null> {
  const { settings, importSource } = inspection;
  if (!importSource) throw new Error("Cannot review a committed import");
  const required = importSource.freshDecisionReview;
  const repair = payload.userReportedIssue === true;
  const first = !repair && !failure;
  const decline = (detail: string) => first ? null : selectionFailure(release, repair, detail, failure);
  const files = await inspectImportPath(importSource.basePath,settings.libraryRoot);
  assertWorkerActive(ctx);
  if (repair) {
    const supported = release.media_type === "audio" ? "supportedAudio" : "supportedEbook";
    const count = files.filter(file => file[supported]).length;
    if (count <= 1) return decline(`no alternative file (${count} supported)`);
  }
  const inventory = required ? new Set(importSource.selectedPaths) : null;
  const book = ctx.repo.catalog.getBookRow(release.book_id);
  const decision = await selectManualImportPaths(settings,{
    mediaType:release.media_type, forceAgent:true, priorFailure:!first,
    files:inventory ? files.filter(f => inventory.has(f.sourcePath)) : files,
    releaseTitle:first ? release.title : undefined,
    rejectedSourcePaths:repair ? payload.rejectedSourcePaths ?? [] : undefined,
    book:book && {id:book.id,title:book.title,author:book.author},
  },{
    modelProvider:ctx.modelProvider, freshImportDecisions:required ? fetch : undefined,
  }).catch(error => {
    if (!first || required || isExecutionInterruption(error)) throw error;
    workerLog(ctx,`[import] job=${job.id} optional review unavailable`);
    return null;
  });
  assertWorkerActive(ctx);
  if (!decision || !decision.selectedPaths.length) {
    if (required) throw new Error("Book import review did not confirm a safe file; deterministic publish was not attempted");
    return decline(decision ? decision.mode + ":" + decision.reason + "; agentError=" + (decision.error ?? "none") : "review unavailable");
  }
  if (inventory && decision.selectedPaths.some(path => !inventory.has(path)))
    throw new Error("Book import review selected a file outside the owned torrent");
  const review = repair ? "wrong_file_review" : first ? "agent_first" : "agent_recovery";
  return { settings, importSource:{...importSource,selectedPaths:decision.selectedPaths},
    review, note:importNote(review,decision), failure };
}

export async function processImportJob(ctx: WorkerContext, job: JobRow): Promise<"done"> {
  if (!job.release_id) throw new Error("Import job missing release_id");
  const release = ctx.repo.bookReleases.get(job.release_id);
  if (!release) throw new Error(`Release ${job.release_id} not found`);
  if (job.book_id !== release.book_id) throw new Error("Import job does not own this book");
  const ports = bookImportStages(ctx, job, release, {
    ...JSON.parse(job.payload_json ?? "{}"), ...ctx.repo.acquisitionParts.requireDestination(job),
  });
  return drive(fulfill(async () => resume({stage:"inspect",ports,source:release})));
}

export function bookImportStages(ctx: WorkerContext, job: JobRow, release: ReleaseRow, payload: ImportJobPayload,
  onCancelled?: () => void, assertWanted?: () => void) {
  return {
    items: [{ media: release.media_type, id: release.book_id }],
    assertActive: () => assertWorkerActive(ctx), recovery: bookRecovery(ctx, job, release, payload, onCancelled),
    inspect: (source: ReleaseRow) => inspectBookSource(ctx, job, payload, source),
    fileReview: {
      policy({importSource}: Inspection) {
        const initial = !importSource ? "none" : payload.userReportedIssue || importSource.freshDecisionReview
          ? "required" : payload.preferAgentFirst ? "optional" : "none";
        return { initial, onInvalid: !!importSource && payload.audioEditionRequestId === undefined } as const;
      },
      select: (inspection: Inspection, failure?: RejectedRelease) =>
        selectFiles(ctx, job, release, payload, inspection, failure),
    },
    async claim({ settings, importSource, review, note, failure }: Inspection) {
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
      const repaired = review === "wrong_file_review" ? ctx.repo.transaction(() => {
        if (!importSource?.inspected) throw new Error("Missing repair source identity");
        const { id } = ctx.repo.assets.ensureManifestation("book-repair:" + job.id, {
          bookId:release.book_id, kind:release.media_type, preferredScore:PENDING_EDITION_SCORE, selectionNote:note,
        });
        stageBookRepair(ctx.repo,{bookId:release.book_id,media:release.media_type,
          candidateId:id,parts:1,reviewJobId:job.id},importSource.inspected);
        return id;
      }) : undefined;
      try {
        await importReleaseFromPath(ctx.repo, release, importSource?.basePath ?? null, settings.libraryRoot, {
          ...identity, selectedPaths:importSource?.selectedPaths, selection:review ? "parts" : "inventory",
          importNote:note ?? (importSource ? importNote("deterministic",importSource) : undefined),
          ...(repaired === undefined ? {} : {manifestationId:repaired,sequenceInManifestation:0}),
        });
      } catch (error) {
        if (!(error instanceof ImportSelectionError) || review === "agent_first" || !importSource) throw error;
        if (review) return selectionFailure(release, review === "wrong_file_review", error.message, failure);
        return new RejectedRelease("invalid-files", String(release.id), release.info_hash,
          payload.audioEditionRequestId === undefined ? error.message : "No usable audio for the requested performance");
      }
      if (ctx.repo.bookReleases.get(release.id)?.status !== "imported") return "done" as const;
      const asset = ctx.repo.assets.findAssetByProducer(job.id);
      return asset?.manifestation_id ? { manifestationId: asset.manifestation_id } : "done" as const;
    },
    async publish({ manifestationId }: { manifestationId: number }) {
      if (payload.audioEditionRequestId !== undefined) {
        const requestId = payload.audioEditionRequestId;
        await finalizeAudioEdition(ctx.repo,requestId,manifestationId,assertWanted);
      } else {
        // Recover committed files above, but defer a new review until a
        // reader returns. The activation transaction rechecks after review.
        assertWanted?.();
        await finalizeBookUpgrade(ctx.repo, ctx.getSettings(), manifestationId, ctx.modelProvider,
          () => assertWorkerActive(ctx), assertWanted);
      }
      return "done" as const;
    },
  };
}
