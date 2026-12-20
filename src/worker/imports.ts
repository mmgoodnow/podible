import type { Stores } from "../runtime/capabilities";
import type { WorkerTask } from "./context";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { selectManualImportPaths } from "../library/agents";
import { ImportSelectionError } from "@podible/books/files";
import { prepareBookImport, importReleaseFromPath, inspectImportPath, manualSourceHash } from "../library/importer";
import { bookDownloadClient } from "../media/book-torrents";
import type { SealedSource } from "../media/download-observation";
import { bookJobs } from "@podible/application/formats";
import { isExecutionInterruption } from "../runtime/execution-control";
import { z } from "zod";
import { baselineSchema } from "../library/quality-intent";
import { bookQualityAssessmentSchema } from "@podible/books/quality";
import { finalizeBookUpgrade, stageBookRepair, stageBookUpgrade } from "../library/quality-state";
import { audioEditionPart, finalizeAudioEdition } from "../library/audio-editions";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import type { JobRow, ReleaseRow } from "../app-types";
import { assertActive as assertWorkerActive, log as workerLog } from "@podible/application/capabilities";

function contribution(job:JobRow, payload:ImportJobPayload) {
  if (job.type !== "acquire") return 0;
  if (payload.part !== undefined) return payload.part;
  if (payload.sequenceInManifestation == null) throw Error("Missing acquisition part");
  return payload.sequenceInManifestation;
}

type ImportJobPayload = {
  approval?: {reference:string;candidate:unknown} | null;
  part?:number;
  basePath?: string | null;
  localKey?:string;
  localProof?:string;
  selectedPaths?: string[];
  userReportedIssue?: boolean;
  repairReviewJobId?: number;
  audioEditionRequestId?: number;
  rejectedSourcePaths?: string[];
  preferAgentFirst?: boolean;
  manifestationId?: number | null;
  sequenceInManifestation?: number | null;
};

export type BookSource = {
  release: ReleaseRow;
  payload: ImportJobPayload;
  sealed?:SealedSource;
  assertWanted?: () => void;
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

type SourceTask = WorkerTask<"assets" | "releaseHealth" | "bookTorrents"> & {
  repo: Parameters<typeof audioEditionPart>[0] & Parameters<typeof bookDownloadClient>[0];
};
async function inspectBookSource(ctx: SourceTask, job: JobRow, book: BookSource) {
  const { payload, release } = book;
  const settings = ctx.getSettings();
  const {localKey,basePath:root,selectedPaths,localProof} = payload;
  if (localKey || (release.provider === "manual" && !payload.userReportedIssue)) {
    if (!localKey || !root || !selectedPaths?.length || !localProof || release.provider !== "manual" ||
        release.url !== root || job.type !== bookJobs.import || payload.userReportedIssue || payload.preferAgentFirst ||
        payload.manifestationId != null || manualSourceHash(release.book_id,release.media_type,localKey,
          {basePath:root,selectedPaths,localProof}) !== release.info_hash)
      throw Error("Manual import no longer matches its selected source");
  }
  if (payload.audioEditionRequestId !== undefined) {
    const { part } = audioEditionPart(ctx.repo, payload.audioEditionRequestId,
      payload.manifestationId ?? null, payload.sequenceInManifestation ?? null);
    if (!part || part.writer !== job.id || part.releaseId !== release.id || release.media_type !== "audio" ||
        payload.userReportedIssue || payload.repairReviewJobId !== undefined)
      throw new Error("Import does not belong to the requested audiobook edition");
  }
  if (ctx.repo.assets.findAssetByProducer(job.id,contribution(job,payload)))
    return { book, settings, importSource: null };
  // Reject known bad bytes before touching storage. Publication still
  // rechecks every contribution in case a report arrives during import.
  if (!payload.userReportedIssue) {
    // Only the download owns its remaining alternatives. A standalone
    // import of an explicit path cannot change the user's selection.
    if (job.type !== bookJobs.acquire) ctx.repo.releaseHealth.assertEligible("",release.info_hash);
    else if (ctx.repo.releaseHealth.isOfferBlocked({key:"",infoHash:release.info_hash}))
      return new RejectedRelease("blocked",String(release.id),release.info_hash);
  }
  const managed = localKey ? null : ctx.repo.bookTorrents.get(release.info_hash);
  if (payload.userReportedIssue && !payload.basePath && !managed)
    return new RejectedRelease("wrong-file",String(release.id),release.info_hash,"No attached transfer to review");
  const inspected = payload.userReportedIssue
    ? {releaseId:release.id,nativeId:release.info_hash,clientId:managed?.client_id ?? null} : undefined;
  const source = !book.sealed && !managed && (payload.basePath || payload.selectedPaths?.length)
    ? {basePath:payload.basePath,selectedPaths:payload.selectedPaths ?? []}
    : await bookDownloadClient(ctx.repo, ctx.bookTorrentClient, release.id).getImportSource(release.info_hash,() => {
        assertWorkerActive(ctx);
        book.assertWanted?.();
      },book.sealed);
  const basePath = source.basePath;
  if (!basePath) throw new Error("Import source is not ready");
  const importSource = {basePath, selectedPaths:source.selectedPaths, inspected,freshDecisionReview:Boolean(managed && payload.preferAgentFirst &&
    !payload.userReportedIssue && payload.audioEditionRequestId === undefined &&
    payload.repairReviewJobId === undefined && !ctx.modelProvider && settings.agents.apiKey.trim())};
  workerLog(
    ctx,
    `[import] job=${job.id} release=${release.id} start base_path=${JSON.stringify(basePath)} prefer_agent_first=${payload.preferAgentFirst === true} user_reported_issue=${payload.userReportedIssue === true}`
  );
  return { book, settings, importSource };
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

async function selectFiles(ctx: WorkerTask<"catalog">, job: JobRow,
  inspection: Inspection, failure?: RejectedRelease): Promise<Inspection | RejectedRelease | null> {
  const { book: { release, payload }, settings, importSource } = inspection;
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
  return { ...inspection, importSource:{...importSource,selectedPaths:decision.selectedPaths},
    review, note:importNote(review,decision), failure };
}

const approvedEdition = z.object({
  operationKey:z.string().min(1), baseline:baselineSchema, preflight:bookQualityAssessmentSchema,
  input:z.object({
    bookId:z.int().positive(),kind:z.enum(["ebook","audio"]),label:z.string().nullable(),
    language:z.string().nullable(),editionNote:z.string().nullable(),selectionNote:z.string().nullable(),
    preferredScore:z.literal(PENDING_EDITION_SCORE),
  }),
});

type ImportTask = Parameters<typeof inspectBookSource>[0] & Parameters<typeof selectFiles>[0]
  & Stores<"getJob" | "createJob" | "transaction" | "getJsonState" | "latestDiscovery" | "saveDiscoveryDecision">
  & { repo: Parameters<typeof importReleaseFromPath>[0] };

export function bookImportStages(ctx: ImportTask, job: JobRow) {
  async function claim({ book, settings, importSource, review, note, failure }: Inspection) {
    const { release, payload, assertWanted } = book;
    const identity = {
      producerJobId: job.id, producerPart:contribution(job,payload), manifestationId: payload.manifestationId, assertWanted,
      sequenceInManifestation: payload.sequenceInManifestation,
      assertActive() {
        assertWorkerActive(ctx);
        if (payload.localKey && ctx.repo.getJob(job.id)?.payload_json !== job.payload_json)
          throw Error("Manual import selection changed");
      },
      canResumeFailed: () => {
        const current = ctx.repo.getJob(job.id);
        return current?.type === job.type && current.release_id === release.id &&
          (current.status === "queued" || current.status === "running") &&
          ctx.repo.bookReleases.importReopened(release.id, job.id);
      },
    };
    const upgrade = job.type === bookJobs.acquire && identity.manifestationId == null ? () => {
      const {repo} = ctx;
      if (!payload.approval) throw Error("Missing book candidate approval");
      const {operationKey,input,baseline,preflight} = approvedEdition.parse(payload.approval.candidate);
      if (input.bookId !== release.book_id || input.kind !== release.media_type)
        throw Error("Mismatched book candidate");
      const {id} = repo.assets.ensureManifestation(operationKey,input);
      repo.acquisitionParts.place(job,release.id,identity.producerPart,id,payload.approval.reference);
      stageBookUpgrade(repo,{bookId:input.bookId,media:input.kind,candidateId:id,parts:1,baseline,preflight});
      return id;
    } : undefined;
    const repair = review === "wrong_file_review" ? () => {
      if (!importSource?.inspected) throw new Error("Missing repair source identity");
      const { id } = ctx.repo.assets.ensureManifestation("book-repair:" + job.id, {
        bookId:release.book_id, kind:release.media_type, preferredScore:PENDING_EDITION_SCORE, selectionNote:note,
      });
      stageBookRepair(ctx.repo,{bookId:release.book_id,media:release.media_type,
        candidateId:id,parts:1,reviewJobId:job.id},importSource.inspected);
      return id;
    } : undefined;
    const options = {
      ...identity, selectedPaths:importSource?.selectedPaths, selection:review || payload.localKey ? "parts" as const : "inventory" as const,
      localProof:payload.localKey ? payload.localProof : undefined,
      onViewFailure:payload.localKey ? () => {
        ctx.repo.createJob({type:"reconcile",payload:{bookViewOnly:true},idempotencyKey:`manual:${release.id}:repair-view`});
      } : undefined,
      importNote:note ?? (importSource ? importNote("deterministic",importSource) : undefined),
      ...(repair || upgrade ? {allocateEdition:repair ?? upgrade,sequenceInManifestation:0} : {}),
    };
    try {
      const prepared = importSource ? await prepareBookImport(ctx.repo,release,importSource.basePath,settings.libraryRoot,options) : null;
      return {release,prepared,options,libraryRoot:settings.libraryRoot,requestId:payload.audioEditionRequestId};
    } catch (error) {
      if (!(error instanceof ImportSelectionError) || review === "agent_first" || !importSource) throw error;
      if (review) return selectionFailure(release, review === "wrong_file_review", error.message, failure);
      return new RejectedRelease("invalid-files", String(release.id), release.info_hash,
        payload.audioEditionRequestId === undefined ? error.message : "No usable audio for the requested performance");
    }
  }

  return {
    inspect: (source: BookSource) => inspectBookSource(ctx, job, source),
    fileReview: {
      policy({ book: { payload }, importSource }: Inspection) {
        if (payload.localKey) return {initial:"none",onInvalid:false} as const;
        const initial = !importSource ? "none" : payload.userReportedIssue || importSource.freshDecisionReview
          ? "required" : payload.preferAgentFirst ? "optional" : "none";
        return { initial, onInvalid: !!importSource && payload.audioEditionRequestId === undefined } as const;
      },
      select: (inspection: Inspection, failure?: RejectedRelease) =>
        selectFiles(ctx, job, inspection, failure),
    },
    claim:(input:Inspection):Promise<Awaited<ReturnType<typeof claim>>|"done"> => claim(input),
    async publish({release,prepared,options,libraryRoot,requestId}:Evidence<typeof claim>) {
      const {assertWanted,producerPart} = options;
      const {assetId} = await importReleaseFromPath(ctx.repo,release,prepared,libraryRoot,options);
      const asset = ctx.repo.assets.findAssetByProducer(job.id,producerPart);
      if (asset?.id !== assetId || !asset.manifestation_id || ctx.repo.bookReleases.get(release.id)?.status !== "imported")
        throw Error("Published import no longer belongs to its writer");
      const manifestationId = asset.manifestation_id;
      if (requestId !== undefined) {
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
