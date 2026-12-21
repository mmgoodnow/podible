import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import type { selectManualImportPaths } from "../library/agents";
import { ImportSelectionError } from "@podible/books/files";
import { type inspectImportPath, manualSourceHash } from "../library/importer";
import type { BookDownloadClient } from "../media/book-torrents";
import type { SealedSource } from "../media/download-observation";
import { bookJobs } from "@podible/application/formats";
import { isExecutionInterruption } from "../runtime/execution-control";
import { z } from "zod";
import { baselineSchema } from "../library/quality-intent";
import { bookQualityAssessmentSchema } from "@podible/books/quality";
import type { finalizeBookUpgrade, stageBookRepair } from "../library/quality-state";
import type { audioEditionPart, finalizeAudioEdition } from "../library/audio-editions";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import type { AssetRow, JobRow, ReleaseRow } from "../app-types";
import type { BookCatalog } from "../library/book-catalog";
import type { ImportReleaseOptions } from "../library/book-import-files";

type Writer = Pick<JobRow,"id" | "type">;

function contribution(job:Writer, payload:ImportJobPayload) {
  if (job.type !== "acquire") return 0;
  if (payload.part !== undefined) return payload.part;
  if (payload.sequenceInManifestation == null) throw Error("Missing acquisition part");
  return payload.sequenceInManifestation;
}

export type ImportJobPayload = {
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

export type ImportRelease = Pick<ReleaseRow,"id"|"book_id"|"provider"|"title"|"media_type"|"info_hash"|"status"> & {url?:string};
export function importRelease({id,book_id,provider,title,media_type,info_hash,status,url}:ReleaseRow):ImportRelease {
  return {id,book_id,provider,title,media_type,info_hash,status,...(provider==="manual" && {url})};
}

export type BookSource = {
  release: ImportRelease;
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

type SourceTask = {
  active():void;
  log(message:string):void;
  asset(part:number):Pick<AssetRow,"id"|"manifestation_id">|null;
  audioPart?(id:number|null,index:number|null):ReturnType<typeof audioEditionPart>;
  assertEligible?(hash:string):void;
  blocked?(hash:string):boolean;
  clientId?(hash:string):string|null;
  download?(releaseId:number,hash:string,wanted?:()=>void,sealed?:SealedSource):ReturnType<BookDownloadClient["getImportSource"]>;
  freshReview?:boolean;
};
async function inspectBookSource(ctx: SourceTask, job: Writer, book: BookSource) {
  const { payload, release } = book;
  const {localKey,basePath:root,selectedPaths,localProof} = payload;
  if (localKey || (release.provider === "manual" && !payload.userReportedIssue)) {
    if (!localKey || !root || !selectedPaths?.length || !localProof || release.provider !== "manual" ||
        release.url !== root || job.type !== bookJobs.import || payload.userReportedIssue || payload.preferAgentFirst ||
        payload.manifestationId != null || manualSourceHash(release.book_id,release.media_type,localKey,
          {basePath:root,selectedPaths,localProof}) !== release.info_hash)
      throw Error("Manual import no longer matches its selected source");
  }
  if (payload.audioEditionRequestId !== undefined) {
    const { part } = ctx.audioPart!(
      payload.manifestationId ?? null, payload.sequenceInManifestation ?? null);
    if (!part || part.writer !== job.id || part.releaseId !== release.id || release.media_type !== "audio" ||
        payload.userReportedIssue || payload.repairReviewJobId !== undefined)
      throw new Error("Import does not belong to the requested audiobook edition");
  }
  if (ctx.asset(contribution(job,payload)))
    return { book, importSource: null };
  // Reject known bad bytes before touching storage. Publication still
  // rechecks every contribution in case a report arrives during import.
  if (!payload.userReportedIssue) {
    // Only the download owns its remaining alternatives. A standalone
    // import of an explicit path cannot change the user's selection.
    if (job.type !== bookJobs.acquire) ctx.assertEligible!(release.info_hash);
    else if (ctx.blocked!(release.info_hash))
      return new RejectedRelease("blocked",String(release.id),release.info_hash);
  }
  const managed = localKey ? null : ctx.clientId!(release.info_hash);
  if (payload.userReportedIssue && !payload.basePath && !managed)
    return new RejectedRelease("wrong-file",String(release.id),release.info_hash,"No attached transfer to review");
  const inspected = payload.userReportedIssue
    ? {releaseId:release.id,nativeId:release.info_hash,clientId:managed} : undefined;
  const source = !book.sealed && !managed && (payload.basePath || payload.selectedPaths?.length)
    ? {basePath:payload.basePath,selectedPaths:payload.selectedPaths ?? []}
    : await ctx.download!(release.id,release.info_hash,book.assertWanted,book.sealed);
  const basePath = source.basePath;
  if (!basePath) throw new Error("Import source is not ready");
  const importSource = {basePath, selectedPaths:source.selectedPaths, inspected,freshDecisionReview:Boolean(managed && payload.preferAgentFirst &&
    !payload.userReportedIssue && payload.audioEditionRequestId === undefined &&
    payload.repairReviewJobId === undefined && ctx.freshReview)};
  ctx.log(
    `[import] job=${job.id} release=${release.id} start base_path=${JSON.stringify(basePath)} prefer_agent_first=${payload.preferAgentFirst === true} user_reported_issue=${payload.userReportedIssue === true}`
  );
  return { book, importSource };
}

type Inspection = Evidence<typeof inspectBookSource> & {
  review?: Review;
  note?: string;
  failure?: RejectedRelease;
};

function selectionFailure(release: ImportRelease, repair: boolean, detail: string, failure?: RejectedRelease) {
  const reason = repair ? "Wrong-file review failed to produce alternate import"
    : "Import failed after deterministic+agent attempts. deterministic=" + failure?.detail;
  return new RejectedRelease(repair ? "wrong-file" : "invalid-files", String(release.id),
    release.info_hash, reason + "; decision=" + detail);
}

type FileReview = {
  inspect(basePath:string):ReturnType<typeof inspectImportPath>;
  book():Pick<NonNullable<ReturnType<BookCatalog["getBookRow"]>>,"id"|"title"|"author"> | null;
  select(input:Parameters<typeof selectManualImportPaths>[1],fresh:boolean):ReturnType<typeof selectManualImportPaths>;
};
async function selectFiles(ctx: Pick<SourceTask,"active"|"log"> & {review?:FileReview}, job: Writer,
  inspection: Inspection, failure?: RejectedRelease): Promise<Inspection | RejectedRelease | null> {
  const { book: { release, payload }, importSource } = inspection;
  if (!importSource) throw new Error("Cannot review a committed import");
  const required = importSource.freshDecisionReview;
  const repair = payload.userReportedIssue === true;
  const first = !repair && !failure;
  const decline = (detail: string) => first ? null : selectionFailure(release, repair, detail, failure);
  if (!ctx.review) throw Error("Cannot change the selected files");
  const files = await ctx.review.inspect(importSource.basePath);
  ctx.active();
  if (repair) {
    const supported = release.media_type === "audio" ? "supportedAudio" : "supportedEbook";
    const count = files.filter(file => file[supported]).length;
    if (count <= 1) return decline(`no alternative file (${count} supported)`);
  }
  const inventory = required ? new Set(importSource.selectedPaths) : null;
  const book = ctx.review.book();
  const decision = await ctx.review.select({
    mediaType:release.media_type, forceAgent:true, priorFailure:!first,
    files:inventory ? files.filter(f => inventory.has(f.sourcePath)) : files,
    releaseTitle:first ? release.title : undefined,
    rejectedSourcePaths:repair ? payload.rejectedSourcePaths ?? [] : undefined,
    book:book && {id:book.id,title:book.title,author:book.author},
  },required).catch(error => {
    if (!first || required || isExecutionInterruption(error)) throw error;
    ctx.log(`[import] job=${job.id} optional review unavailable`);
    return null;
  });
  ctx.active();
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

export type ImportTask = SourceTask & {
  review?:FileReview;
  selectionCurrent?():boolean;
  canResumeFailed?(release:number):boolean;
  upgrade?(candidate:z.infer<typeof approvedEdition>, release:number, part:number, reference:string):number;
  repair?(note:string|undefined,inspected:NonNullable<Parameters<typeof stageBookRepair>[2]>):number;
  repairView?():void;
  prepare(release:ImportRelease,basePath:string|null,options:ImportReleaseOptions):Promise<()=>Promise<number>>;
  imported(id:number):boolean;
  finishAudio?(id:number,wanted?:()=>void):ReturnType<typeof finalizeAudioEdition>;
  finish?(id:number,wanted?:()=>void):ReturnType<typeof finalizeBookUpgrade>;
};

export function bookImportStages(ctx: ImportTask, job: Writer) {
  async function claim({ book, importSource, review, note, failure }: Inspection) {
    const { release, payload, assertWanted } = book;
    const identity = {
      producerJobId: job.id, producerPart:contribution(job,payload), manifestationId: payload.manifestationId, assertWanted,
      sequenceInManifestation: payload.sequenceInManifestation,
      assertActive() {
        ctx.active();
        if (payload.localKey && !ctx.selectionCurrent?.())
          throw Error("Manual import selection changed");
      },
      canResumeFailed: () => !!ctx.canResumeFailed?.(release.id),
    };
    const upgrade = job.type === bookJobs.acquire && identity.manifestationId == null ? () => {
      if (!payload.approval) throw Error("Missing book candidate approval");
      const {operationKey,input,baseline,preflight} = approvedEdition.parse(payload.approval.candidate);
      if (input.bookId !== release.book_id || input.kind !== release.media_type)
        throw Error("Mismatched book candidate");
      return ctx.upgrade!({operationKey,input,baseline,preflight},release.id,identity.producerPart,payload.approval.reference);
    } : undefined;
    const repair = review === "wrong_file_review" ? () => {
      if (!importSource?.inspected) throw new Error("Missing repair source identity");
      return ctx.repair!(note,importSource.inspected);
    } : undefined;
    const options = {
      ...identity, selectedPaths:importSource?.selectedPaths, selection:review || payload.localKey ? "parts" as const : "inventory" as const,
      localProof:payload.localKey ? payload.localProof : undefined,
      onViewFailure:payload.localKey ? ctx.repairView : undefined,
      importNote:note ?? (importSource ? importNote("deterministic",importSource) : undefined),
      ...(repair || upgrade ? {allocateEdition:repair ?? upgrade,sequenceInManifestation:0} : {}),
    };
    try {
      const publish = await ctx.prepare(release,importSource?.basePath ?? null,options);
      return {release,publish,options,requestId:payload.audioEditionRequestId};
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
    async publish({release,publish,options,requestId}:Evidence<typeof claim>) {
      const {assertWanted,producerPart} = options;
      const assetId = await publish();
      const asset = ctx.asset(producerPart);
      if (asset?.id !== assetId || !asset.manifestation_id || !ctx.imported(release.id))
        throw Error("Published import no longer belongs to its writer");
      const manifestationId = asset.manifestation_id;
      if (requestId !== undefined) {
        await ctx.finishAudio!(manifestationId,assertWanted);
      } else {
        // Recover committed files above, but defer a new review until a
        // reader returns. The activation transaction rechecks after review.
        assertWanted?.();
        await ctx.finish!(manifestationId,assertWanted);
      }
      return "done" as const;
    },
  };
}
