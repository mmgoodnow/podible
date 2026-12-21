import { bookFormats, bookJobs } from "@podible/application/formats";
import { type AutoAcquireOptions } from "@podible/application/book-search";
import { orderedRegistration, ownsPart, resumeParts, type PartEvidence } from "@podible/engine/parts";
import type { JobStore } from "../db/job-store";
import type { AcquisitionParts } from "../db/lifecycle/parts";
import type { BookReleases } from "./book-releases";
import type { BookAssets } from "./book-assets";
import type { BookCatalog } from "./book-catalog";
import type { ReleaseHealthRepo } from "../media/release-health";
import type { BookTorrentsRepo } from "../media/book-torrents";
import type { SettingsStore } from "../db/settings-store";
import type { DownloadDescriptor, DownloadStep, Registration } from "../media/transfer-manager";
import type { attached } from "../media/book-ranking";
import type { RejectedRelease } from "@podible/engine/acquisition";
import type { prepareBookDownload, BookTorrentBinding } from "../media/book-torrents";
import type { getOrFetchCachedTorrentBytes } from "../media/torrent-cache";
import { normalizeInfoHash } from "../media/torrent";
import { searchInventory } from "../media/indexer-discovery";
import { IndexerSearchError } from "@podible/application/providers";
import { inferLanguageFromReleaseTitles, normalizeLanguageCode } from "@podible/policy/language";
import type { IndexerSearchBatch, TorznabResult } from "../media/indexer-gateway";
import type { AppSettings } from "@podible/application/settings-schema";
import type { JobRow, MediaType, ReleaseRow } from "../app-types";
import { releaseOfferFromResult, type ReleaseOffer } from "../media/release-offer";
import { rememberSelectedCopies } from "../media/selected-copies";
import { z } from "zod";
import { bookAutomaticUpgradeAllowed, bookManualSelectionKey, pendingBookReview, stageBookUpgrade, stageBookRepair, type BookUpgradeBaseline } from "./quality-state";
import { rankSearchResults } from "@podible/books/selection";
import type { BookQualityAssessment } from "@podible/books/quality";
import { audioEditionPart, stageAudioEdition } from "./audio-editions";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { importedBookWriters } from "./book-parts";

type RegistrationReads = Pick<JobStore,"getJob"> & {
  acquisitionParts: Pick<AcquisitionParts,"source"|"get"|"transferReceipt">;
  bookReleases: Pick<BookReleases,"get">;
  releaseHealth: Pick<ReleaseHealthRepo,"assertEligible">;
};
type ReturningEditionReads = RegistrationReads & Parameters<typeof bookAutomaticUpgradeAllowed>[0] &
  Pick<JobStore,"jobAuthority" | "listReleaseDownloadJobs"> & Parameters<typeof pendingBookReview>[0] & {
    assets:Pick<BookAssets,"getManifestation" | "listAssetsByManifestation" | "editions" | "isManifestationBlocked">;
    bookReleases:Pick<BookReleases,"forBook">;
    bookTorrents:Pick<BookTorrentsRepo,"get">;
    acquisitionParts: Pick<AcquisitionParts,"match">;
  };
type EditionResume = Parameters<typeof importedBookWriters>[0] & Parameters<typeof pendingBookReview>[0] & {
  assets: Pick<BookAssets,"listAssetsByBook">;
  authorizeDownload(writer:number,release:number):void;
  retryWriter(writer:number,release:number):number;
  publishEdition(edition:number,release:number):number;
};
type Snatch = ReturningEditionReads & EditionResume & Parameters<typeof stageBookRepair>[0] &
  Parameters<typeof stageBookUpgrade>[0] & Parameters<typeof stageAudioEdition>[0] &
  Parameters<typeof audioEditionPart>[0] & Parameters<typeof rememberSelectedCopies>[0] & {
  assets:Pick<BookAssets,"ensureManifestation" | "pruneEmptyManifestationIfUnreferenced">;
  catalog:Pick<BookCatalog,"getBookRow">;
  acquisitionParts: Pick<AcquisitionParts,"start" | "assignSource">;
  bookReleases:Pick<BookReleases,"byProviderGuid" | "forHash" | "byInfoHash" | "setStatus" | "create">;
  bookTorrents:Pick<BookTorrentsRepo,"attach">;
  authorizeBookSource(job:JobRow,release:number):void;
  approveCopies(releaseId:number):void;
  retainManualChoice(releaseId:number,title:string,joined?:{writerJobId:number;releaseIds:number[]}):void;
  retainIntent(hash:string,evidence:CopyEvidence):CopyEvidence[];
  recordPick(inboxId:number|undefined,reason:"initial"|"upgrade"|"recovery"):void;
};
type Downloads = {
  descriptor(part:Parameters<typeof getOrFetchCachedTorrentBytes>[1], options:{onLog?:(line:string)=>void;revalidate:boolean}):ReturnType<typeof getOrFetchCachedTorrentBytes>;
  prepare(descriptor:DownloadDescriptor, options:Pick<Parameters<typeof prepareBookDownload>[4],"offerKey"|"assertWanted"|"priorRelease"|"beforeAdd">,
    provider:string, commit:(binding:BookTorrentBinding)=>SnatchResult):Promise<DownloadStep<SnatchResult>>;
};

type SearchRequest = {
  query: string;
  media: MediaType;
};

type SnatchPart = {
  provider: string;
  providerGuid?: string | null;
  title: string;
  url: string;
  infoHash?: string | null;
  sizeBytes?: number | null;
};

type SnatchGroupRequest = {
  bookId: number;
  mediaType: MediaType;
  manifestationId?:number|null;
  sequenceInManifestation?:number|null;
  manifestation: {
    label: string | null;
    editionNote: string | null;
    selectionNote?: string | null;
    language?: string | null;
  };
  parts: SnatchPart[];
};

type CopyEvidence = { selected: TorznabResult; alternatives: TorznabResult[] };

export function snatchPart({provider,guid,title,url,infoHash,sizeBytes}: Omit<SnatchPart,"providerGuid"> & {guid?:string|null}):SnatchPart {
  return {provider,providerGuid:guid ?? null,title,url,infoHash:infoHash ?? null,
    sizeBytes:Number.isFinite(sizeBytes) ? sizeBytes : null};
}

type SnatchResult = { release: ReleaseRow; jobId: number | null; idempotent: boolean; conflict?: "other-edition" };

const rejectedSnatch = (part: SnatchResult) =>
  !!part.conflict || (part.jobId === null && part.release.status === "failed");

export interface BookRegistration {
  writerId: number;
  restore(part: number, offer: ReleaseOffer): DownloadDescriptor | undefined;
  pin(part: number, offer: ReleaseOffer, binding: BookTorrentBinding, bytes: Uint8Array): void;
  bound(part: number, releaseId: number): void;
}

type SnatchRuntimeOptions = {
  registration: BookRegistration;
  assertWanted?: () => void;
  /** Worker-owned acquisition only; public/manual snatches establish a replacement hold. */
  automatic?: boolean;
  requiresDemand?: boolean;
  bookUpgrade?: { baseline: BookUpgradeBaseline; preflight: BookQualityAssessment };
  bookRepair?: { reviewJobId: number };
  audioEditionRequestId?: number;
  onLog?: (message: string) => void;
  preferAgentImport?: boolean;
  assertActive?: () => void;
  operationKey: string;
  /** Internal server search evidence only; never exposed on snatch RPC inputs. */
  selectedCopiesByPart: CopyEvidence[];
  feedReleaseIdsByPart?: number[];
};

const selectionResultSchema = z.object({
  title: z.string(), provider: z.string(), mediaType: z.enum(bookFormats),
  sizeBytes: z.number().int().nullable(), url: z.url(), guid: z.string().nullable(),
  infoHash: z.string().nullable(), seeders: z.number().int().nullable(), leechers: z.number().int().nullable(),
  raw: z.record(z.string(), z.unknown()),
});
const selectionIntentSchema = z.object({
  version: z.literal(1), bookId: z.number().int().positive(), media: z.enum(bookFormats),
  infoHash: z.string().regex(/^[a-f0-9]{40}$/), selectedOfferKey: z.string().regex(/^[a-f0-9]{64}$/),
  selected: selectionResultSchema, alternatives: z.array(selectionResultSchema).min(1).max(2000),
}).strict();

/** Internal/manual callers can crash after resume but before release publication. */
export function retainBookSelectionIntent(repo: Pick<SettingsStore,"transaction" | "getJsonState" | "setJsonState">, request: Pick<SnatchGroupRequest,"bookId"|"mediaType">, infoHash: string,
  evidence: CopyEvidence) {
  const prefix = `book-selected-intent:${request.bookId}:${request.mediaType}:${infoHash}:`;
  const index = `book-selected-intents:${request.bookId}:${request.mediaType}:${infoHash}`;
  return repo.transaction(() => {
    const keys = z.array(z.string().regex(/^[a-f0-9]{64}$/)).parse(repo.getJsonState(index) ?? []);
    if (evidence.alternatives.length) {
      const key = releaseOfferFromResult(evidence.selected).key;
      // First-write-wins: later searches cannot mutate already dispatched evidence.
      if (repo.getJsonState(prefix + key) === null) repo.setJsonState(prefix + key, selectionIntentSchema.parse({
        version: 1, bookId: request.bookId, media: request.mediaType, infoHash, selectedOfferKey: key,
        selected: evidence.selected, alternatives: evidence.alternatives,
      }));
      if (!keys.includes(key)) keys.push(key);
      repo.setJsonState(index, keys);
    }
    return keys.map(key => {
      const intent = selectionIntentSchema.parse(repo.getJsonState(prefix + key));
      if (intent.bookId !== request.bookId || intent.media !== request.mediaType || intent.infoHash !== infoHash ||
        intent.selectedOfferKey !== key || releaseOfferFromResult(intent.selected).key !== key ||
        intent.selected.mediaType !== request.mediaType || intent.alternatives.some(copy => copy.mediaType !== request.mediaType))
        throw new Error("Retained book selection intent changed identity");
      return { selected: intent.selected, alternatives: intent.alternatives };
    });
  });
}

function retainBookSelectedCopies(repo: Parameters<typeof rememberSelectedCopies>[0], release: ReleaseRow, evidence: CopyEvidence) {
  if (!evidence.alternatives.length) return;
  if (evidence.selected.mediaType !== release.media_type)
    throw new Error("Book copy evidence has another release media type");
  const selected = evidence.selected;
  const offer = releaseOfferFromResult(selected);
  rememberSelectedCopies(repo, { media: release.media_type, targetId: release.book_id }, release.id,
    offer, evidence.alternatives.map(copy => releaseOfferFromResult(copy)));
}

function isMagnet(url: string): boolean {
  return url.trim().toLowerCase().startsWith("magnet:?");
}

function resolveInfoHash(explicitHash?: string | null): string | null {
  if (!explicitHash) return null;
  return normalizeInfoHash(explicitHash);
}

// A withdrawn request can leave a committed file with no active writer.
// An explicit choice grants permission to review that file, not to search.
function resumeSelectedEdition(repo: EditionResume, release: ReleaseRow) {
  const bookId = release.book_id, media = release.media_type;
  const assets = repo.assets.listAssetsByBook(bookId).filter(asset => asset.source_release_id === release.id);
  const edition = assets.length === 1 && assets[0]!.manifestation_id;
  if (!edition) return null;
  const intent = pendingBookReview(repo,bookId,media,edition);
  if (intent?.baseline !== null || intent.parts !== 1) return null;
  const writer = importedBookWriters(repo,intent)?.[0];
  if (!writer || (writer.type === bookJobs.acquire
    ? repo.acquisitionParts.source(writer,release.id)?.manifestationId !== edition
    : writer.release_id !== release.id)) throw new Error("Cannot prove the selected edition's origin");
  if (writer.type === bookJobs.acquire && writer.status === "failed") {
    repo.authorizeDownload(writer.id,release.id);
    return repo.retryWriter(writer.id,release.id);
  }
  if (writer.status !== "succeeded") throw new Error("Cannot resume the selected edition");
  return repo.publishEdition(edition,release.id);
}

function idempotentResult(repo: EditionResume & Pick<JobStore,"listReleaseDownloadJobs">, existing: ReleaseRow, runtime: SnatchRuntimeOptions, single:boolean, assigned?:JobRow): SnatchResult {
  const candidates = assigned ? [assigned] : repo.listReleaseDownloadJobs(existing.id);
  const active = candidates.filter(job => job.type === bookJobs.acquire &&
    (job.status === "queued" || job.status === "running") &&
    repo.acquisitionParts.source(job,existing.id)?.infoHash === existing.info_hash);
  if (active.length > 1) throw new Error("Ambiguous book release writer");
  const existingJob = active[0];
  if (existingJob && !runtime.requiresDemand && existingJob.id !== runtime.registration.writerId)
    repo.authorizeDownload(existingJob.id,existing.id);
  const manual = !runtime.automatic && single && runtime.audioEditionRequestId === undefined;
  return {
    release: existing,
    jobId: existingJob?.id ?? (manual && existing.status === "imported" ? resumeSelectedEdition(repo,existing) : null),
    idempotent: true
  };
}

export async function runSearch(settings: AppSettings, request: SearchRequest) {
  const batch = await runSearchBatch(settings, request);
  if (!batch.results.length && batch.failures.length) throw new IndexerSearchError(batch.failures);
  return rankSearchResults(request.query,request.media,batch.results).map(entry=>entry.result);
}

export async function runSearchBatch(settings: AppSettings, request: SearchRequest, options?: import("../media/indexer-gateway").SearchOptions): Promise<IndexerSearchBatch> {
  return searchInventory(settings,request.media,request.query,options);
}

export function retainManualChoice(repo:Pick<SettingsStore,"setJsonState">, bookId:number, media:MediaType, releaseId:number, releaseTitle:string,
  joined?:{writerJobId:number;releaseIds:number[]}) {
  repo.setJsonState(bookManualSelectionKey(bookId,media), {
    releaseId,releaseTitle,selectedAt:new Date().toISOString(),...joined,
  });
}

function selectedOffers(runtime: SnatchRuntimeOptions) {
  return runtime.selectedCopiesByPart.map(({selected}) => releaseOfferFromResult(selected).key);
}

function bookGrant(repo:Pick<RegistrationReads,"acquisitionParts">, runtime:SnatchRuntimeOptions, job:JobRow, release:ReleaseRow,
  edition:number|null, position:number|null) {
  const source = repo.acquisitionParts.source(job,release.id);
  if (source && (source.infoHash !== release.info_hash || source.manifestationId !== edition ||
      source.sequenceInManifestation !== position || source.audioEditionRequestId !== runtime.audioEditionRequestId ||
      source.repairReviewJobId !== runtime.bookRepair?.reviewJobId))
    throw new Error("Submitted book part changed ownership");
  return source;
}

// A join need not have an add checkpoint. Read the committed contribution
// and independently resolve its transfer before skipping any client work.
function bookRegistration(repo:RegistrationReads, request:SnatchGroupRequest, runtime:SnatchRuntimeOptions,
  choiceId:string, writer:number) {
  const choices = repo.acquisitionParts;
  const job = repo.getJob(writer);
  if (!job || job.type !== bookJobs.acquire || (job.status !== "running" && job.status !== "queued") ||
      job.book_id !== request.bookId) throw new Error("Ordered choice changed");
  return orderedRegistration<SnatchResult>({
    writer,offers:selectedOffers(runtime),
    read() {
      const choice = choices.get(choiceId);
      return choice?.version === choiceId ? choice : null;
    },
    receipt:result => ({...choices.transferReceipt("book:"+result.release.id,result.release.info_hash),writer:result.jobId}),
    restore(index,key,transfer) {
      const part = request.parts[index]!;
      const selected = releaseOfferFromResult(runtime.selectedCopiesByPart[index]!.selected);
      const release = repo.bookReleases.get(Number(key.slice(5)));
      const source = release && bookGrant(repo,runtime,job,release,Number(choiceId.slice(5)),index);
      const pinned = runtime.registration.restore(index,selected);
      if (!release || release.book_id !== request.bookId || release.media_type !== request.mediaType ||
          release.status === "cancelled" || release.status === "failed" ||
          source?.transfer !== transfer ||
          (part.infoHash && resolveInfoHash(part.infoHash) !== release.info_hash) ||
          (pinned && pinned.metadata.infoHash !== release.info_hash))
        throw new Error("Submitted book part changed ownership");
      repo.releaseHealth.assertEligible(selected.key,release.info_hash);
      return {release,jobId:writer,idempotent:true};
    },
  });
}

// Reuse only an exact inline selection, either live or withdrawn.
function returningEdition(repo: ReturningEditionReads, request: SnatchGroupRequest, runtime: SnatchRuntimeOptions) {
  const { bookId, mediaType, parts } = request;
  const choices = repo.acquisitionParts;
  const offers = selectedOffers(runtime);
  const choice = choices.match(mediaType+":"+bookId,offers);
  if (!choice?.owner || choice.owner === runtime.registration.writerId || choice.slots[0]?.writer !== choice.owner) return;
  const job = repo.getJob(choice.owner);
  if (!job || job.type !== bookJobs.acquire || job.book_id !== bookId) return;
  if (!runtime.automatic && !runtime.requiresDemand &&
      choice.slots.every(slot => slot.writer === choice.owner)) {
    if (job.status === "queued" || job.status === "running") {
      const {prefix} = bookRegistration(repo,request,runtime,choice.id,choice.owner);
      return {id:Number(choice.id.slice(5)),parts:prefix.map(result => result.release),join:choice.owner};
    }
  }
  if (!runtime.requiresDemand || job.status !== "cancelled" || repo.jobAuthority(job) !== "request") return;
  const releases = repo.bookReleases.forBook(bookId).filter(row => row.media_type === mediaType);
  const matched: (ReleaseRow | { id: undefined; info_hash: string })[] = [];
  const evidence: PartEvidence[] = [];
  let id: number | undefined;
  for (const [index, part] of parts.entries()) {
    const offer = offers[index]!;
    const hash = resolveInfoHash(part.infoHash);
    const candidates = releases.filter(row => hash ? row.info_hash === hash :
      row.provider === part.provider && (part.providerGuid ? row.provider_guid === part.providerGuid : row.url === part.url));
    if (candidates.length > 1) return;
    const release = candidates[0];
    const writer = choice.slots[index]?.writer;
    if (writer ? writer !== job.id || !release : release && repo.listReleaseDownloadJobs(release.id).length) return;
    if (!release || !writer) {
      // Withdrawal can settle an add before the worker records its assignment.
      if (!id || (release ? release.status !== "cancelled" : !hash)) return;
      evidence.push({offer});
      matched.push(release ?? { id: undefined, info_hash: hash! });
      continue;
    }
    id = Number(choice.version!.slice("book:".length));
    const grant = choices.source(job,release.id);
    if (release.status !== "cancelled" ||
        grant?.manifestationId !== id || grant.sequenceInManifestation !== index ||
        grant.infoHash !== release.info_hash) return;
    evidence.push({offer,source:{release:"book:"+release.id,transfer:grant.transfer,
      writer:{id:job.id,state:"cancelled",retained:true,outstanding:false}}});
    matched.push(release);
  }
  if (!id) return;
  const edition = repo.assets.getManifestation(id);
  const intent = pendingBookReview(repo,bookId,mediaType,id);
  if (edition?.book_id !== bookId || edition.kind !== mediaType || edition.preferred_score !== PENDING_EDITION_SCORE ||
      !intent || intent.baseline !== null || intent.parts !== parts.length) return;
  if (intent.selection?.offers.some((key,i) => key !== offers[i])) return;
  if (!resumeParts(choice,evidence,{writer:job.id,through:evidence.filter(part => part.source).length-1})) return;
  if (repo.assets.listAssetsByManifestation(id).length) return;
  if (!bookAutomaticUpgradeAllowed(repo, bookId, mediaType) || repo.assets.editions(bookId)[mediaType] ||
      repo.assets.isManifestationBlocked(id)) throw new Error("Returning book edition is no longer eligible");
  for (const release of matched) {
    repo.releaseHealth.assertEligible("", release.info_hash);
    if (release.id === undefined) continue;
    if (!repo.bookTorrents.get(release.info_hash)?.releaseIds.includes(release.id))
      throw new Error("Returning book part changed ownership");
  }
  return { id, parts: matched, join:undefined };
}

// Listings can change even when the advertised hashes don't. Verify the
// complete selection before reactivating any withdrawn part.
async function verifyReturningParts(repo: Pick<RegistrationReads,"releaseHealth">, downloads:Downloads, request: SnatchGroupRequest, runtime: SnatchRuntimeOptions,
  edition: NonNullable<ReturnType<typeof returningEdition>>) {
  const verified = [];
  let pending = false;
  for (const [index, part] of request.parts.entries()) {
    runtime.assertActive?.();
    runtime.assertWanted?.();
    const release = edition.parts[index]!;
    const selected = runtime.selectedCopiesByPart[index]?.selected;
    if (!selected || isMagnet(part.url)) throw new Error("Missing returning book offer");
    const offer = releaseOfferFromResult(selected);
    repo.releaseHealth.assertEligible(offer.key, release.info_hash);
    // No later part can have a checkpoint beyond an unresolved registration.
    const pinned = pending ? undefined : runtime.registration.restore(index, offer);
    if (pinned && (release.id === undefined || release.status === "cancelled")) pending = true;
    const source = pinned ?? await downloads.descriptor(part, { revalidate: true });
    if (source.metadata.infoHash !== release.info_hash) throw new Error("Returning book part changed identity");
    verified.push({ releaseId: release.id, source });
  }
  return verified;
}

type BookAttachment = z.infer<typeof attached>;

export async function planSnatchGroup(
  repo: Snatch,
  downloads: Downloads,
  request: SnatchGroupRequest,
  runtime: SnatchRuntimeOptions & {
    bind(releases:Pick<ReleaseRow,"id"|"book_id"|"info_hash">[]):BookAttachment | "done";
    reject(failed:{conflict?:SnatchResult["conflict"];release:Pick<ReleaseRow,"info_hash">}):RejectedRelease;
  }
): Promise<Registration<SnatchPart,SnatchResult,BookAttachment>> {
  const writerId = runtime.registration.writerId;
  const acquisition = repo.getJob(writerId);
  if (!acquisition || acquisition.type !== bookJobs.acquire || acquisition.book_id !== request.bookId ||
      acquisition.status !== "running") throw new Error("Missing active book acquisition");
  if (request.parts.length === 0) {
    throw new Error("At least one release is required");
  }
  if (runtime.selectedCopiesByPart.length !== request.parts.length) throw new Error("Missing selected book offers");
  if (!repo.catalog.getBookRow(request.bookId)) throw new Error(`Book ${request.bookId} not found`);
  const {sequenceInManifestation:sequence,manifestationId:selected} = request;
  if (sequence != null && (!Number.isInteger(sequence) || sequence < 0))
    throw new Error("sequenceInManifestation must be a nonnegative integer");
  if (selected == null && sequence) throw new Error("A new book edition must start at the first part");
  const language =
    normalizeLanguageCode(request.manifestation.language) ??
    inferLanguageFromReleaseTitles(request.parts.map((part) => part.title));
  const initial = runtime.audioEditionRequestId === undefined && !runtime.bookUpgrade && !runtime.bookRepair;
  const returning = initial && request.parts.length > 1 && selected == null
    ? repo.transaction(() => returningEdition(repo, request, runtime)) : undefined;
  const verified = returning && await verifyReturningParts(repo, downloads, request, runtime, returning);
  const input = {
    bookId: request.bookId,
    kind: request.mediaType,
    label: request.manifestation.label,
    editionNote: request.manifestation.editionNote,
    selectionNote: request.manifestation.selectionNote ?? null,
    language,
    preferredScore: PENDING_EDITION_SCORE
  };
  const deferred = runtime.bookUpgrade && request.parts.length === 1 && selected == null
    ? {operationKey:runtime.operationKey,input,...runtime.bookUpgrade} : undefined;
  const allocate = () => repo.transaction(() => {
    if (selected != null) {
      const edition = repo.assets.getManifestation(selected);
      if (!edition || edition.book_id !== request.bookId)
        throw new Error(`Manifestation ${selected} not found for book ${request.bookId}`);
      if (edition.kind !== request.mediaType)
        throw new Error(`Manifestation ${selected} is ${edition.kind}, not ${request.mediaType}`);
      return selected;
    }
    if (returning) {
      runtime.assertWanted?.();
      const current = returningEdition(repo, request, runtime);
      if (current?.id !== returning.id || current.join !== returning.join ||
          current.parts.some((part, i) => part.id !== returning.parts[i]!.id))
        throw new Error("Returning book edition changed ownership");
      if (returning.join) return returning.id;
    }
    // A new inline writer cannot take over another owner's slots.
    const id = repo.assets.ensureManifestation(runtime.operationKey, input).id;
    if (runtime.audioEditionRequestId !== undefined) stageAudioEdition(repo, runtime.audioEditionRequestId, id, request.parts.length);
    const choices = repo.acquisitionParts;
    if (request.parts.length > 1) choices.start({
      id:"book:"+id,version:"book:"+id,owner:writerId,
      offers:selectedOffers(runtime),
    });
    return id;
  });
  // Initial reviews and ordered slots are durable reservations. An upgrade
  // with a single source needs only its approval until files prove coverage.
  const reserved = deferred ? undefined : allocate();
  const choiceId = request.parts.length > 1 ? "book:"+reserved : undefined;
  function stageReview(candidateId:number) {
    const candidate = {bookId:request.bookId,media:request.mediaType,candidateId,parts:request.parts.length};
    if (runtime.bookRepair) stageBookRepair(repo,{...candidate,...runtime.bookRepair});
    if (runtime.bookUpgrade) stageBookUpgrade(repo,{...candidate,...runtime.bookUpgrade});
  }
  const choices = repo.acquisitionParts;
  const {registration} = runtime;
  async function registerPart(part:SnatchPart, selectionIndex:number, assertCurrent:()=>void):Promise<DownloadStep<SnatchResult>> {
    const returningPart = verified?.[selectionIndex];
    // A singleton can fill a later edition slot but always journals selection zero.
    const sequenceInManifestation = selected == null ? selectionIndex : sequence ?? 0;
    const assertWanted = () => { runtime.assertWanted?.(); assertCurrent(); };
    const snatchLog = runtime.onLog ?? (() => {});
    const retain = (releaseId: number) => {
      if (!runtime.automatic && runtime.audioEditionRequestId === undefined)
        repo.retainManualChoice(releaseId,part.title);
    };
    const evidence = runtime.selectedCopiesByPart[selectionIndex];
    if (!evidence || evidence.selected.mediaType !== request.mediaType || evidence.selected.provider !== part.provider ||
      evidence.selected.title !== part.title || (evidence.selected.guid?.trim() || null) !== (part.providerGuid?.trim() || null) ||
      evidence.selected.url !== part.url || evidence.alternatives.some(copy => copy.mediaType !== request.mediaType))
      throw new Error("Book copy evidence does not belong to the selected release");
    if (isMagnet(part.url)) {
      throw new Error("Magnet URLs are not supported for snatch; provide a .torrent URL");
    }

    const providerGuid = part.providerGuid?.trim() || null;
    const explicitHash = resolveInfoHash(part.infoHash);
    const offer = releaseOfferFromResult(evidence.selected);
    repo.releaseHealth.assertEligible(offer.key, explicitHash ?? "");
    snatchLog(
      `[snatch] start book=${request.bookId} media=${request.mediaType} provider=${JSON.stringify(part.provider)} title=${JSON.stringify(part.title)} guid=${JSON.stringify(providerGuid)} explicit_hash=${JSON.stringify(explicitHash)} manifestation=${reserved ?? "pending"} sequence=${sequenceInManifestation}`
    );

    const existingByGuid = providerGuid ? repo.bookReleases.byProviderGuid(part.provider, providerGuid) : null;
    const knownHash = explicitHash && repo.bookReleases.forHash(explicitHash).length > 0;

    snatchLog(`[snatch] fetch_torrent start`);

    const pinned = registration.restore(selectionIndex, offer);
    const restored = pinned ?? returningPart?.source;
    if (restored && explicitHash && restored.metadata.infoHash !== explicitHash)
      throw new Error("Indexer metainfo hash does not match its advertised identity");
    const source = restored ?? await downloads.descriptor(
      {
        provider: part.provider,
        providerGuid,
        url: part.url,
        infoHash: explicitHash
      },
      {
        onLog: snatchLog,
        // Reacquisition must still check mutable provider listings for changed content.
        revalidate: existingByGuid !== null || !!knownHash,
      }
    );
    const {bytes:torrentBytes,metadata} = source;
    snatchLog(`[snatch] fetch_torrent ok bytes=${torrentBytes.byteLength} cache_hit=${restored || !("cacheHit" in source) ? true : source.cacheHit}`);
    assertWanted();
    const derivedHash = metadata.infoHash;
    repo.releaseHealth.assertEligible(offer.key, derivedHash);
    snatchLog(`[snatch] derived_hash=${derivedHash}`);

    if (runtime.audioEditionRequestId !== undefined) {
      const { part } = audioEditionPart(repo, runtime.audioEditionRequestId, reserved!, sequenceInManifestation);
      if (part && repo.bookReleases.get(part.releaseId)?.info_hash !== derivedHash)
        throw new Error("Audiobook edition part changed torrent identity");
    }

    const checkEditionReplay = (existing: ReleaseRow) => {
      if (runtime.audioEditionRequestId === undefined) return;
      const { part } = audioEditionPart(repo, runtime.audioEditionRequestId, reserved!, sequenceInManifestation);
      if (part?.releaseId !== existing.id) throw new Error("Audiobook edition part is already linked to another acquisition");
    };

    const retainedEvidence = repo.retainIntent(derivedHash,evidence);
    const held = (release: ReleaseRow) => {
      if (release.book_id !== request.bookId) throw new Error(`Infohash already linked to book ${release.book_id}`);
      if (release.media_type !== request.mediaType) throw new Error("Infohash belongs to another book format");
      if (release.status !== "cancelled") return false;
      if (!repo.bookTorrents.get(derivedHash)?.releaseIds.includes(release.id) ||
          repo.listReleaseDownloadJobs(release.id).some(job => job.status !== "cancelled"))
        throw new Error("Retained book registration changed ownership");
      return true;
    };
    const retainExisting = (existing:ReleaseRow) => {
      retain(existing.id);
      for (const evidence of retainedEvidence) retainBookSelectedCopies(repo, existing, evidence);
      if (repo.assets.listAssetsByBook(existing.book_id).some(asset => asset.source_release_id === existing.id))
        repo.approveCopies(existing.id);
    };
    // An existing torrent is not a handoff. Its writer must actually be
    // supplying this position, including when it finished before we resumed.
    const join = (existing:ReleaseRow): SnatchResult => {
      checkEditionReplay(existing);
      const current = repo.getJob(writerId);
      const source = current && bookGrant(repo,runtime,current,existing,reserved ?? null,deferred ? null : sequenceInManifestation);
      if (source && deferred && !Bun.deepEquals(source.approval?.candidate,deferred,true))
        throw new Error("Submitted book part changed ownership");
      const assigned = source ? current : undefined;
      if (choiceId) {
        const choice = choices.get(choiceId);
        if (!choice || !source || !ownsPart(choice,sequenceInManifestation,{
          writer:writerId,release:"book:"+existing.id,offer:offer.key,transfer:source.transfer,
        })) {
          if (!runtime.automatic) throw new Error("This release already belongs to a different edition");
          return {release:existing,jobId:null,idempotent:true,conflict:"other-edition"};
        }
      }
      retainExisting(existing);
      registration.bound(selectionIndex, existing.id);
      return idempotentResult(repo, existing, runtime, !choiceId, assigned ?? undefined);
    };
    const existingByDerived = repo.bookReleases.byInfoHash(derivedHash,request.mediaType);
    if (returningPart && existingByDerived?.id !== returningPart.releaseId)
      throw new Error("Returning book part changed ownership");
    const priorRelease = existingByDerived ? {id:existingByDerived.id, retained:held(existingByDerived)} : undefined;
    // An unmanaged historical listing has no transfer or writer to join.
    // Keep it as evidence of a previous choice, never permission to add.
    if (existingByDerived && !pinned && !repo.bookTorrents.get(derivedHash) &&
        (existingByDerived.status === "failed" || existingByDerived.status === "imported") &&
        !repo.listReleaseDownloadJobs(existingByDerived.id).some(job => job.status === "queued" || job.status === "running")) {
      checkEditionReplay(existingByDerived);
      if (choiceId && !runtime.automatic) throw new Error("This release already belongs to a different edition");
      if (!choiceId) repo.transaction(() => retainExisting(existingByDerived));
      return {history:{release:existingByDerived,jobId:null,idempotent:true,conflict:choiceId ? "other-edition" : undefined}};
    }

    let journaled = !!pinned;
    const commit = (binding:BookTorrentBinding) => repo.transaction(() => {
      assertWanted();
      repo.releaseHealth.assertEligible(offer.key, derivedHash);
      const existing = repo.bookReleases.byInfoHash(derivedHash,request.mediaType);
      const retained = existing && held(existing);
      if (priorRelease && (existing?.id !== priorRelease.id || retained !== priorRelease.retained))
        throw new Error("Returning book part changed ownership");
      if (existing && !retained) return join(existing);
      const manifestationId = reserved ?? null;
      // Only a new writer starts a review. A duplicate registration joins
      // its existing writer and must not leave a second publication intent.
      if (initial && manifestationId && selected == null && selectionIndex === 0) stageBookUpgrade(repo, {
        bookId:request.bookId,media:request.mediaType,candidateId:manifestationId,parts:request.parts.length,
        baseline:null,preflight:null,manual:runtime.automatic ? undefined : true,
      });

      const reason = runtime.bookRepair ? "recovery" : runtime.bookUpgrade ? "upgrade" : "initial";
      const release = existing ? repo.bookReleases.setStatus(existing.id, "snatched") : repo.bookReleases.create({
        reason, writer:writerId,
        bookId: request.bookId,
        provider: part.provider,
        providerGuid,
        title: part.title,
        mediaType: request.mediaType,
        infoHash: derivedHash,
        sizeBytes: part.sizeBytes ?? null,
        url: part.url,
        status: "snatched"
      });
      retain(release.id);
      repo.bookTorrents.attach(derivedHash, release.id);
      repo.recordPick(runtime.feedReleaseIdsByPart?.[selectionIndex],reason);
      for (const evidence of retainedEvidence) retainBookSelectedCopies(repo, release, evidence);

      const destination = {
        infoHash: derivedHash, manifestationId, sequenceInManifestation: deferred ? null : sequenceInManifestation,
        preferAgentImport: runtime.preferAgentImport === true,
        repairReviewJobId: runtime.bookRepair?.reviewJobId,
        audioEditionRequestId: runtime.audioEditionRequestId,
      };
      // A shared transfer is inspected, not added. Save its exact bytes
      // with the assignment so a retry never refetches a mutable listing.
      if (!journaled) registration.pin(selectionIndex,offer,binding,torrentBytes);
      const {transfer} = choices.transferReceipt("book:"+release.id,derivedHash);
      choices.assignSource({id:manifestationId ? "book:"+manifestationId : null,writer:writerId,position:selectionIndex,
        offer:offer.key,releaseId:release.id,transfer},destination,deferred);
      const job = repo.getJob(writerId);
      if (!job) throw new Error("Missing acquisition writer");
      repo.authorizeBookSource(job,release.id);
      snatchLog(`[snatch] created release=${release.id} writer=${writerId} info_hash=${release.info_hash}`);
      registration.bound(selectionIndex, release.id);

      return {
        release,
        jobId: writerId,
        idempotent: false
      };
    });
    return downloads.prepare(source, {
      assertWanted,
      offerKey: offer.key,
      priorRelease,
      beforeAdd: binding => {
        registration.pin(selectionIndex, offer, binding, torrentBytes);
        journaled = true;
      },
    }, part.provider, commit);
  }

  const joined = returning?.join;
  const cleanup = () => {
    if (reserved && selected == null && runtime.audioEditionRequestId === undefined && !joined)
      repo.assets.pruneEmptyManifestationIfUnreferenced(reserved);
  };
  try {
    if (reserved) stageReview(reserved);
    const writer = joined ?? writerId;
    return {
      parts: request.parts,
      ...choiceId && bookRegistration(repo,request,runtime,choiceId,writer),
      before: () => runtime.assertWanted?.(),
      rejected: rejectedSnatch,
      prepare:registerPart,
      cleanup,
      complete({results,assertAssigned}) {
        for (const [index,row] of results.entries())
          runtime.onLog?.(`part=${index} manifestation=${reserved ?? "pending"} snatch_release=${row.release.id} download_job=${row.jobId} idempotent=${row.idempotent}`);
        const failed = results.find(rejectedSnatch);
        if (failed && !joined) return runtime.reject({conflict:failed.conflict,release:{info_hash:failed.release.info_hash}});
        return repo.transaction(() => {
          if (joined) runtime.assertWanted?.();
          assertAssigned();
          if (joined) {
            for (const [index,{release}] of results.entries()) {
              repo.authorizeDownload(joined,release.id);
              retainBookSelectedCopies(repo,release,runtime.selectedCopiesByPart[index]!);
            }
            const releaseIds = results.map(result => result.release.id);
            repo.retainManualChoice(releaseIds.at(-1)!,request.parts.at(-1)!.title,
              {writerJobId:joined,releaseIds});
          }
          return runtime.bind(results.filter(row=>row.jobId === writerId)
            .map(({release:{id,book_id,info_hash}})=>({id,book_id,info_hash})));
        });
      },
    };
  } catch (error) {
    cleanup();
    throw error;
  }
}

export function admitBookFormats(repo: Pick<JobStore,"admit">, bookId:number, media:MediaType[] = [...bookFormats],
  options:AutoAcquireOptions = {}) {
  const {primary,all} = repo.admit({kind:"book",bookId,formats:media,options});
  return {jobId:primary!.acquisition.jobId,jobIds:all.map(row=>row.acquisition.jobId)};
}
