import { bookFormats, bookJobs } from "../media/formats";
import { directedSearch, type AutoAcquireOptions } from "../media/book-search";
import { dispatchAdmission, planAdmission } from "@podible/engine/demand";
import { ownsPart, resumeParts, submitParts, type PartEvidence } from "@podible/engine/parts";
import { BooksRepo } from "../repo";
import { registerBookDownload, type BookTorrentBinding } from "../media/book-torrents";
import type { TorrentClient } from "../media/torrent-client";
import { getOrFetchCachedTorrentBytes } from "../media/torrent-cache";
import { normalizeInfoHash } from "../media/torrent";
import { searchInventory } from "../media/indexer-discovery";
import { IndexerSearchError } from "../media/indexer-errors";
import { inferLanguageFromReleaseTitles, normalizeLanguageCode } from "@podible/policy/language";
import type { IndexerSearchBatch, TorznabResult } from "./torznab";
import type { AppSettings, JobRow, MediaType, ReleaseRow } from "../app-types";
import { releaseOfferFromResult, type ReleaseOffer } from "../media/release-offer";
import { inspectMetainfo } from "../media/metainfo";
import { rememberSelectedCopies } from "../media/selected-copies";
import { scheduleBookCopies } from "../media/reuse-dispatch";
import { z } from "zod";
import { bookAutomaticUpgradeAllowed, bookManualSelectionKey, pendingBookReview, stageBookUpgrade, stageBookRepair, type BookUpgradeBaseline } from "./quality-state";
import type { BookQualityAssessment } from "./quality";
import { audioEditionPart, stageAudioEdition } from "./audio-editions";
import { PENDING_EDITION_SCORE } from "./asset-selection";
import { importedBookWriters } from "./book-parts";

type SearchRequest = {
  query: string;
  media: MediaType;
};

type SnatchRequest = {
  bookId: number;
  provider: string;
  providerGuid?: string | null;
  title: string;
  mediaType: MediaType;
  url: string;
  infoHash?: string | null;
  sizeBytes?: number | null;
  manifestationId?: number | null;
  sequenceInManifestation?: number | null;
  selectionNote?: string | null;
  manifestationLanguage?: string | null;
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

type SnatchPart = Pick<SnatchRequest,"provider" | "providerGuid" | "title" | "url" | "infoHash" | "sizeBytes">;

export function snatchPart({provider,guid,title,url,infoHash,sizeBytes}: Omit<SnatchPart,"providerGuid"> & {guid?:string|null}):SnatchPart {
  return {provider,providerGuid:guid ?? null,title,url,infoHash:infoHash ?? null,
    sizeBytes:Number.isFinite(sizeBytes) ? sizeBytes : null};
}

type SnatchResult = { release: ReleaseRow; jobId: number | null; idempotent: boolean; conflict?: "other-edition" };

export const rejectedSnatch = (part: SnatchResult) =>
  !!part.conflict || (part.jobId === null && part.release.status === "failed");

export interface BookRegistration {
  previousJobId: number;
  restore(part: number, offer: ReleaseOffer): Uint8Array | undefined;
  pin(part: number, offer: ReleaseOffer, binding: BookTorrentBinding, bytes: Uint8Array): void;
  bound(part: number, releaseId: number): void;
}

type SnatchRuntimeOptions = {
  registration: BookRegistration;
  initialParts?: number;
  choiceId?: string;
  returningPart?: { releaseId: number | undefined; bytes: Uint8Array };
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
  bookTorrentClient?: TorrentClient;
  /** Internal server search evidence only; never exposed on snatch RPC inputs. */
  selectedCopies?: { selected: TorznabResult; alternatives: TorznabResult[] };
  selectedCopiesByPart: Array<{ selected: TorznabResult; alternatives: TorznabResult[] }>;
  feedReleaseId?: number;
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
function retainBookSelectionIntent(repo: BooksRepo, request: SnatchRequest, infoHash: string,
  evidence: SnatchRuntimeOptions["selectedCopies"]) {
  const prefix = `book-selected-intent:${request.bookId}:${request.mediaType}:${infoHash}:`;
  const index = `book-selected-intents:${request.bookId}:${request.mediaType}:${infoHash}`;
  return repo.transaction(() => {
    const keys = z.array(z.string().regex(/^[a-f0-9]{64}$/)).parse(repo.getJsonState(index) ?? []);
    if (evidence?.alternatives.length) {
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

function retainBookSelectedCopies(repo: BooksRepo, release: ReleaseRow, evidence: SnatchRuntimeOptions["selectedCopies"]) {
  if (!evidence || !evidence.alternatives.length) return;
  if (evidence.selected.mediaType !== release.media_type)
    throw new Error("Book copy evidence has another release media type");
  const selected = evidence.selected;
  const offer = releaseOfferFromResult(selected);
  rememberSelectedCopies(repo, { media: release.media_type, targetId: release.book_id }, release.id,
    offer, evidence.alternatives.map(copy => releaseOfferFromResult(copy)));
}

type RankedSearchResult = {
  result: TorznabResult;
  score: number;
};

function isMagnet(url: string): boolean {
  return url.trim().toLowerCase().startsWith("magnet:?");
}

function resolveInfoHash(explicitHash?: string | null): string | null {
  if (!explicitHash) return null;
  return normalizeInfoHash(explicitHash);
}

// A withdrawn request can leave a committed file with no active writer.
// An explicit choice grants permission to review that file, not to search.
function resumeSelectedEdition(repo: BooksRepo, release: ReleaseRow) {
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
    return repo.retryJob(writer.id).id;
  }
  if (writer.status !== "succeeded") throw new Error("Cannot resume the selected edition");
  const job = repo.createJob({type:bookJobs.acquire,bookId,idempotencyKey:"book:publish:"+edition,
    payload:{bookId,media:[media],oneShot:true,publicationOnly:{edition,release:release.id}}});
  return repo.retryJob(job.id).id;
}

function idempotentResult(repo: BooksRepo, existing: ReleaseRow, runtime: SnatchRuntimeOptions, assigned?:JobRow): SnatchResult {
  const candidates = assigned ? [assigned] : repo.listReleaseDownloadJobs(existing.id);
  const active = candidates.filter(job => job.type === bookJobs.acquire &&
    (job.status === "queued" || job.status === "running") &&
    repo.acquisitionParts.source(job,existing.id)?.infoHash === existing.info_hash);
  if (active.length > 1) throw new Error("Ambiguous book release writer");
  const existingJob = active[0];
  if (existingJob && !runtime.requiresDemand && existingJob.id !== runtime.registration.previousJobId)
    repo.authorizeDownload(existingJob.id,existing.id);
  const manual = !runtime.automatic && !runtime.choiceId && runtime.audioEditionRequestId === undefined;
  return {
    release: existing,
    jobId: existingJob?.id ?? (manual && existing.status === "imported" ? resumeSelectedEdition(repo,existing) : null),
    idempotent: true
  };
}

const setMarkers = ["box set", "collection", "complete", "omnibus", "books 1-7", "1-3", "series"];
const audioMarkers = ["m4b", "m4a", "mp3", "aac", "flac", "opus", "ogg", "wav", "audiobook", "audio book", "audio"];
const ebookMarkers = ["epub", "pdf", "mobi", "azw", "ebook", "e-book", "djvu", "cbz", "cbr"];

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function hasMarker(title: string, marker: string): boolean {
  const pattern = escapeRegExp(marker).replace(/\\ /g, "\\s+");
  return new RegExp(`(?:^|[^a-z0-9])${pattern}(?:$|[^a-z0-9])`, "i").test(title);
}

function hasAudioMarker(title: string): boolean {
  return audioMarkers.some((marker) => hasMarker(title, marker));
}

function hasEbookMarker(title: string): boolean {
  return ebookMarkers.some((marker) => hasMarker(title, marker));
}

function mediaMatchTier(media: MediaType, title: string): 0 | 1 | 2 {
  const audio = hasAudioMarker(title);
  const ebook = hasEbookMarker(title);
  if (media === "audio") {
    if (ebook && !audio) return 0;
    return audio ? 2 : 1;
  }
  if (audio && !ebook) return 0;
  return ebook ? 2 : 1;
}

function scoreSearchResult(media: MediaType, query: string, row: TorznabResult): number {
  const needle = query.trim().toLowerCase();
  const words = needle.split(/\s+/).filter(Boolean);
  const lower = row.title.toLowerCase();
  let value = 0;
  if (needle && lower.includes(needle)) value += 80;
  if (words.length > 0 && words.every((word) => lower.includes(word))) value += 35;
  if (setMarkers.some((marker) => lower.includes(marker))) value -= 120;
  const hasAudio = hasAudioMarker(lower);
  const hasEbook = hasEbookMarker(lower);
  if (media === "audio") {
    if (hasAudio) value += 160;
    if (hasEbook) value -= 220;
  } else {
    if (hasEbook) value += 160;
    if (hasAudio) value -= 220;
  }
  value += Math.min(60, row.seeders ?? 0);
  if (typeof row.sizeBytes === "number" && Number.isFinite(row.sizeBytes)) {
    value -= Math.min(50, Math.round(row.sizeBytes / (1024 * 1024 * 200)));
  }
  return value;
}

export function rankSearchResults(query: string, media: MediaType, results: TorznabResult[]): RankedSearchResult[] {
  return results
    .map((result) => ({
      result,
      score:
        scoreSearchResult(media, query, result) + (mediaMatchTier(media, result.title.toLowerCase()) === 2 ? 80 : 0)
    }))
    .sort((a, b) => {
      const scoreDiff = b.score - a.score;
      if (scoreDiff !== 0) return scoreDiff;
      const aSize = a.result.sizeBytes ?? Number.MAX_SAFE_INTEGER;
      const bSize = b.result.sizeBytes ?? Number.MAX_SAFE_INTEGER;
      return aSize - bSize;
    });
}

export async function runSearch(settings: AppSettings, request: SearchRequest) {
  const batch = await runSearchBatch(settings, request);
  if (!batch.results.length && batch.failures.length) throw new IndexerSearchError(batch.failures);
  return batch.results;
}

export async function runSearchBatch(settings: AppSettings, request: SearchRequest, options?: import("../media/indexer-gateway").SearchOptions): Promise<IndexerSearchBatch> {
  const {results,failures} = await searchInventory(settings, request.media, request.query, options);
  return { failures, results: rankSearchResults(request.query, request.media, results).map((entry) => entry.result) };
}

function retainManualChoice(repo:BooksRepo, bookId:number, media:MediaType, releaseId:number, releaseTitle:string,
  joined?:{writerJobId:number;releaseIds:number[]}) {
  repo.setJsonState(bookManualSelectionKey(bookId,media), {
    releaseId,releaseTitle,selectedAt:new Date().toISOString(),...joined,
  });
}

async function runSnatch(
  repo: BooksRepo,
  settings: AppSettings,
  request: SnatchRequest,
  runtime: SnatchRuntimeOptions
): Promise<SnatchResult> {
  const snatchLog = (message: string): void => {
    if (runtime.onLog) {
      runtime.onLog(message);
    }
  };
  const book = repo.catalog.getBookRow(request.bookId);
  if (!book) {
    throw new Error(`Book ${request.bookId} not found`);
  }
  const retain = (releaseId: number) => {
    if (!runtime.automatic && runtime.audioEditionRequestId === undefined)
      retainManualChoice(repo,book.id,request.mediaType,releaseId,request.title);
  };
  const evidence = runtime.selectedCopies;
  if (!evidence || evidence.selected.mediaType !== request.mediaType || evidence.selected.provider !== request.provider ||
    evidence.selected.title !== request.title || (evidence.selected.guid?.trim() || null) !== (request.providerGuid?.trim() || null) ||
    evidence.selected.url !== request.url || evidence.alternatives.some(copy => copy.mediaType !== request.mediaType))
    throw new Error("Book copy evidence does not belong to the selected release");
  if (isMagnet(request.url)) {
    throw new Error("Magnet URLs are not supported for snatch; provide a .torrent URL");
  }

  const providerGuid = request.providerGuid?.trim() || null;
  const explicitHash = resolveInfoHash(request.infoHash);
  const offer = releaseOfferFromResult(evidence.selected);
  repo.releaseHealth.assertEligible(offer.key, explicitHash ?? "");
  let manifestationId = request.manifestationId ?? null;
  let sequenceInManifestation = request.sequenceInManifestation ?? null;
  if (sequenceInManifestation !== null && (!Number.isInteger(sequenceInManifestation) || sequenceInManifestation < 0)) {
    throw new Error("sequenceInManifestation must be a nonnegative integer");
  }
  if (manifestationId === null && sequenceInManifestation)
    throw new Error("A new book edition must start at the first part");
  if (manifestationId !== null) {
    const manifestation = repo.assets.getManifestation(manifestationId);
    if (!manifestation || manifestation.book_id !== request.bookId) {
      throw new Error(`Manifestation ${manifestationId} not found for book ${request.bookId}`);
    }
    const expectedKind = request.mediaType === "ebook" ? "ebook" : "audio";
    if (manifestation.kind !== expectedKind) {
      throw new Error(`Manifestation ${manifestationId} is ${manifestation.kind}, not ${expectedKind}`);
    }
  }
  snatchLog(
    `[snatch] start book=${request.bookId} media=${request.mediaType} provider=${JSON.stringify(request.provider)} title=${JSON.stringify(request.title)} guid=${JSON.stringify(providerGuid)} explicit_hash=${JSON.stringify(explicitHash)} manifestation=${manifestationId ?? "auto"} sequence=${sequenceInManifestation ?? "auto"}`
  );

  const existingByGuid = providerGuid ? repo.bookReleases.byProviderGuid(request.provider, providerGuid) : null;
  const knownHash = explicitHash && repo.bookReleases.forHash(explicitHash).length > 0;

  snatchLog(`[snatch] fetch_torrent start`);
  const partIndex = sequenceInManifestation ?? 0;
  // A single selected release may fill a later slot in an existing edition.
  const selectionIndex = runtime.choiceId ? partIndex : 0;
  const {registration} = runtime;
  const jobId = registration.previousJobId;
  const pinned = registration.restore(selectionIndex, offer);
  const restored = pinned ?? runtime.returningPart?.bytes;
  const { bytes: torrentBytes, cacheHit, metadata } = restored
    ? {bytes:restored, cacheHit:true, metadata:inspectMetainfo(restored, explicitHash)}
    : await getOrFetchCachedTorrentBytes(
    repo,
    {
      provider: request.provider,
      providerGuid,
      url: request.url,
      infoHash: explicitHash
    },
    {
      onLog: (line) => snatchLog(line),
      // Reacquisition must still check mutable provider listings for changed content.
      revalidate: existingByGuid !== null || !!knownHash,
    }
  );
  snatchLog(`[snatch] fetch_torrent ok bytes=${torrentBytes.byteLength} cache_hit=${cacheHit}`);
  runtime.assertWanted?.();
  const derivedHash = metadata.infoHash;
  repo.releaseHealth.assertEligible(offer.key, derivedHash);
  snatchLog(`[snatch] derived_hash=${derivedHash}`);

  if (runtime.audioEditionRequestId !== undefined) {
    const { part } = audioEditionPart(repo, runtime.audioEditionRequestId, manifestationId, sequenceInManifestation);
    if (part && repo.bookReleases.get(part.releaseId)?.info_hash !== derivedHash)
      throw new Error("Audiobook edition part changed torrent identity");
  }

  const checkEditionReplay = (existing: ReleaseRow) => {
    if (runtime.audioEditionRequestId === undefined) return;
    const { part } = audioEditionPart(repo, runtime.audioEditionRequestId, manifestationId, sequenceInManifestation);
    if (part?.releaseId !== existing.id) throw new Error("Audiobook edition part is already linked to another acquisition");
  };

  const retainedEvidence = retainBookSelectionIntent(repo, request, derivedHash, runtime.selectedCopies);
  const held = (release: ReleaseRow) => {
    if (release.book_id !== request.bookId) throw new Error(`Infohash already linked to book ${release.book_id}`);
    if (release.media_type !== request.mediaType) throw new Error("Infohash belongs to another book format");
    if (release.status !== "cancelled") return false;
    if (!repo.bookTorrents.get(derivedHash)?.releaseIds.includes(release.id) ||
        repo.listReleaseDownloadJobs(release.id).some(job => job.status !== "cancelled"))
      throw new Error("Retained book registration changed ownership");
    return true;
  };
  // An existing torrent is not a handoff. Its writer must actually be
  // supplying this position, including when it finished before we resumed.
  const join = (existing:ReleaseRow): SnatchResult => {
    checkEditionReplay(existing);
    const choices = repo.acquisitionParts;
    const current = repo.getJob(jobId);
    const source = current && choices.source(current,existing.id);
    let assigned:JobRow|undefined;
    if (current && source) {
      if (source.infoHash !== derivedHash ||
          (manifestationId !== null && source.manifestationId !== manifestationId) ||
          source.sequenceInManifestation !== partIndex ||
          source.audioEditionRequestId !== runtime.audioEditionRequestId ||
          source.repairReviewJobId !== runtime.bookRepair?.reviewJobId)
        throw new Error("Submitted book part changed ownership");
      assigned = current;
    }
    if (runtime.choiceId) {
      const choice = choices.get(runtime.choiceId);
      if (!choice || !assigned || !source || !ownsPart(choice,"inline",partIndex,{
        writer:jobId,release:"book:"+existing.id,offer:offer.key,transfer:source.transfer,
      })) {
        if (!runtime.automatic) throw new Error("This release already belongs to a different edition");
        return {release:existing,jobId:null,idempotent:true,conflict:"other-edition"};
      }
    }
    retain(existing.id);
    for (const evidence of retainedEvidence) retainBookSelectedCopies(repo, existing, evidence);
    if (repo.assets.listAssetsByBook(existing.book_id).some(asset => asset.source_release_id === existing.id))
      scheduleBookCopies(repo, existing);
    registration.bound(selectionIndex, existing.id);
    return idempotentResult(repo, existing, runtime, assigned);
  };
  const existingByDerived = repo.bookReleases.byInfoHash(derivedHash,request.mediaType);
  if (runtime.returningPart && existingByDerived?.id !== runtime.returningPart.releaseId)
    throw new Error("Returning book part changed ownership");
  if (existingByDerived && !held(existingByDerived)) {
    snatchLog(
      `[snatch] dedupe reason=derived_hash release=${existingByDerived.id} info_hash=${existingByDerived.info_hash} provider_guid=${JSON.stringify(existingByDerived.provider_guid)}`
    );
    return repo.transaction(() => join(existingByDerived));
  }

  let journaled = !!pinned;
  const commit = (binding:BookTorrentBinding) => repo.transaction(() => {
    runtime.assertWanted?.();
    repo.releaseHealth.assertEligible(offer.key, derivedHash);
    const existing = repo.bookReleases.byInfoHash(derivedHash,request.mediaType);
    if (runtime.returningPart && existing?.id !== runtime.returningPart.releaseId)
      throw new Error("Returning book part changed ownership");
    if (existing && !held(existing)) return join(existing);
    const initialParts = manifestationId === null ? 1 : runtime.initialParts;
    if (manifestationId === null) {
      manifestationId = repo.assets.addManifestation({
        bookId: request.bookId,
        kind: request.mediaType === "ebook" ? "ebook" : "audio",
        preferredScore: PENDING_EDITION_SCORE,
        selectionNote: request.selectionNote ?? null,
        language:
          normalizeLanguageCode(request.manifestationLanguage) ??
          inferLanguageFromReleaseTitles([request.title])
      }).id;
      sequenceInManifestation ??= 0;
    }
    // Only a new writer starts a review. A duplicate registration joins
    // its existing writer and must not leave a second publication intent.
    if (initialParts && partIndex === 0) stageBookUpgrade(repo, {
      bookId: request.bookId, media: request.mediaType, candidateId: manifestationId,
      parts: initialParts, baseline: null, preflight: null, manual: runtime.automatic ? undefined : true,
    });

    const reason = runtime.bookRepair ? "recovery" : runtime.bookUpgrade ? "upgrade" : "initial";
    const release = existing ? repo.bookReleases.setStatus(existing.id, "snatched") : repo.bookReleases.create({
      reason,
      bookId: request.bookId,
      provider: request.provider,
      providerGuid,
      title: request.title,
      mediaType: request.mediaType,
      infoHash: derivedHash,
      sizeBytes: request.sizeBytes ?? null,
      url: request.url,
      status: "snatched"
    });
    retain(release.id);
    repo.bookTorrents.attach(derivedHash, release.id);
    repo.releaseInbox.recordPick(runtime.feedReleaseId, request.mediaType, request.bookId, reason);
    for (const evidence of retainedEvidence) retainBookSelectedCopies(repo, release, evidence);

    const destination = {
      infoHash: derivedHash, manifestationId, sequenceInManifestation,
      preferAgentImport: runtime.preferAgentImport === true,
      repairReviewJobId: runtime.bookRepair?.reviewJobId,
      audioEditionRequestId: runtime.audioEditionRequestId,
    };
    const choices = repo.acquisitionParts;
    const writer = jobId;
    // A shared transfer is inspected, not added. Save its exact bytes
    // with the assignment so a retry never refetches a mutable listing.
    if (!journaled) registration.pin(selectionIndex,offer,binding,torrentBytes);
    const {transfer} = choices.delegatedReceipt(null,"book:"+release.id,derivedHash);
    choices.assignSource({id:"book:"+manifestationId,writer,position:selectionIndex,
      offer:offer.key,releaseId:release.id,transfer},destination);
    const job = repo.getJob(writer);
    if (!job) throw new Error("Missing acquisition writer");
    repo.authorizeBookSource(job,release.id);
    snatchLog(`[snatch] created release=${release.id} writer=${writer} info_hash=${release.info_hash}`);
    registration.bound(selectionIndex, release.id);

    return {
      release,
      jobId: writer,
      idempotent: false
    };
  });
  return registerBookDownload(repo, settings, request.bookId, torrentBytes, {
    assertWanted: runtime.assertWanted,
    offerKey: offer.key,
    retainedReleaseId: existingByDerived?.id,
    beforeAdd: binding => {
      registration.pin(selectionIndex, offer, binding, torrentBytes);
      journaled = true;
    },
    currentMetainfo: () => repo.trackerAnnounces.currentMetainfo(request.provider, torrentBytes),
    bookTorrentClient: runtime.bookTorrentClient,
    assertActive: runtime.assertActive ?? (() => {}),
  }, commit, request.mediaType);
}

function selectedOffers(runtime: SnatchRuntimeOptions) {
  return runtime.selectedCopiesByPart.map(({selected}) => releaseOfferFromResult(selected).key);
}

// A join need not have an add checkpoint. Read the committed contribution
// and independently resolve its transfer before skipping any client work.
function submittedPrefix(repo:BooksRepo, request:SnatchGroupRequest, runtime:SnatchRuntimeOptions,
  choiceId:string, writer:number) {
  const choices = repo.acquisitionParts;
  const choice = choices.get(choiceId);
  const job = repo.getJob(writer);
  if (!job || job.type !== bookJobs.acquire || (job.status !== "running" && job.status !== "queued") ||
      job.book_id !== request.bookId || choice?.owner !== writer || choice.version !== choiceId ||
      choice.slots.length !== request.parts.length) throw new Error("Ordered choice changed");
  const results:SnatchResult[] = [];
  const evidence = request.parts.map((part,index) => {
    const selected = releaseOfferFromResult(runtime.selectedCopiesByPart[index]!.selected);
    const offer = selected.key;
    const slot = choice.slots[index]!;
    if (!slot.writer) return {offer};
    const release = repo.bookReleases.get(Number(slot.release?.slice(5)));
    const source = release && choices.source(job,release.id);
    const pinned = runtime.registration.restore(index,selected);
    if (!release || release.book_id !== request.bookId || release.media_type !== request.mediaType ||
        release.status === "cancelled" || release.status === "failed" ||
        !source || source.sequenceInManifestation !== index ||
        "book:"+source.manifestationId !== choiceId || source.infoHash !== release.info_hash ||
        source.audioEditionRequestId !== runtime.audioEditionRequestId ||
        source.repairReviewJobId !== runtime.bookRepair?.reviewJobId ||
        (part.infoHash && resolveInfoHash(part.infoHash) !== release.info_hash) ||
        (pinned && inspectMetainfo(pinned).infoHash !== release.info_hash))
      throw new Error("Submitted book part changed ownership");
    repo.releaseHealth.assertEligible(offer,release.info_hash);
    const receipt = choices.delegatedReceipt(null,"book:"+release.id,release.info_hash);
    if (receipt.transfer !== source.transfer) throw new Error("Submitted book part changed transfer");
    results.push({release,jobId:writer,idempotent:true});
    return {offer,source:{...receipt,writer:{id:writer,state:"live" as const,outstanding:true}}};
  });
  if (!resumeParts(choice,evidence,{writer,through:results.length-1})) throw new Error("Ordered choice changed");
  return results;
}

// Reuse only an exact inline selection, either live or withdrawn.
function returningEdition(repo: BooksRepo, request: SnatchGroupRequest, runtime: SnatchRuntimeOptions) {
  const { bookId, mediaType, parts } = request;
  const choices = repo.acquisitionParts;
  const offers = selectedOffers(runtime);
  const choice = choices.match(mediaType+":"+bookId,offers);
  if (!choice?.owner || choice.owner === runtime.registration.previousJobId || choice.slots[0]?.role !== "inline") return;
  const job = repo.getJob(choice.owner);
  if (!job || job.type !== bookJobs.acquire || job.book_id !== bookId) return;
  if (!runtime.automatic && !runtime.requiresDemand &&
      choice.slots.every(slot => slot.writer === choice.owner)) {
    if (job.status === "queued" || job.status === "running") {
      const prefix = submittedPrefix(repo,request,runtime,choice.id,choice.owner);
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
async function verifyReturningParts(repo: BooksRepo, request: SnatchGroupRequest, runtime: SnatchRuntimeOptions,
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
    const bytes = pinned ?? (await getOrFetchCachedTorrentBytes(repo, part, { revalidate: true })).bytes;
    if (inspectMetainfo(bytes).infoHash !== release.info_hash) throw new Error("Returning book part changed identity");
    verified.push({ releaseId: release.id, bytes });
  }
  return verified;
}

export async function dispatchSnatchGroup(
  repo: BooksRepo,
  settings: AppSettings,
  request: SnatchGroupRequest,
  runtime: SnatchRuntimeOptions
) {
  const writerId = runtime.registration.previousJobId;
  const acquisition = repo.getJob(writerId);
  if (!acquisition || acquisition.type !== bookJobs.acquire || acquisition.book_id !== request.bookId ||
      acquisition.status !== "running") throw new Error("Missing active book acquisition");
  if (request.parts.length === 0) {
    throw new Error("At least one release is required");
  }
  if (runtime.selectedCopiesByPart.length !== request.parts.length) throw new Error("Missing selected book offers");
  const needsExplicitManifestation =
    runtime.audioEditionRequestId !== undefined ||
    runtime.bookUpgrade !== undefined ||
    runtime.bookRepair !== undefined ||
    request.parts.length > 1 ||
    request.manifestation.label !== null ||
    request.manifestation.editionNote !== null ||
    request.manifestation.selectionNote != null;
  const language =
    normalizeLanguageCode(request.manifestation.language) ??
    inferLanguageFromReleaseTitles(request.parts.map((part) => part.title));
  const initial = runtime.audioEditionRequestId === undefined && !runtime.bookUpgrade && !runtime.bookRepair;
  const returning = initial && request.parts.length > 1 && !request.manifestationId
    ? repo.transaction(() => returningEdition(repo, request, runtime)) : undefined;
  const verified = returning && await verifyReturningParts(repo, request, runtime, returning);
  const createManifestation = () => repo.transaction(() => {
    const input = {
      bookId: request.bookId,
      kind: request.mediaType === "ebook" ? ("ebook" as const) : ("audio" as const),
      label: request.manifestation.label,
      editionNote: request.manifestation.editionNote,
      selectionNote: request.manifestation.selectionNote ?? null,
      language,
      preferredScore: PENDING_EDITION_SCORE
    };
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
  let manifestationId = request.manifestationId ?? (needsExplicitManifestation ? createManifestation() : null);
  let dispatch: {results:SnatchResult[]; assertAssigned():void};
  if (manifestationId !== null) {
    const candidate = {bookId:request.bookId,media:request.mediaType,candidateId:manifestationId,parts:request.parts.length};
    if (runtime.bookRepair) stageBookRepair(repo,{...candidate,...runtime.bookRepair});
    if (runtime.bookUpgrade) stageBookUpgrade(repo,{...candidate,...runtime.bookUpgrade});
  }
  try {
    const choices = repo.acquisitionParts;
    const choiceId = request.parts.length > 1 ? "book:"+manifestationId : undefined;
    const writer = returning?.join ?? writerId;
    const prefix = choiceId ? submittedPrefix(repo,request,runtime,choiceId,writer) : [];
    // Reconfirm the last receipt even when the entire choice was submitted.
    const start = Math.max(0,prefix.length-1);
    dispatch = await submitParts({
      parts: request.parts, start,
      before: () => runtime.assertWanted?.(),
      reservation: choiceId ? {
        role:"inline", read:() => choices.get(choiceId),
        receipt:(_part,result) => ({
          ...choices.delegatedReceipt(null,"book:"+result.release.id,result.release.info_hash),
          writer:result.jobId,
        }),
      } : undefined,
      rejected: rejectedSnatch,
      submit(part, index, assertCurrent) {
        if (prefix[index]) return Promise.resolve(prefix[index]);
        return runSnatch(
          repo,
          settings,
          {
            ...part,
            bookId: request.bookId,
            mediaType: request.mediaType,
            manifestationId,
            sequenceInManifestation: request.manifestationId ? request.sequenceInManifestation : needsExplicitManifestation ? index : null,
            manifestationLanguage: language
          },
          { ...runtime, returningPart: verified?.[index], choiceId,
            initialParts: initial && !request.manifestationId ? request.parts.length : undefined,
            assertWanted() { runtime.assertWanted?.(); assertCurrent(); },
            selectedCopies: runtime.selectedCopiesByPart[index],
            feedReleaseId: runtime.feedReleaseIdsByPart?.[index] }
        );
      },
    });
    dispatch.results.unshift(...prefix.slice(0,start));
    const joined = returning?.join;
    if (joined) repo.transaction(() => {
      runtime.assertWanted?.();
      dispatch.assertAssigned();
      for (const [index,{release}] of dispatch.results.entries()) {
        repo.authorizeDownload(joined,release.id);
        retainBookSelectedCopies(repo,release,runtime.selectedCopiesByPart[index]);
      }
      const releaseIds = dispatch.results.map(result => result.release.id);
      retainManualChoice(repo,request.bookId,request.mediaType,releaseIds.at(-1)!,request.parts.at(-1)!.title,
        {writerJobId:joined,releaseIds});
    });
  } finally {
    if (!request.manifestationId && runtime.audioEditionRequestId === undefined && manifestationId !== null && repo.assets.pruneEmptyManifestationIfUnreferenced(manifestationId)) {
      manifestationId = null;
    }
  }
  return {group:{manifestationId,results:dispatch.results},assertAssigned:dispatch.assertAssigned};
}

export function admitBookFormats(repo: BooksRepo, bookId:number, media:MediaType[] = [...bookFormats],
  options:AutoAcquireOptions = {}) {
  return repo.transaction(() => {
    const requested = media.length ? media : bookFormats;
    const pending = directedSearch(options) ? [] : repo.bookWriters(bookId,requested).filter(row => !row.specific);
    const plan = planAdmission(requested,pending.map(({job,items,writer}) => ({job,items,writers:[writer]})));
    const {primary,all} = dispatchAdmission(plan,{
      partition: items => items.map(item => [item]),
      resume: actions => repo.resumeWriters(actions),
      start: needed => repo.createJob({
        type: bookJobs.acquire,
        bookId,
        payload: {
          bookId,
          media: needed,
          ...(options.oneShot ? { oneShot:true } : {}),
          forceAgent: options.forceAgent === true,
          priorFailure: options.priorFailure === true,
          requireResult: options.requireResult === true,
          notifyOnFailure: options.notifyOnFailure === true,
          failureContext: options.failureContext ?? null,
          rejectedUrls: options.rejectedUrls ?? [],
          rejectedGuids: options.rejectedGuids ?? [],
          rejectedInfoHashes: options.rejectedInfoHashes ?? []
        }
      }).id,
    });
    return {jobId:primary!.acquisition, jobIds:all.map(row => row.acquisition)};
  });
}
