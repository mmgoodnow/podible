import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import path from "node:path";
import { activateSelection } from "@podible/engine/activation";
import { physicalFileProof } from "../media/file-inventory";
import type { z } from "zod";
import { intentSchema, repairSchema, type selection, type BookUpgradeBaseline } from "./quality-intent";
export type { BookUpgradeBaseline } from "./quality-intent";
import type { BooksRepo } from "../repo";
import type { AppSettings, MediaType, ManifestationRow } from "../app-types";
import type { ModelProvider } from "@openai/agents-core";
import { assessBookQuality, type BookQualityAssessment } from "./quality";
import { reviewBookCandidate } from "./quality-agent";
import { bookPartWriters } from "./book-parts";
import { PENDING_EDITION_SCORE } from "./asset-selection";

type BookQualityStore = Pick<BooksRepo, "getJob" | "acquisitionParts" | "bookReleases" | "transaction" | "getJsonState"> & {
  assets: Pick<BooksRepo["assets"], "reviews" | "getManifestation" | "setManifestationPreference" | "listAssetsByManifestation" |
    "producerForAsset" | "editionPublisher" | "getAssetFiles" | "listManifestationsByBook" | "editions" | "isManifestationBlocked">;
  catalog: Pick<BooksRepo["catalog"], "getBookRow">;
  bookTorrents: Pick<BooksRepo["bookTorrents"],"get">;
};

export const bookManualSelectionKey = (bookId: number, media: MediaType) => `book-quality-manual:${bookId}:${media}`;
/** A server-created user report, not priorFailure or an upgrade retry, grants repair authority. */
export function validateBookRepair(repo: BookQualityStore, bookId: number, media: MediaType, reviewJobId: number) {
  const job = repo.getJob(reviewJobId);
  const payload = job?.payload_json ? JSON.parse(job.payload_json) : null;
  const release = job?.release_id ? repo.bookReleases.get(job.release_id) : null;
  if (!job || job.type !== "import" || payload?.userReportedIssue !== true || !release ||
    release.book_id !== bookId || release.media_type !== media || (job.book_id !== null && job.book_id !== bookId))
    throw new Error("Invalid explicit book repair provenance");
  return release;
}

function reportedSource(repo: BookQualityStore, release: ReturnType<typeof validateBookRepair>) {
  return {releaseId:release.id,nativeId:release.info_hash,clientId:repo.bookTorrents.get(release.info_hash)?.client_id ?? null};
}

export function stageBookRepair(repo: BookQualityStore, input: {
  bookId: number; media: MediaType; candidateId: number; parts: number; reviewJobId: number;
}, inspected?:ReturnType<typeof reportedSource>) {
  repo.transaction(() => {
    const report = validateBookRepair(repo, input.bookId, input.media, input.reviewJobId);
    const reported = reportedSource(repo, report);
    if (inspected && !isDeepStrictEqual(inspected,reported)) throw new Error("Repair source changed during inspection");
    const existing = repo.assets.reviews.get("book:" + input.candidateId, "repair");
    if (existing) {
      const prior = repairSchema.parse(existing);
      if (prior.bookId !== input.bookId || prior.media !== input.media || prior.parts !== input.parts ||
        prior.reviewJobId !== input.reviewJobId || (inspected && !isDeepStrictEqual(prior.reported,inspected)))
        throw new Error("Book repair intent changed");
      return;
    }
    const candidate = repo.assets.getManifestation(input.candidateId);
    if (!candidate || candidate.book_id !== input.bookId || candidate.kind !== input.media)
      throw new Error("Book repair candidate changed identity");
    repo.assets.setManifestationPreference(candidate.id, PENDING_EDITION_SCORE);
    repo.assets.reviews.stage("book:" + candidate.id, input.media + ":" + input.bookId, "repair", repairSchema.parse({ ...input, status: "staged", reason: null,
      reported,
      manualStamp: JSON.stringify(repo.getJsonState(bookManualSelectionKey(input.bookId, input.media))) }));
  });
}

export function pendingBookReview(repo: Pick<BookQualityStore,"assets">, bookId: number, media: MediaType, id: number) {
  const raw = repo.assets.reviews.get("book:" + id, "upgrade");
  if (!raw) return;
  const intent = intentSchema.parse(raw);
  if (intent.bookId !== bookId || intent.media !== media || intent.candidateId !== id)
    throw new Error("Book publication intent changed identity");
  return intent.status === "staged" ? intent : undefined;
}

function assetsFor(repo: BookQualityStore, manifestation: ManifestationRow) {
  return repo.assets.listAssetsByManifestation(manifestation.id).map(asset => ({
    ...asset, files: repo.assets.getAssetFiles(asset.id),
    release: asset.source_release_id === null ? null : repo.bookReleases.get(asset.source_release_id),
  }));
}

type Assets = ReturnType<typeof assetsFor>;

function factsFor(manifestation: ManifestationRow, assets: Assets) {
  return {
    label: manifestation.label, editionNote: manifestation.edition_note,
    selectionNote: manifestation.selection_note, language: manifestation.language,
    assets: assets.filter(asset => asset.files.length > 0).map(asset => ({
      format: asset.mime, durationMs: asset.duration_ms, sizeBytes: asset.total_size,
      releaseTitle: asset.release?.title ?? null,
      files: asset.files.map(file => ({ name: path.basename(file.identity_path || file.source_path || file.path), sizeBytes: file.size, durationMs: file.duration_ms })),
    })),
  };
}

function fingerprint(manifestation: ManifestationRow, assets: Assets, facts: ReturnType<typeof factsFor>) {
  return createHash("sha256").update(JSON.stringify({
    id: manifestation.id, preference: manifestation.preferred_score,
    facts,
    files: assets.flatMap(asset => asset.files.map(file => [file.id, file.path, file.size])),
  })).digest("hex");
}

export function currentBookQualityBaseline(repo: BookQualityStore, bookId: number, media: MediaType): BookUpgradeBaseline | null {
  const manifestation = repo.assets.editions(bookId)[media]?.manifestation;
  if (!manifestation) return null;
  const assets = assetsFor(repo, manifestation);
  if (!assets.some(asset => !asset.release || asset.release.status !== "failed")) return null;
  const facts = factsFor(manifestation, assets);
  return { id: manifestation.id, fingerprint: fingerprint(manifestation, assets, facts), facts };
}

export function bookAutomaticUpgradeAllowed(repo: Pick<BookQualityStore, "getJsonState">, bookId: number, media: MediaType): boolean {
  return repo.getJsonState(bookManualSelectionKey(bookId, media)) === null;
}

export function stageBookUpgrade(repo: BookQualityStore, input: {
  bookId: number; media: MediaType; candidateId: number; parts: number;
} & ({ baseline: BookUpgradeBaseline; preflight: BookQualityAssessment } |
  { baseline: null; preflight: null; manual?: true; selection?: z.infer<typeof selection> })) {
  return repo.transaction(() => {
    const existing = repo.assets.reviews.get("book:" + input.candidateId, "upgrade");
    if (existing) {
      const intent = intentSchema.parse(existing);
      if (intent.bookId !== input.bookId || intent.media !== input.media || intent.parts !== input.parts ||
        intent.baseline?.fingerprint !== input.baseline?.fingerprint ||
        (intent.baseline === null && input.baseline === null && (intent.manual !== input.manual ||
          (intent.selection && !isDeepStrictEqual(intent.selection.offers,input.selection?.offers))))) throw new Error("Book upgrade intent changed");
      return;
    }
    const baseline = currentBookQualityBaseline(repo, input.bookId, input.media);
    const candidate = repo.assets.getManifestation(input.candidateId);
    const manual = input.baseline === null && input.manual;
    if ((!manual && (!bookAutomaticUpgradeAllowed(repo, input.bookId, input.media) ||
      baseline?.fingerprint !== input.baseline?.fingerprint)) || !candidate || candidate.book_id !== input.bookId ||
      candidate.kind !== input.media || candidate.id === baseline?.id || (input.preflight && !assessBookQuality(input.preflight).upgrade))
      throw new Error("Book upgrade baseline, manual choice or compatibility changed");
    if (candidate.preferred_score !== PENDING_EDITION_SCORE)
      repo.assets.setManifestationPreference(candidate.id, PENDING_EDITION_SCORE);
    repo.assets.reviews.stage("book:" + candidate.id, input.media + ":" + input.bookId, "upgrade", intentSchema.parse({ ...input, version: 1,
      status: "staged", reason: null, assessment: null }));
  });
}

function orderedParts(assets: Assets, intent: { parts: number; bookId: number; media: MediaType }) {
  return assets.length === intent.parts && assets.every((asset, index) =>
    asset.sequence_in_manifestation === index && asset.files.length > 0 && asset.release &&
    asset.release.book_id === intent.bookId && asset.release.media_type === intent.media && asset.release.status === "imported");
}

/** Import success is not promotion: wait for every ordered part and recheck actual files. */
export async function finalizeBookUpgrade(repo: BookQualityStore, settings: AppSettings, manifestationId: number,
  modelProvider?: ModelProvider, assertActive = () => {}, assertWanted?: () => void) {
  const version = "book:" + manifestationId;
  const repair = repo.assets.reviews.get(version, "repair");
  const purpose = repair ? "repair" : "upgrade";
  const raw = repair ?? repo.assets.reviews.get(version, purpose);
  if (!raw) return "ordinary";
  const schema = repair ? repairSchema : intentSchema;
  const intent = schema.parse(raw);
  if (intent.status !== "staged") return intent.status;
  const repairing = "reviewJobId" in intent;
  const initial = !repairing && intent.baseline === null;
  const { bookId, media, candidateId } = intent;
  const candidate = repo.assets.getManifestation(manifestationId);
  if (candidateId !== manifestationId || !candidate || candidate.book_id !== bookId || candidate.kind !== media)
    throw new Error(repairing ? "Book repair candidate changed identity" : "Book upgrade candidate changed identity");
  if (repo.assets.listAssetsByManifestation(candidateId).length < intent.parts) return "waiting";

  const changed = repairing ? "Files, ordered parts or manual choice changed" : "Selection changed while reviewing imported upgrade";
  const defective = "Book contains a confirmed defective release";
  let reason = changed;
  function reject(message: string) {
    reason = message;
    return false;
  }
  let assessment: BookQualityAssessment | null = null;
  // Every outcome, including a failed proof, must defer to an earlier finalizer.
  function finish(outcome: string | { assets:Assets; publisher:ReturnType<BookQualityStore["assets"]["editionPublisher"]> }) {
    let rejection = typeof outcome === "string" ? outcome : null;
    const current = schema.parse(repo.assets.reviews.get(version, purpose));
    if (current.status !== "staged") return current.status;
    if (!isDeepStrictEqual(current, intent)) throw new Error("Book publication intent changed");
    if (typeof outcome !== "string") {
      assertWanted?.();
      if (repo.assets.isManifestationBlocked(candidateId)) rejection = defective;
      else if (repairing) {
        if (intent.manualStamp !== JSON.stringify(repo.getJsonState(bookManualSelectionKey(bookId, media)))) rejection = changed;
      } else if (intent.baseline === null) {
        // A verified initial edition may become an alternate, never replace a concurrent selection.
        const choice = repo.getJsonState<{releaseId?:number;writerJobId?:number;releaseIds?:number[]}>(
          bookManualSelectionKey(bookId,media));
        // A manual join authorizes the original writer's entire ordered set,
        // never just the last release or a later writer of the same files.
        let selected = !!intent.manual;
        if (choice && (choice.writerJobId !== undefined || choice.releaseIds !== undefined)) {
          const {writerJobId,releaseIds} = choice;
          selected = intent.parts > 1 && !!writerJobId && Array.isArray(releaseIds) &&
            releaseIds.length === intent.parts && choice.releaseId === releaseIds.at(-1) &&
            outcome.assets.every((asset,i) => asset.source_release_id === releaseIds[i] &&
              repo.assets.producerForAsset(asset.id) === writerJobId);
        } else if (choice?.releaseId !== undefined) {
          selected = (intent.manual || intent.parts === 1) && outcome.assets.some(a => a.source_release_id === choice.releaseId);
        }
        if (repo.assets.editions(bookId)[media] || (choice !== null && !selected)) {
          repo.assets.setManifestationPreference(candidateId, -1);
          rejection = selected ? "Verified manual alternate" : changed;
        }
      } else if (currentBookQualityBaseline(repo, bookId, media)?.fingerprint !== intent.baseline.fingerprint ||
          !bookAutomaticUpgradeAllowed(repo, bookId, media)) rejection = changed;
    }
    const status = rejection === null ? "active" : "retained";
    if (status === "active" && typeof outcome !== "string") {
      const score = initial ? 0 : Math.max(0, ...repo.assets.listManifestationsByBook(bookId).filter(row => row.kind === media).map(row => row.preferred_score)) + 1;
      repo.assets.setManifestationPreference(candidateId, score, outcome.publisher);
    }
    repo.assets.reviews.finish(version, purpose, repairing
      ? { ...intent, status, reason: rejection ?? "Verified replacement of a user-reported invalid edition; original bytes retained" }
      : { ...intent, status, reason: rejection ?? (initial ? "Verified initial edition" : assessment!.reason), assessment });
    return status;
  }

  const activation = await activateSelection({
    assertActive,
    transaction: commit => repo.transaction(commit),
    read() {
      const report = repairing ? validateBookRepair(repo, bookId, media, intent.reviewJobId) : null;
      const row = repo.assets.getManifestation(candidateId);
      if (!row || row.book_id !== bookId || row.kind !== media) return;
      const assets = assetsFor(repo, row);
      const facts = factsFor(row, assets);
      const parts = bookPartWriters(repo, intent, assets);
      const ordered = parts.kind !== "mismatch" && orderedParts(assets, intent);
      const evidence = { assets, facts, ordered, publisher:parts.kind === "mapped" ? parts.choice.publisher : null };
      const bindings = [{ itemId: media + ":" + bookId, identity: JSON.stringify([
        fingerprint(row, assets, facts), report?.id, report?.info_hash, ordered, parts.kind === "mapped" ? parts.choice : parts.kind,
        assets.map(a => [a.id, a.sequence_in_manifestation, a.source_release_id]),
      ]) }];
      return {bindings,evidence};
    },
    async verify({assets,facts,ordered}) {
      const physicalProof = () => physicalFileProof(assets.flatMap(asset => asset.files));
      if (repairing) return ordered && await physicalProof() !== null;
      if (!ordered) return reject("Incomplete or changed ordered parts");
      if (repo.assets.isManifestationBlocked(candidateId)) return reject(defective);
      const proof = await physicalProof();
      if (proof === null) return reject("Imported file identity or size is not verified");
      if (intent.baseline === null) return true;
      const baseline = currentBookQualityBaseline(repo, bookId, media);
      if (!baseline || baseline.fingerprint !== intent.baseline.fingerprint || !bookAutomaticUpgradeAllowed(repo, bookId, media))
        return reject("Existing or manual selection changed");
      const book = repo.catalog.getBookRow(bookId);
      if (!book) return reject("Book no longer exists");
      const review = await reviewBookCandidate(settings, modelProvider, book,
        { phase: "imported", media, current: baseline.facts, candidate: facts });
      assessment = review.assessment;
      if (!review.accepted) return reject(assessment?.reason ?? "No quality reviewer available");
      return await physicalProof() === proof || reject("Imported bytes changed while reviewing upgrade");
    },
    unverified: () => finish(reason),
    changed: () => finish(changed),
    promote: evidence => finish(evidence),
  });
  if (!activation) throw new Error("Book publication candidate disappeared");
  return activation.result;
}
