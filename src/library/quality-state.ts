import { acceptCandidate } from "@podible/engine/rules";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import path from "node:path";
import { activateVerified } from "@podible/engine/activation";
import { physicalFileProof } from "../media/file-inventory";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { AppSettings, AssetRow, JobRow, MediaType, ManifestationRow } from "../app-types";
import type { ModelProvider } from "@openai/agents-core";
import { assessBookQuality, bookQualityAssessmentSchema, type BookQualityAssessment } from "./quality";
import { assessBookUpgrade } from "./quality-agent";
import { PENDING_AUDIO_EDITION_SCORE } from "./audio-editions";

type BookQualityStore = Pick<BooksRepo, "getJob" | "acquisitionParts" | "bookReleases" | "transaction" | "getJsonState" | "setJsonState"> & { assets: Pick<BooksRepo["assets"], "getManifestation" | "setManifestationPreference" | "listAssetsByManifestation" | "findAssetByImportKey" | "getAssetFiles" | "listManifestationsByBook" | "editions" | "isManifestationBlocked"> } & { catalog: Pick<BooksRepo["catalog"], "getBookRow"> };

export const bookManualSelectionKey = (bookId: number, media: MediaType) => `book-quality-manual:${bookId}:${media}`;
export const bookUpgradeKey = (id: number) => `book-quality-upgrade:${id}`;
const bookRepairKey = (id: number) => `book-quality-repair:${id}`;
const repairSchema = z.object({
  bookId: z.number().int().positive(), media: z.enum(["audio", "ebook"]),
  candidateId: z.number().int().positive(), parts: z.number().int().positive(),
  reviewJobId: z.number().int().positive(), manualStamp: z.string(),
  status: z.enum(["staged", "active", "retained"]), reason: z.string().nullable(),
});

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

export function stageBookRepair(repo: BookQualityStore, input: {
  bookId: number; media: MediaType; candidateId: number; parts: number; reviewJobId: number;
}) {
  repo.transaction(() => {
    validateBookRepair(repo, input.bookId, input.media, input.reviewJobId);
    const key = bookRepairKey(input.candidateId), existing = repo.getJsonState(key);
    if (existing) {
      const prior = repairSchema.parse(existing);
      if (prior.bookId !== input.bookId || prior.media !== input.media || prior.parts !== input.parts ||
        prior.reviewJobId !== input.reviewJobId) throw new Error("Book repair intent changed");
      return;
    }
    const candidate = repo.assets.getManifestation(input.candidateId);
    if (!candidate || candidate.book_id !== input.bookId || candidate.kind !== input.media)
      throw new Error("Book repair candidate changed identity");
    repo.assets.setManifestationPreference(candidate.id, -1);
    repo.setJsonState(key, repairSchema.parse({ ...input, status: "staged", reason: null,
      manualStamp: JSON.stringify(repo.getJsonState(bookManualSelectionKey(input.bookId, input.media))) }));
  });
}
const baselineSchema = z.object({ id: z.number().int().positive(), fingerprint: z.string(), facts: z.unknown() });
const selection = z.object({
  jobId: z.number().int().positive(),
  offers: z.array(z.string().regex(/^[a-f0-9]{64}$/)).min(2),
});
const publication = z.object({
  version: z.literal(1), bookId: z.number().int().positive(), media: z.enum(["audio", "ebook"]),
  candidateId: z.number().int().positive(), parts: z.number().int().positive(),
  status: z.enum(["staged", "active", "retained"]), reason: z.string().nullable(),
});
const intentSchema = z.union([
  publication.extend({ baseline: baselineSchema, preflight: bookQualityAssessmentSchema, assessment: bookQualityAssessmentSchema.nullable() }),
  publication.extend({ baseline: z.null(), preflight: z.null(), assessment: z.null(), parts: z.number().int().min(2),
    selection: selection.optional() }).refine(intent => !intent.selection || intent.selection.offers.length === intent.parts),
]);
export type BookUpgradeBaseline = z.infer<typeof baselineSchema>;

export function pendingBookReview(repo: Pick<BookQualityStore,"getJsonState">, bookId: number, media: MediaType, id: number) {
  const raw = repo.getJsonState(bookUpgradeKey(id));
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
  { baseline: null; preflight: null; selection?: z.infer<typeof selection> })) {
  return repo.transaction(() => {
    const existing = repo.getJsonState(bookUpgradeKey(input.candidateId));
    if (existing) {
      const intent = intentSchema.parse(existing);
      if (intent.bookId !== input.bookId || intent.media !== input.media || intent.parts !== input.parts ||
        intent.baseline?.fingerprint !== input.baseline?.fingerprint ||
        (intent.baseline === null && input.baseline === null && intent.selection &&
          !isDeepStrictEqual(intent.selection.offers,input.selection?.offers))) throw new Error("Book upgrade intent changed");
      return;
    }
    const baseline = currentBookQualityBaseline(repo, input.bookId, input.media);
    const candidate = repo.assets.getManifestation(input.candidateId);
    if (!bookAutomaticUpgradeAllowed(repo, input.bookId, input.media) ||
      baseline?.fingerprint !== input.baseline?.fingerprint || !candidate || candidate.book_id !== input.bookId ||
      candidate.kind !== input.media || candidate.id === baseline?.id || (input.preflight && !assessBookQuality(input.preflight).upgrade))
      throw new Error("Book upgrade baseline, manual choice or compatibility changed");
    const pendingScore = input.baseline ? -1 : PENDING_AUDIO_EDITION_SCORE;
    if (candidate.preferred_score !== pendingScore) repo.assets.setManifestationPreference(candidate.id, pendingScore);
    repo.setJsonState(bookUpgradeKey(candidate.id), intentSchema.parse({ ...input, version: 1,
      status: "staged", reason: null, assessment: null }));
  });
}

// Only an absent mapping permits legacy recovery. A reservation must match
// the asset actually imported by its writer, even if the release was retried.
export function bookPartWriters(repo: BookQualityStore, intent: { candidateId: number; bookId: number; parts: number },
  assets: readonly AssetRow[]) {
  const id = "book:" + intent.candidateId;
  const choice = repo.acquisitionParts?.get(id);
  if (!choice) return { kind: "unmapped" } as const;
  if (choice.version !== id || choice.slots.length !== intent.parts || assets.length !== intent.parts)
    return { kind: "mismatch" } as const;
  const writers: JobRow[] = [];
  for (const [index, slot] of choice.slots.entries()) {
    const asset = assets[index]!;
    if (slot.role !== "delegate" || slot.writer === null || asset.manifestation_id !== intent.candidateId || asset.book_id !== intent.bookId ||
        asset.sequence_in_manifestation !== index || !asset.source_release_id || slot.release !== "book:" + asset.source_release_id)
      return { kind: "mismatch" } as const;
    const writer = repo.getJob(slot.writer);
    if (writer?.type !== "download" || writer.book_id !== intent.bookId || writer.release_id !== asset.source_release_id ||
        repo.assets.findAssetByImportKey("import:" + writer.id)?.id !== asset.id)
      return { kind: "mismatch" } as const;
    writers.push(writer);
  }
  return { kind: "mapped", writers } as const;
}

function orderedParts(assets: Assets, intent: { parts: number; bookId: number; media: MediaType }) {
  return assets.length === intent.parts && assets.every((asset, index) =>
    asset.sequence_in_manifestation === index && asset.files.length > 0 && asset.release &&
    asset.release.book_id === intent.bookId && asset.release.media_type === intent.media && asset.release.status === "imported");
}

/** Import success is not promotion: wait for every ordered part and recheck actual files. */
export async function finalizeBookUpgrade(repo: BookQualityStore, settings: AppSettings, manifestationId: number,
  modelProvider?: ModelProvider, assertActive = () => {}, assertWanted?: () => void) {
  const repair = repo.getJsonState(bookRepairKey(manifestationId));
  const key = repair ? bookRepairKey(manifestationId) : bookUpgradeKey(manifestationId);
  const raw = repair ?? repo.getJsonState(key);
  if (!raw) return "ordinary";
  const schema = repair ? repairSchema : intentSchema;
  const intent = schema.parse(raw);
  if (intent.status !== "staged") return intent.status;
  const repairing = "reviewJobId" in intent;
  const initial = !repairing && intent.baseline === null;
  const { bookId, media, candidateId } = intent;
  if (repairing) validateBookRepair(repo, bookId, media, intent.reviewJobId);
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
  let evidence: { assets: Assets; facts: ReturnType<typeof factsFor>; ordered: boolean } | undefined;

  // Every outcome, including a failed proof, must defer to an earlier finalizer.
  function finish(rejection: string | null) {
    const current = schema.parse(repo.getJsonState(key));
    if (current.status !== "staged") return current.status;
    if (!isDeepStrictEqual(current, intent)) throw new Error("Book publication intent changed");
    if (rejection === null) {
      assertWanted?.();
      if (repo.assets.isManifestationBlocked(candidateId)) rejection = defective;
      else if (repairing) {
        if (intent.manualStamp !== JSON.stringify(repo.getJsonState(bookManualSelectionKey(bookId, media)))) rejection = changed;
      } else if (intent.baseline === null) {
        // A verified initial edition may become an alternate, never replace a concurrent selection.
        if (repo.assets.editions(bookId)[media] || !bookAutomaticUpgradeAllowed(repo, bookId, media)) {
          repo.assets.setManifestationPreference(candidateId, -1);
          rejection = changed;
        }
      } else if (currentBookQualityBaseline(repo, bookId, media)?.fingerprint !== intent.baseline.fingerprint ||
          !bookAutomaticUpgradeAllowed(repo, bookId, media)) rejection = changed;
    }
    const status = rejection === null ? "active" : "retained";
    if (status === "active") {
      const score = initial ? 0 : Math.max(0, ...repo.assets.listManifestationsByBook(bookId).filter(row => row.kind === media).map(row => row.preferred_score)) + 1;
      repo.assets.setManifestationPreference(candidateId, score);
    }
    repo.setJsonState(key, repairing
      ? { ...intent, status, reason: rejection ?? "Verified replacement of a user-reported invalid edition; original bytes retained" }
      : { ...intent, status, reason: rejection ?? (initial ? "Verified initial edition" : assessment!.reason), assessment });
    return status;
  }

  return activateVerified({
    batch: { scope:[media + ":" + bookId] },
    assertActive,
    transaction: commit => repo.transaction(commit),
    bindings() {
      const row = repo.assets.getManifestation(candidateId);
      if (!row || row.book_id !== bookId || row.kind !== media) return [];
      const assets = assetsFor(repo, row);
      const facts = factsFor(row, assets);
      const parts = bookPartWriters(repo, intent, assets);
      const ordered = parts.kind !== "mismatch" && orderedParts(assets, intent);
      // The proof and review use the very same rows as the first binding.
      evidence ??= { assets, facts, ordered };
      return [{ itemId: media + ":" + bookId, identity: JSON.stringify([
        fingerprint(row, assets, facts), ordered, parts.kind === "mapped" ? parts.writers.map(job => job.id) : parts.kind,
        assets.map(a => [a.id, a.sequence_in_manifestation, a.source_release_id]),
      ]) }];
    },
    async verify() {
      const { assets, facts, ordered } = evidence!;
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
      const review = await assessBookUpgrade(settings, {
        title: book.title, author: book.author, description: book.description?.slice(0, 8000) ?? null,
        media, editionPreference: settings.agents.editionPreference, phase: "imported",
        current: baseline.facts, candidate: facts,
      }, modelProvider);
      assessment = review;
      if (!review || !acceptCandidate("imported", { eligibility: "eligible", improvesOrRepairs: () => assessBookQuality(review).upgrade }))
        return reject(review?.reason ?? "No quality reviewer available");
      return await physicalProof() === proof || reject("Imported bytes changed while reviewing upgrade");
    },
    unverified: () => finish(reason),
    changed: () => finish(changed),
    promote: () => finish(null),
  });
}
