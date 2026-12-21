import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import path from "node:path";
import { activateSelection } from "@podible/engine/activation";
import { physicalFileProof } from "../media/file-inventory";
import type { z } from "zod";
import { bookManualSelectionKey, bookAutomaticUpgradeAllowed, intentSchema, repairSchema, type selection, type BookUpgradeBaseline } from "./quality-intent";
export type { BookUpgradeBaseline } from "./quality-intent";
import type { JobStore } from "../db/job-store";
import type { BookCatalog } from "./book-catalog";
import type { BookAssets } from "./book-assets";
import type { BookTorrentsRepo } from "../media/book-torrents";
import type { MediaType, ManifestationRow } from "../app-types";
import { PENDING_EDITION_SCORE, assessBookQuality, type BookQualityAssessment } from "@podible/books/quality";
import type { reviewBookCandidate } from "./quality-agent";
import { bookPartWriters } from "./book-parts";

type QualityFacts = {
  assets: Pick<BookAssets, "listAssetsByManifestation" | "getAssetFiles" | "editions">;
  bookReleases: Parameters<typeof bookPartWriters>[0]["bookReleases"];
};
type Report = Pick<JobStore,"getJob"> & Pick<QualityFacts,"bookReleases">;
type Torrent = {bookTorrents: Pick<BookTorrentsRepo,"get">};
type Pending = {assets:{reviews:Pick<BookAssets["reviews"],"get">}};
type Review = Pending & Pick<JobStore,"transaction"> & {
  getJsonState<T>(key:string):T | null;
  assets:Pick<BookAssets,"getManifestation" | "editions">;
};
type Stage = Review & {
  assets:Pick<BookAssets,"setManifestationPreference"> & {reviews:Pick<BookAssets["reviews"],"stage">};
};
type Publication = Review & QualityFacts & Parameters<typeof bookPartWriters>[0] & {
  assets: Pick<BookAssets,"stageSelection" | "settleSelection" | "isManifestationBlocked"> &
    {reviews:Pick<BookAssets["reviews"],"finish">};
  catalog:Pick<BookCatalog,"getBookRow">;
};
type Reviewer = (book:Parameters<typeof reviewBookCandidate>[2],
  evidence:Extract<Parameters<typeof reviewBookCandidate>[3],{phase:"imported"}>) => ReturnType<typeof reviewBookCandidate>;

export { bookManualSelectionKey, bookAutomaticUpgradeAllowed };
/** A server-created user report, not priorFailure or an upgrade retry, grants repair authority. */
export function validateBookRepair(repo: Report, bookId: number, media: MediaType, reviewJobId: number) {
  const job = repo.getJob(reviewJobId);
  const payload = job?.payload_json ? JSON.parse(job.payload_json) : null;
  const release = job?.release_id ? repo.bookReleases.get(job.release_id) : null;
  if (!job || job.type !== "import" || payload?.userReportedIssue !== true || !release ||
    release.book_id !== bookId || release.media_type !== media || (job.book_id !== null && job.book_id !== bookId))
    throw new Error("Invalid explicit book repair provenance");
  return release;
}

function reportedSource(repo: Torrent, release: ReturnType<typeof validateBookRepair>) {
  return {releaseId:release.id,nativeId:release.info_hash,clientId:repo.bookTorrents.get(release.info_hash)?.client_id ?? null};
}

export function stageBookRepair(repo: Stage & Report & Torrent, input: {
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
      reported, incumbent:repo.assets.editions(input.bookId)[input.media]?.manifestation.id ?? null,
      manualStamp: JSON.stringify(repo.getJsonState(bookManualSelectionKey(input.bookId, input.media))) }));
  });
}

export function pendingBookReview(repo: Pending, bookId: number, media: MediaType, id: number) {
  const raw = repo.assets.reviews.get("book:" + id, "upgrade");
  if (!raw) return;
  const intent = intentSchema.parse(raw);
  if (intent.bookId !== bookId || intent.media !== media || intent.candidateId !== id)
    throw new Error("Book publication intent changed identity");
  return intent.status === "staged" ? intent : undefined;
}

function assetsFor(repo: QualityFacts, manifestation: ManifestationRow) {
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

export function currentBookQualityBaseline(repo: QualityFacts, bookId: number, media: MediaType): BookUpgradeBaseline | null {
  const manifestation = repo.assets.editions(bookId)[media]?.manifestation;
  if (!manifestation) return null;
  const assets = assetsFor(repo, manifestation);
  if (!assets.some(asset => !asset.release || asset.release.status !== "failed")) return null;
  const facts = factsFor(manifestation, assets);
  return { id: manifestation.id, fingerprint: fingerprint(manifestation, assets, facts), facts };
}

export function stageBookUpgrade(repo: Stage & QualityFacts, input: {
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

/** Import success is not promotion: wait for every ordered part and recheck actual files. */
export async function finalizeBookUpgrade(repo: Publication, reviewCandidate: Reviewer, manifestationId: number,
  assertActive: () => void, assertWanted?: () => void) {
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

  const incumbent = repairing ? intent.incumbent : intent.baseline?.id ?? null;
  const changed = repairing ? "Files, ordered parts or manual choice changed" : "Selection changed while reviewing imported upgrade";
  const defective = "Book contains a confirmed defective release";
  let assessment: BookQualityAssessment | null = null;
  let selected = false;
  const activation = await activateSelection({
    assertActive, ledger:repo.assets, version:candidate, incumbent:incumbent ?? null, initial, changed,
    transaction: commit => repo.transaction(() => {
      const current = schema.parse(repo.assets.reviews.get(version, purpose));
      if (current.status !== "staged") return current.status;
      if (!isDeepStrictEqual(current, intent)) throw new Error("Book publication intent changed");
      return commit();
    }),
    rejection({assets}) {
      assertWanted?.();
      if (repo.assets.isManifestationBlocked(candidateId)) return defective;
      const choice = repo.getJsonState<{releaseId?:number;writerJobId?:number;releaseIds?:number[]}>(
        bookManualSelectionKey(bookId,media));
      if (repairing) return incumbent !== undefined && intent.manualStamp === JSON.stringify(choice) ? null : changed;
      if (intent.baseline) return currentBookQualityBaseline(repo,bookId,media)?.fingerprint === intent.baseline.fingerprint &&
        choice === null && assessment && assessBookQuality(assessment).upgrade ? null : changed;
      // A manual join authorizes the original writer's entire ordered set.
      const {writerJobId,releaseIds,releaseId} = choice ?? {};
      selected = !!intent.manual;
      if (writerJobId !== undefined || releaseIds !== undefined)
        selected = intent.parts > 1 && !!writerJobId && Array.isArray(releaseIds) &&
          releaseIds.length === intent.parts && releaseId === releaseIds.at(-1) &&
          assets.every((asset,i) => asset.source_release_id === releaseIds[i] &&
            repo.assets.producerForAsset(asset.id) === writerJobId);
      else if (releaseId !== undefined)
        selected = (intent.manual || intent.parts === 1) && assets.some(a=>a.source_release_id===releaseId);
      return choice === null || selected ? null : changed;
    },
    record(status,reason) {
      if (status==="retained" && initial && selected) reason = "Verified manual alternate";
      repo.assets.reviews.finish(version, purpose, repairing
        ? { ...intent, status, reason: reason ?? "Verified replacement of a user-reported invalid edition; original bytes retained" }
        : { ...intent, status, reason: reason ?? (initial ? "Verified initial edition" : assessment!.reason), assessment });
    },
    read() {
      const report = repairing ? validateBookRepair(repo, bookId, media, intent.reviewJobId) : null;
      const row = repo.assets.getManifestation(candidateId);
      if (!row || row.book_id !== bookId || row.kind !== media) return;
      const assets = assetsFor(repo, row);
      const facts = factsFor(row, assets);
      const parts = bookPartWriters(repo, intent, assets);
      const ordered = parts.kind === "mapped" && assets.every(({files,release}) =>
        files.length && release?.book_id===bookId && release.media_type===media && release.status==="imported");
      const publisher = ordered ? parts.choice.publisher : null;
      const bindings = [{ itemId: media + ":" + bookId, identity: JSON.stringify([
        fingerprint(row, assets, facts), report?.id, report?.info_hash, ordered, parts.kind === "mapped" ? parts.choice : parts.kind,
        assets.map(a => [a.id, a.sequence_in_manifestation, a.source_release_id]),
      ]) }];
      return {bindings,publisher,evidence:{assets,facts,ordered}};
    },
    async verify({assets,facts,ordered}) {
      const physicalProof = () => physicalFileProof(assets.flatMap(asset => asset.files));
      if (repairing) return ordered && await physicalProof() !== null ? null : changed;
      if (!ordered) return "Incomplete or changed ordered parts";
      if (repo.assets.isManifestationBlocked(candidateId)) return defective;
      const proof = await physicalProof();
      if (proof === null) return "Imported file identity or size is not verified";
      if (intent.baseline === null) return null;
      const baseline = currentBookQualityBaseline(repo, bookId, media);
      if (!baseline || baseline.fingerprint !== intent.baseline.fingerprint || !bookAutomaticUpgradeAllowed(repo, bookId, media))
        return "Existing or manual selection changed";
      const book = repo.catalog.getBookRow(bookId);
      if (!book) return "Book no longer exists";
      const review = await reviewCandidate(book,
        { phase: "imported", media, current: baseline.facts, candidate: facts });
      assessment = review.assessment;
      if (!review.accepted) return assessment?.reason ?? "No quality reviewer available";
      return await physicalProof() === proof ? null : "Imported bytes changed while reviewing upgrade";
    },
  });
  if (!activation) throw new Error("Book publication candidate disappeared");
  return activation;
}
