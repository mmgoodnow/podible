import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { activateSelection } from "@podible/engine/activation";
import { physicalFileProof } from "../media/file-inventory";
import type { z } from "zod";
import { bookManualSelectionKey, hasManualBookSelection, initialSchema, repairSchema, type selection } from "./quality-intent";
import type { JobStore } from "../db/job-store";
import type { BookAssets } from "./book-assets";
import type { BookTorrentsRepo } from "../media/book-torrents";
import type { MediaType, ManifestationRow } from "../app-types";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { bookPartWriters } from "./book-parts";

type EditionReads = {
  assets: Pick<BookAssets, "listAssetsByManifestation" | "getAssetFiles" | "editions">;
  bookReleases: Parameters<typeof bookPartWriters>[0]["bookReleases"];
};
type Report = Pick<JobStore,"getJob"> & Pick<EditionReads,"bookReleases">;
type Torrent = {bookTorrents: Pick<BookTorrentsRepo,"get">};
type Pending = {assets:{reviews:Pick<BookAssets["reviews"],"get">}};
type Review = Pending & Pick<JobStore,"transaction"> & {
  getJsonState<T>(key:string):T | null;
  assets:Pick<BookAssets,"getManifestation" | "editions">;
};
type Stage = Review & {
  assets:Pick<BookAssets,"setManifestationPreference"> & {reviews:Pick<BookAssets["reviews"],"stage">};
};
type Publication = Review & EditionReads & Parameters<typeof bookPartWriters>[0] & {
  assets: Pick<BookAssets,"stageSelection" | "settleSelection" | "isManifestationBlocked"> &
    {reviews:Pick<BookAssets["reviews"],"finish">};
};

export { bookManualSelectionKey };
/** Only a server-created user report grants repair authority. */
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

function assetsFor(repo: EditionReads, manifestation: ManifestationRow) {
  return repo.assets.listAssetsByManifestation(manifestation.id).map(asset => ({
    ...asset, files: repo.assets.getAssetFiles(asset.id),
    release: asset.source_release_id === null ? null : repo.bookReleases.get(asset.source_release_id),
  }));
}

export function stageInitialBook(repo: Stage, input: {
  bookId: number; media: MediaType; candidateId: number; parts: number;
  manual?: true; selection?: z.infer<typeof selection>;
}) {
  return repo.transaction(() => {
    const version = "book:" + input.candidateId;
    const existing = repo.assets.reviews.get(version, "upgrade");
    if (existing) {
      const intent = initialSchema.parse(existing);
      if (intent.bookId !== input.bookId || intent.media !== input.media || intent.parts !== input.parts ||
          intent.candidateId !== input.candidateId || intent.manual !== input.manual ||
          !isDeepStrictEqual(intent.selection, input.selection)) throw Error("Book import intent changed");
      return;
    }
    const candidate = repo.assets.getManifestation(input.candidateId);
    const incumbent = repo.assets.editions(input.bookId)[input.media];
    if ((!input.manual && (hasManualBookSelection(repo, input.bookId, input.media) || incumbent)) ||
        !candidate || candidate.book_id !== input.bookId || candidate.kind !== input.media ||
        candidate.id === incumbent?.manifestation.id) throw Error("Book import destination or manual choice changed");
    if (candidate.preferred_score !== PENDING_EDITION_SCORE)
      repo.assets.setManifestationPreference(candidate.id, PENDING_EDITION_SCORE);
    repo.assets.reviews.stage(version, input.media + ":" + input.bookId, "upgrade", initialSchema.parse({
      ...input, version: 1, status: "staged", reason: null, baseline: null, preflight: null, assessment: null,
    }));
  });
}

/** Import success is not promotion: wait for every ordered part and recheck actual files. */
export async function finalizeBookPublication(repo: Publication, manifestationId: number,
  assertActive: () => void, assertWanted?: () => void) {
  const version = "book:" + manifestationId;
  const repair = repo.assets.reviews.get(version, "repair");
  const purpose = repair ? "repair" : "upgrade";
  const raw = repair ?? repo.assets.reviews.get(version, purpose);
  if (!raw) return "ordinary";
  const schema = repair ? repairSchema : initialSchema;
  const intent = schema.parse(raw);
  if (intent.status !== "staged") return intent.status;
  const repairing = "reviewJobId" in intent;
  const initial = !repairing;
  const { bookId, media, candidateId } = intent;
  const candidate = repo.assets.getManifestation(manifestationId);
  if (candidateId !== manifestationId || !candidate || candidate.book_id !== bookId || candidate.kind !== media)
    throw new Error(repairing ? "Book repair candidate changed identity" : "Book import candidate changed identity");
  if (repo.assets.listAssetsByManifestation(candidateId).length < intent.parts) return "waiting";

  const incumbent = repairing ? intent.incumbent : null;
  const changed = repairing ? "Files, ordered parts or manual choice changed" : "Selection changed during import";
  const defective = "Book contains a confirmed defective release";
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
        : { ...intent, status, reason: reason ?? "Verified initial edition" });
    },
    read() {
      const report = repairing ? validateBookRepair(repo, bookId, media, intent.reviewJobId) : null;
      const row = repo.assets.getManifestation(candidateId);
      if (!row || row.book_id !== bookId || row.kind !== media) return;
      const assets = assetsFor(repo, row);
      const parts = bookPartWriters(repo, intent, assets);
      const ordered = parts.kind === "mapped" && assets.every(({files,release}) =>
        files.length && release?.book_id===bookId && release.media_type===media && release.status==="imported");
      const publisher = ordered ? parts.choice.publisher : null;
      const bindings = [{ itemId: media + ":" + bookId, identity: JSON.stringify([
        createHash("sha256").update(JSON.stringify([row, assets])).digest("hex"), report?.id, report?.info_hash, ordered, parts.kind === "mapped" ? parts.choice : parts.kind,
        assets.map(a => [a.id, a.sequence_in_manifestation, a.source_release_id]),
      ]) }];
      return {bindings,publisher,evidence:{assets,ordered}};
    },
    async verify({assets,ordered}) {
      const physicalProof = () => physicalFileProof(assets.flatMap(asset => asset.files));
      if (repairing) return ordered && await physicalProof() !== null ? null : changed;
      if (!ordered) return "Incomplete or changed ordered parts";
      if (repo.assets.isManifestationBlocked(candidateId)) return defective;
      return await physicalProof() === null ? "Imported file identity or size is not verified" : null;
    },
  });
  if (!activation) throw new Error("Book publication candidate disappeared");
  return activation;
}
