import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet } from "@podible/database";
import { z } from "zod";
import { decide, emptySlice } from "@podible/lifecycle/engine-decision";
import type { Defect } from "@podible/engine/values/engine";
import { fingerprint } from "@podible/lifecycle/rankings";
import { ApplicationError } from "../../application/error";
import type { MediaType } from "../../app-types";
import { readActive, readRequest, reportedDefects, type Retained } from "./engine-request";
import { builtinIdentities } from "@podible/application/formats";
import { verifiedSelection } from "../../db/lifecycle/availability";
import type { CreateScreenIssue } from "../../issues/contracts";
import type { LibraryStore } from "../../db/library-store";
import { assets, bookReleases, catalog } from "./books";
import { operations } from "./operations";
import { importReleaseFromPath, manualSourceHash } from "../../library/importer";
import { recoveryPerformance } from "../../library/audio-editions";
import { reconcileBookView } from "../../library/book-storage";

const selection = z.object({
  mediaType: z.enum(["audio", "ebook"]), basePath: z.string().min(1),
  selectedPaths: z.array(z.string().min(1)).min(1), localProof: z.string().min(1),
  localKey: z.string().min(1), infoHash: z.string().length(40),
}).strict();

type LocalTurn = { receipt: number; book_id: number | null; release_id: number | null; input_json: string | null };

// The original selection is immutable. Replay uses the same release and
// verifies the committed files, even if the directory now has other files.
export function localFileSource(db: Database, store: LibraryStore, turn: LocalTurn, root: string, active: () => void) {
  const books = catalog(db, store), files = assets(db, store);
  const releases = bookReleases(db, store.writeFence(db));
  return {
    async importVerified() {
      active();
      const local = selection.parse(JSON.parse(turn.input_json ?? "null"));
      const release = turn.release_id && releases.get(turn.release_id);
      if (!release || release.provider !== "manual" || release.book_id !== turn.book_id ||
          release.media_type !== local.mediaType || release.info_hash !== local.infoHash || release.url !== local.basePath ||
          (release.status !== "downloaded" && release.status !== "imported") ||
          manualSourceHash(release.book_id, local.mediaType, local.localKey, local) !== release.info_hash)
        throw Error("Local import no longer matches the verified release");
      const importKey = "local:" + turn.receipt;
      await importReleaseFromPath({
        transaction: write => store.transaction(write),
        catalog: books, bookReleases: releases, assets: files,
        publishedAsset: () => files.findAssetByImportKey(importKey),
        updateMetadata: changes => { books.updateBookMetadata(release.book_id, changes); },
        imported: id => { releases.setStatus(id, "imported"); },
        approveCopies: () => { throw Error("A local file has no transfer to register"); },
        reconcileView: async asset => { await reconcileBookView({catalog: books, assets: files}, root, active, asset); },
      }, release, local.basePath, root, {
        importKey, selectedPaths: local.selectedPaths, localProof: local.localProof,
        assertActive: active, onViewFailure: () => {
          store.schedule({ type: "reconcile", payload: { bookViewOnly: true } });
        },
      });
    },
  };
}

// Reconciliation can notify a live owner, never infer a request from a
// downloader path. Missing ownership leaves the source intact for recovery.
export function reconcileDownloaded(db: Database, store: LibraryStore, releaseId: number) {
  if (!db.inTransaction) throw Error("Unfenced download reconciliation");
  const guard = store.writeFence(db);
  if (!bookReleases(db, guard).importCandidate(releaseId)) return;
  const owner = typedGet(db, sql<{ id: string }>`SELECT o.id FROM lifecycle_release_sources s
    JOIN lifecycle_acquisitions a ON a.id=s.acquisition_id AND a.status='open'
    JOIN operations o ON o.id='acquisition:'||a.id AND o.status IN ('ready','running','waiting')
    WHERE s.release_id='book:'||${releaseId}`);
  if (!owner) throw Error("Downloaded release " + releaseId + " has no active acquisition");
  operations(db, guard).wake(owner.id);
}

const unavailable = () => new ApplicationError(-32000, "No matching requested publication", { error: "not_found" });

// Both report surfaces submit the same evidence. The reducer verifies the
// claimant, current version and the exact inspected member before recording it.
function recordReport(db: Database, request: ReturnType<typeof readRequest>, item: string, userId: number, file: Retained) {
  const demand = request.demands.find(d => d.item === item && d.actor === String(userId) && d.state === "wanted");
  const version = request.active.find(v => v.item === item);
  if (!version || !demand) throw unavailable();
  if (!request.defects.some(d => d.version === version.id && d.source?.release === file.offer)) {
    const defect: Defect = {
      id: fingerprint([item, version.id, file.offer]), item, version: version.id,
      problem: "wrong-content", file: file.file.id, source: { release: file.offer, identity: file.origin.native },
      evidence: { kind: "report", actor: demand.actor, demand: demand.id, generation: demand.generation },
    };
    const state = { ...emptySlice([{ scope: "item", id: item, revision: version.id }]),
      demands: [demand], versions: [version], inspections: request.inspections };
    const decision = decide(db, state, {
      id: "report:" + defect.id, at: new Date().toISOString(), event: { kind: "defect", defect },
    }, undefined, { target: "defect:" + item });
    if (!decision.changes.some(c => c.kind === "record-defect" && c.defect.id === defect.id)) throw unavailable();
  }
}

// A title can be visible without a request. Only an explicit copy on the
// reporter's own live item can authorize repair. A season pack never grants
// permission to replace its other episodes.
export function repairVideo(db: Database, store: LibraryStore, userId: number,
  subject: CreateScreenIssue["subject"], versionId: number) {
  if (!db.inTransaction) throw Error("Unfenced video report");
  if (subject.media === "tv" && !subject.episodeId) return false;
  const binding = subject.media === "movie" ? builtinIdentities[1] : builtinIdentities[2];
  const claims = typedAll(db, sql<{ item: string; target: number; request: number; publisher: string }>`
    SELECT DISTINCT v.item_id AS item, v.target_id AS target, r.id AS request, p.publisher_id AS publisher
    FROM ${verifiedSelection(db, binding)} v JOIN lifecycle_publications p USING(item_id,version_id)
    JOIN lifecycle_demands d ON d.item_id=v.item_id AND d.withdrawn_at IS NULL AND d.user_id=${userId}
    JOIN ${sql.table(subject.media + "_request_keys")} r ON r.target_id=v.target_id
      AND r.user_id=d.user_id AND d.id=${subject.media + ":"} || r.id
    WHERE v.version=${versionId} AND p.status='active' AND p.publisher_id IS NOT NULL
      AND ${subject.media === "movie" ? sql`v.movie_id IN (SELECT id FROM movies WHERE tmdb_id=${subject.tmdbId})` :
        sql`v.entry_id=${subject.entryId} AND v.episode_id=${subject.episodeId!}
          AND NOT EXISTS (SELECT 1 FROM tv_episode_absences WHERE target_id=v.target_id AND episode_id=v.episode_id)`}
      AND NOT EXISTS (SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=v.item_id)
    ORDER BY r.id`);
  const claim = claims[0];
  if (!claim || claims.some(c => c.item !== claim.item)) return false;
  const retained: Retained[] = [];
  const current = readActive(db, claim.item, { files: [], inspections: [], retained });
  if (!current || current === "unverified" || retained.length !== 1) return false;
  const { primary } = store.admit(subject.media === "movie"
    ? { kind: "movie", targetId: claim.target, reason: "recovery", signal: true, exclude: Number(claim.publisher.split(":")[1]) }
    : { kind: "tv", requestId: claim.request, episodes: [subject.episodeId!], reason: "recovery", signal: true });
  if (!primary) throw unavailable();
  const request = readRequest(db, primary.acquisition.id);
  if (!request.active.some(v => v.item === claim.item && v.id === current.id)) throw unavailable();
  recordReport(db, request, claim.item, userId, retained[0]!);
  return true;
}

type Report = { userId: number; bookId: number; mediaType: MediaType; releaseId: number; assetIds: number[] };

// Admission, the viewer's live request and the exact published source are
// verified together. A stale player cannot condemn a later replacement.
export function repairBook(db: Database, store: LibraryStore, report: Report) {
  const { userId, bookId, mediaType, releaseId, assetIds } = report;
  const general = mediaType + ":" + bookId;
  return store.transaction(() => {
    const claims = typedAll(db, sql<{ item: string; version: string; policy: string }>`
      SELECT v.item_id AS item, v.version_id AS version, i.policy_key AS policy
      FROM ${verifiedSelection(db, builtinIdentities[0])} v JOIN lifecycle_items i ON i.id=v.item_id
      JOIN assets a ON a.manifestation_id=v.id AND a.book_id=v.book_id
      WHERE v.book_id=${bookId} AND v.kind=${mediaType} AND a.source_release_id=${releaseId}
        AND a.id IN (SELECT value FROM json_each(${JSON.stringify(assetIds)}))
        AND EXISTS (SELECT 1 FROM lifecycle_demands d JOIN book_request_keys r ON d.id='book:'||r.id
          WHERE d.item_id=v.item_id AND d.withdrawn_at IS NULL AND d.user_id=${userId}
            AND r.user_id=d.user_id AND r.book_id=v.book_id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=v.item_id)
      GROUP BY v.item_id,v.version_id HAVING count(*)=${assetIds.length}`);
    // A named performance may have its own selection, independent of the
    // general audio slot. A historical edition alone grants no repair.
    const selected = claims.find(c => c.item === general) ?? (claims.length === 1 ? claims[0] : undefined);
    if (!selected) throw unavailable();
    const { item, policy } = selected;
    const current = readActive(db, item);
    if (!current || current === "unverified") throw unavailable();
    const { primary } = store.admit({ kind: "book", bookId, formats: [mediaType],
      ...(item !== general && { performance: recoveryPerformance(store, bookId, policy) }),
      reason: "recovery", intent: "attempt", signal: true });
    if (!primary) throw unavailable();
    const request = readRequest(db, primary.acquisition.id);
    const sources = request.retained.filter(r => r.origin.release === "book:" + releaseId);
    const file = sources[0];
    if (!file || selected.version !== "book:" + request.manifestation ||
        !request.active.some(v => v.item === item && v.id === current.id)) throw unavailable();
    // One recording can have served both the default and a named request.
    // Replaying a report after one was replaced must not retarget the other.
    const aliases = typedAll(db, sql<{ item: string; version: string }>`
      SELECT item_id AS item, version->>'$.id' AS version FROM lifecycle_playback_records
      WHERE version_id=${selected.version} AND item_id<>${item}`);
    if (aliases.length && reportedDefects(db, aliases.map(a => a.item)).some(d =>
      d.evidence.kind === "report" && d.evidence.actor === String(userId) && d.source?.release === file.offer &&
      aliases.some(alias => alias.item === d.item && alias.version === d.version))) throw unavailable();
    recordReport(db, request, item, userId, file);
    return { jobId: store.acquisitionReceipt(primary.acquisition.id), rejectedSourcePathsCount: sources.length };
  });
}
