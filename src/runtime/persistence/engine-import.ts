import type { Database } from "bun:sqlite";
import { sql, typedGet } from "@podible/database";
import { z } from "zod";
import { decide, emptySlice } from "@podible/lifecycle/engine-decision";
import type { Defect } from "@podible/engine/values/engine";
import { fingerprint } from "@podible/lifecycle/rankings";
import { ApplicationError } from "../../application/error";
import type { MediaType } from "../../app-types";
import { readRequest } from "./engine-request";
import type { LibraryStore } from "../../db/library-store";
import { assets, bookReleases, catalog } from "./books";
import { operations } from "./operations";
import { importReleaseFromPath, manualSourceHash } from "../../library/importer";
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

type Report = { userId: number; bookId: number; mediaType: MediaType; releaseId: number; assetIds: number[] };

// Admission, the viewer's live request and the exact published source are
// verified together. A stale player cannot condemn a later replacement.
export function repairBook(db: Database, store: LibraryStore, report: Report) {
  const { userId, bookId, mediaType, releaseId, assetIds } = report;
  const item = mediaType + ":" + bookId;
  const unavailable = () => new ApplicationError(-32000, "No matching requested publication", { error: "not_found" });
  return store.transaction(() => {
    const selected = typedGet(db, sql<{ version: string; count: number }>`
      SELECT p.version_id AS version, count(*) AS count FROM lifecycle_publications p
      JOIN assets a ON 'book:'||a.manifestation_id=p.version_id AND a.book_id=${bookId}
      WHERE p.item_id=${item} AND p.status='active' AND a.source_release_id=${releaseId}
        AND a.id IN (SELECT value FROM json_each(${JSON.stringify(assetIds)})) GROUP BY p.version_id`);
    if (!selected || selected.count !== assetIds.length) throw unavailable();
    const { primary } = store.admit({ kind: "book", bookId, formats: [mediaType],
      reason: "recovery", intent: "attempt", signal: true });
    if (!primary) throw unavailable();
    const request = readRequest(db, primary.acquisition.id);
    const demand = request.demands.find(d => d.item === item && d.actor === String(userId) && d.state === "wanted");
    const version = request.active.find(v => v.item === item);
    const sources = request.retained.filter(r => r.origin.release === "book:" + releaseId);
    const file = sources[0];
    if (!version || !file || !demand || selected.version !== "book:" + request.manifestation) throw unavailable();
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
    return { jobId: store.acquisitionReceipt(primary.acquisition.id), rejectedSourcePathsCount: sources.length };
  });
}
