import type { Database } from "bun:sqlite";
import type { AssetRow, ManifestationRow } from "../../app-types";
import { PENDING_EDITION_SCORE, selectPreferredAudioManifestation, selectPreferredDownloadableEbookAsset,
  type ManifestationWithContainers } from "../../library/asset-selection";
import { usesLifecycle } from "./installation";
import { blockedFile } from "./release-evidence";

export function isBookEditionBlocked(db: Database, manifestationId: number) {
  const files = db.query<{ id: number }, [number]>(`
    SELECT f.id FROM assets a JOIN ${usesLifecycle(db) ? "asset_file_keys" : "asset_files"} f
      ON f.asset_id=a.id WHERE a.manifestation_id=?`);
  return files.all(manifestationId).some(file => blockedFile(db,"asset:" + file.id));
}

// Legacy writes elect implicitly, converted writes persist the winner. Check changes
// inside the writing transaction without revoking an already published edition.
export function bookPublicationGuard(db: Database, bookId: number, kind: ManifestationRow["kind"]) {
  if (!db.inTransaction) throw new Error("Book publication requires a transaction");
  const current = () => readBookEditions(db, bookId)[kind]?.manifestation.id;
  const previous = current();
  return {
    previous,
    verify() {
      const next = current();
      if (next !== undefined && next !== previous && isBookEditionBlocked(db, next))
        throw new Error("Book contains a confirmed defective release");
    },
  };
}

export function editionKeys(db: Database) {
  return usesLifecycle(db) ? "manifestation_keys" : "manifestations";
}

// Older writers used the alternate score for both complete editions and
// upgrades still receiving parts. Only reclassify an exact, staged intent.
export function hidePendingEditions(db:Database) {
  if (!db.inTransaction) throw new Error("Pending edition upgrade requires a transaction");
  db.run(`UPDATE manifestation_keys AS m SET preferred_score=?
    WHERE preferred_score=-1 AND NOT EXISTS (
      SELECT 1 FROM lifecycle_publications p WHERE p.version_id=m.version_id AND p.status='active'
    ) AND EXISTS (
      SELECT 1 FROM app_state WHERE key IN ('book-quality-upgrade:' || m.id,'book-quality-repair:' || m.id)
        AND CASE WHEN json_valid(value_json) THEN
          value_json ->> '$.status'='staged' AND value_json ->> '$.candidateId'=m.id
          AND value_json ->> '$.bookId'=m.book_id AND value_json ->> '$.media'=m.kind
          AND json_type(value_json,'$.parts')='integer' AND value_json ->> '$.parts'>1
        END
    )`,[PENDING_EDITION_SCORE]);
}

// A container without files can survive a failed import. A replacement at the
// same position repairs it; a different part of a recording does not.
function availableEditions(shared: boolean) {
  const files = shared ? "asset_file_keys" : "asset_files";
  const source = shared ? `manifestation_keys m JOIN lifecycle_versions v ON v.id=m.version_id
    LEFT JOIN lifecycle_publications p ON p.item_id=m.kind || ':' || m.book_id
      AND p.version_id=m.version_id AND p.status='active'` : "manifestations m";
  return `SELECT m.id,m.book_id,m.kind,m.label,m.edition_note,m.selection_note,m.language,
    m.duration_ms,m.total_size,m.preferred_score,m.updated_at,${shared ? "v" : "m"}.created_at,
    ${shared ? "p.version_id IS NOT NULL AND " : ""}m.preferred_score>=0 AS published
    FROM ${source}
    WHERE m.preferred_score<>${PENDING_EDITION_SCORE}
    AND EXISTS (SELECT 1 FROM assets a JOIN ${files} f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id AND a.book_id=m.book_id
        AND (m.kind='audio' OR a.mime IN ('application/epub+zip','application/pdf')))
    AND NOT EXISTS (SELECT 1 FROM assets a JOIN ${files} f ON f.asset_id=a.id
      JOIN ${shared ? "lifecycle_acquisitions r ON r.id='book:' || a.source_release_id" : "releases r ON r.id=a.source_release_id"}
      WHERE a.manifestation_id=m.id AND ${shared ? "r.phase" : "r.status"}='failed')
    AND NOT EXISTS (SELECT 1 FROM assets part WHERE part.manifestation_id=m.id AND NOT EXISTS (
      SELECT 1 FROM assets a JOIN ${files} f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id AND a.book_id=m.book_id
        AND a.sequence_in_manifestation=part.sequence_in_manifestation))
    AND NOT EXISTS (SELECT 1 FROM assets part WHERE part.manifestation_id=m.id
      GROUP BY part.manifestation_id
      HAVING MAX(part.sequence_in_manifestation)-MIN(part.sequence_in_manifestation)+1
        <> COUNT(DISTINCT part.sequence_in_manifestation))
    AND NOT EXISTS (SELECT 1 FROM assets a JOIN ${files} f ON f.asset_id=a.id
      ${shared ? "LEFT JOIN lifecycle_files inventory ON inventory.id=f.inventory_id" : ""}
      WHERE a.manifestation_id=m.id
      GROUP BY a.id HAVING ${shared ? "COUNT(inventory.id)<>COUNT(*) OR" : ""}
        (a.kind='multi' AND SUM(${shared ? "inventory.size_bytes" : "f.size"})<>a.total_size))
    ${shared ? `AND NOT EXISTS (SELECT 1 FROM assets a JOIN asset_file_keys f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id AND NOT EXISTS (SELECT 1 FROM lifecycle_version_files vf
        WHERE vf.version_id=m.version_id AND vf.item_id=m.kind || ':' || m.book_id
          AND vf.file_id=f.inventory_id))` : ""}`;
}

export function publishedBooks(db: Database) {
  return `SELECT DISTINCT book_id,kind FROM (${availableEditions(usesLifecycle(db))}) WHERE published`;
}

export function invalidActiveEditions(db: Database) {
  return db.query<Pick<ManifestationRow, "book_id" | "kind">, []>(`
    SELECT m.book_id,m.kind FROM lifecycle_publications p
    JOIN manifestation_keys m ON m.version_id=p.version_id AND p.item_id=m.kind || ':' || m.book_id
    WHERE p.status='active' AND NOT EXISTS (
      SELECT 1 FROM (${availableEditions(true)}) valid WHERE valid.id=m.id AND valid.published
    )`).all();
}

function editions(db: Database, bookId: number, shared: boolean) {
  const rows = db.query<ManifestationRow & { published: number }, [number]>(`
    SELECT * FROM (${availableEditions(shared)}) WHERE book_id=?
    ORDER BY preferred_score DESC,created_at DESC,id DESC`).all(bookId);
  const choices = new Map<number, ManifestationWithContainers & { published: boolean }>();
  for (const { published, ...manifestation } of rows)
    choices.set(manifestation.id, { manifestation, published: !!published, containers: [] });
  if (choices.size) {
    const assets = db.query<AssetRow, [number]>(`SELECT * FROM assets a WHERE book_id=?
      AND EXISTS (SELECT 1 FROM ${shared ? "asset_file_keys" : "asset_files"} f WHERE f.asset_id=a.id)
      ORDER BY sequence_in_manifestation,id`).all(bookId);
    for (const asset of assets) {
      if (asset.manifestation_id === null) continue;
      const choice = choices.get(asset.manifestation_id);
      if (choice) choice.containers.push({ ...asset, manifestation_preferred_score: choice.manifestation.preferred_score });
    }
  }
  for (const { manifestation, containers } of choices.values()) {
    manifestation.total_size = containers.reduce((total, asset) => total + asset.total_size, 0);
    manifestation.duration_ms = containers.reduce((total, asset) => total + (asset.duration_ms ?? 0), 0) || null;
  }
  return [...choices.values()];
}

function preferred(candidates: ManifestationWithContainers[]) {
  const audio = selectPreferredAudioManifestation(candidates);
  const ebookAsset = selectPreferredDownloadableEbookAsset(candidates
    .filter(entry => entry.manifestation.kind === "ebook").flatMap(entry => entry.containers));
  const ebook = candidates.find(entry => entry.manifestation.id === ebookAsset?.manifestation_id) ?? null;
  return { audio, ebook, ebookAsset };
}

// Only the writer elects a new version. Conversion calls this before installation.
export function chooseBookPublications(db: Database, bookId: number) {
  return preferred(editions(db, bookId, true));
}

export function readBookEditions(db: Database, bookId: number) {
  const shared = usesLifecycle(db);
  const read = () => {
    const options = editions(db, bookId, shared);
    if (!shared) return { options, ...preferred(options) };
    const audio = options.find(entry => entry.published && entry.manifestation.kind === "audio") ?? null;
    const ebook = options.find(entry => entry.published && entry.manifestation.kind === "ebook") ?? null;
    const ebookAsset = selectPreferredDownloadableEbookAsset(ebook?.containers ?? []);
    return { options, audio, ebook, ebookAsset };
  };
  return db.inTransaction ? read() : db.transaction(read)();
}
