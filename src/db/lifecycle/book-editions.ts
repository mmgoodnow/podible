import { dbSql, typedAll, sql, type RawBuilder } from "@podible/database";
import type { Database } from "bun:sqlite";
import { builtinIdentities, type FamilyIdentity } from "@podible/application/formats";
import { verifiedSelection } from "./availability";
import { fileManifest, lostVersionFiles } from "@podible/lifecycle/store";
import type { AssetRow, ManifestationRow } from "../../app-types";
import { PENDING_EDITION_SCORE, selectPreferredAudioManifestation, selectPreferredDownloadableEbookAsset } from "@podible/books/quality";
import { blockedFile } from "./release-evidence";
import { hiddenVersions } from "./evictions";

// Asset readers and election must exclude the same unavailable versions.
export function availableVersion(version:"v.id" | "'book:' || manifestation_id" | "'book:' || a.manifestation_id") {
  return `${version} NOT IN (${hiddenVersions})
    AND NOT EXISTS (SELECT 1 FROM ${lostVersionFiles} lost WHERE lost.version_id=${version})`;
}

type ManifestationWithContainers = {manifestation:ManifestationRow; containers:AssetRow[]};

export function isBookEditionBlocked(db: Database, manifestationId: number) {
  const files = typedAll(db, dbSql.selectFrom("assets as a").innerJoin("asset_file_keys as f", "f.asset_id", "a.id")
    .select("f.id").where("a.manifestation_id", "=", manifestationId));
  return files.some(file => blockedFile(db,"asset:" + file.id));
}

// Check changes inside the writing transaction without revoking an already published edition.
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
      return next;
    },
  };
}

// A container without files can survive a failed import. A replacement at the
// same position repairs it; a different part of a recording does not.
function availableEditions(selections?: RawBuilder<unknown>) {
  const source = selections
    ? sql`JOIN ${selections} p ON p.id=m.id`
    : sql`LEFT JOIN lifecycle_publications p ON p.item_id=m.kind || ':' || m.book_id
      AND p.version_id=m.version_id AND p.status='active'`;
  return sql`SELECT m.id,m.book_id,m.kind,m.label,m.edition_note,m.selection_note,m.language,
    m.duration_ms,m.total_size,m.preferred_score,m.updated_at,v.created_at,p.item_id,p.version_id,
    ${selections ? sql`p.active` : sql`p.version_id IS NOT NULL`} AND m.preferred_score>=0 AS published
    FROM manifestation_keys m JOIN lifecycle_versions v ON v.id=m.version_id ${source}
    WHERE m.preferred_score<>${PENDING_EDITION_SCORE}
    AND ${sql.raw(availableVersion("v.id"))}
    ${selections ? sql`` : sql`AND (v.file_manifest IS NULL OR v.file_manifest=${sql.raw(fileManifest)})`}
    AND EXISTS (SELECT 1 FROM assets a JOIN asset_file_keys f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id AND a.book_id=m.book_id
        AND (m.kind='audio' OR a.mime IN ('application/epub+zip','application/pdf')))
    AND NOT EXISTS (SELECT 1 FROM lifecycle_file_sources s
      JOIN lifecycle_release_sources r ON r.acquisition_id=s.acquisition_id AND r.part=s.part
      WHERE s.version_id=v.id AND r.phase='failed')
    AND NOT EXISTS (SELECT 1 FROM assets part WHERE part.manifestation_id=m.id AND NOT EXISTS (
      SELECT 1 FROM assets a JOIN asset_file_keys f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id AND a.book_id=m.book_id
        AND a.sequence_in_manifestation=part.sequence_in_manifestation))
    AND NOT EXISTS (SELECT 1 FROM assets part WHERE part.manifestation_id=m.id
      GROUP BY part.manifestation_id
      HAVING MAX(part.sequence_in_manifestation)-MIN(part.sequence_in_manifestation)+1
        <> COUNT(DISTINCT part.sequence_in_manifestation))
    AND NOT EXISTS (SELECT 1 FROM assets a JOIN asset_file_keys f ON f.asset_id=a.id
      LEFT JOIN lifecycle_version_files vf ON vf.version_id=m.version_id
        AND vf.item_id=m.kind || ':' || m.book_id AND vf.file_id=f.inventory_id
      LEFT JOIN lifecycle_files inventory ON inventory.id=vf.file_id
      WHERE a.manifestation_id=m.id
      GROUP BY a.id HAVING COUNT(inventory.id)<>COUNT(*) OR
        (a.kind='multi' AND SUM(inventory.size_bytes)<>a.total_size))`;
}

export function eligibleBooks(selections: RawBuilder<unknown>) {
  return sql`(SELECT item_id,version_id,id,book_id,kind FROM (${availableEditions(selections)}) WHERE published)`;
}

export function publishedBooks(db: Database) {
  return sql`SELECT DISTINCT book_id,kind FROM ${eligibleBooks(verifiedSelection(db, builtinIdentities[0]))}
    WHERE item_id=kind || ':' || book_id`;
}

function bookEditionOptions(db: Database, ids: readonly number[], selections?: RawBuilder<unknown>) {
  const books = sql`(SELECT value FROM json_each(${JSON.stringify(ids)}))`;
  const rows = typedAll(db, sql<ManifestationRow & { published: number }>`
    SELECT id,book_id,kind,label,edition_note,selection_note,language,duration_ms,total_size,preferred_score,
      updated_at,created_at,published FROM (${availableEditions(selections)}) WHERE book_id IN ${books}
    ${selections ? sql`AND item_id=kind || ':' || book_id` : sql``}
    ORDER BY preferred_score DESC,created_at DESC,id DESC`);
  const choices = new Map<number, ManifestationWithContainers & { published: boolean }>();
  for (const { published, ...manifestation } of rows)
    choices.set(manifestation.id, { manifestation, published: !!published, containers: [] });
  if (choices.size) {
    const assets = typedAll(db, sql<AssetRow>`SELECT a.* FROM manifestation_keys m
      JOIN lifecycle_version_files vf ON vf.version_id=m.version_id AND vf.item_id=m.kind || ':' || m.book_id
      JOIN asset_file_keys f ON f.inventory_id=vf.file_id
      JOIN assets a ON a.id=f.asset_id AND a.manifestation_id=m.id AND a.book_id=m.book_id
      WHERE m.book_id IN ${books} GROUP BY a.id ORDER BY MIN(vf.sequence),a.id`);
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
  return preferred(bookEditionOptions(db, [bookId]));
}

function projectEditions(options: ReturnType<typeof bookEditionOptions>) {
  const audio = options.find(entry => entry.published && entry.manifestation.kind === "audio") ?? null;
  const ebook = options.find(entry => entry.published && entry.manifestation.kind === "ebook") ?? null;
  const ebookAsset = selectPreferredDownloadableEbookAsset(ebook?.containers ?? []);
  return { options, audio, ebook, ebookAsset };
}

// Viewer reads require a sealed, correctly attributed version even when the
// user explicitly chose an alternate recording rather than the active slot.
export function verifiedBookEditions(db: Database, binding: FamilyIdentity<"book">, bookIds: readonly number[]) {
  const selections = verifiedSelection(db, binding, "alternates");
  const read = () => {
    const choices = new Map<number, ReturnType<typeof bookEditionOptions>>();
    for (const id of bookIds) choices.set(id, []);
    for (const option of bookEditionOptions(db, bookIds, selections))
      choices.get(option.manifestation.book_id)!.push(option);
    return new Map([...choices].map(([id, options]) => [id, projectEditions(options)]));
  };
  return db.inTransaction ? read() : db.transaction(read)();
}

export function readBookEditions(db: Database, bookId: number) {
  const read = () => projectEditions(bookEditionOptions(db, [bookId]));
  return db.inTransaction ? read() : db.transaction(read)();
}
