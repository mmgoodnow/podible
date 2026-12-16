import { VersionStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import type { Insertable } from "kysely";
import type { ManifestationRow } from "../../app-types";
import { chooseBookPublications } from "./book-editions";
import type { EditionPublisher } from "./book-outputs";
import type { DB } from "../schema";
import { dbSql, preCutoverSql, typedGet } from "../typed";
import { bindBookSources } from "./file-proofs";
import { usesLifecycle } from "./installation";

type Facts = DB["manifestation_keys"];
type Item = Pick<ManifestationRow, "book_id" | "kind">;
const itemId = (item: Item) => item.kind + ":" + item.book_id;

export function editionRows(db: Database) {
  if (!usesLifecycle(db)) return preCutoverSql(db).selectFrom("manifestations").selectAll().as("m");
  return dbSql.selectFrom("manifestation_keys as k")
    .innerJoin("lifecycle_versions as v", "k.version_id", "v.id")
    .select(["k.id", "k.book_id", "k.kind", "k.label", "k.edition_note", "k.selection_note",
      "k.language", "k.duration_ms", "k.total_size", "k.preferred_score", "v.created_at",
      "k.updated_at", "k.acquisition_key"]).as("m");
}

/** After importVersions, before the application installation marker exists. */
export function migrateBookVersions(db: Database) {
  if (!db.inTransaction) throw new Error("Book version migration requires a transaction");
  // Older databases appended selection_note and language during upgrades.
  const columns = db.query<{ name: string }, []>("PRAGMA table_info(manifestations)").all()
    .map(({ name }) => name === "created_at" ? "v.created_at" : `k."${name.replaceAll('"', '""')}"`).join(",");
  // Preserve numeric keys, their AUTOINCREMENT high water mark and incoming FKs.
  // The key is allocated before its version, in the same transaction.
  db.exec(`
    ALTER TABLE manifestations RENAME TO manifestation_keys;
    ALTER TABLE manifestation_keys DROP COLUMN created_at;
    ALTER TABLE manifestation_keys ADD COLUMN version_id TEXT AS ('book:' || id)
      REFERENCES lifecycle_versions(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;
    CREATE UNIQUE INDEX manifestation_version ON manifestation_keys(version_id);
  `);
  const versions = new BookVersions(db);
  for (const item of db.query<Item, []>("SELECT DISTINCT book_id,kind FROM manifestation_keys").all())
    versions.publish(item);
  return `(SELECT ${columns} FROM manifestation_keys k JOIN lifecycle_versions v ON v.id=k.version_id)`;
}

export class BookVersions {
  private readonly store: VersionStore;

  constructor(private readonly db: Database) {
    if (!db.inTransaction) throw new Error("Book version changes require a transaction");
    this.store = new VersionStore(db);
  }

  create(facts: Insertable<Facts> & Item, createdAt: string) {
    const row = typedGet(this.db, dbSql.insertInto("manifestation_keys").values(facts).returning("id"));
    if (!row) throw new Error("Manifestation insert returned no row");
    this.store.record({ id: "book:" + row.id, acquisitionId: null, createdAt,
      items: [{ itemId: itemId(facts), files: [] }] });
    return row.id;
  }

  requireSource(item: Item, releaseId: number) {
    if (!this.db.query("SELECT 1 FROM lifecycle_acquisition_items WHERE acquisition_id=? AND item_id=?")
      .get("book:" + releaseId, itemId(item))) throw new Error("Asset release does not match book or format");
  }

  refresh(edition: ManifestationRow) {
    // Match importVersions: a version has one source only if every container
    // shares it. Individual file sources survive mixed and manual imports.
    const rows = this.db.query<{ id: string | null; sourceId: string | null }, [number]>(`
      SELECT f.inventory_id AS id, 'book:' || a.source_release_id AS sourceId
      FROM assets a LEFT JOIN asset_file_keys f ON f.asset_id=a.id
      WHERE a.manifestation_id=? ORDER BY a.sequence_in_manifestation,a.id,f.start,f.id
    `).all(edition.id);
    const first = rows[0]?.sourceId ?? null;
    const acquisitionId = rows.every(row => row.sourceId === first) ? first : null;
    const files = [];
    for (const { id, sourceId } of rows) {
      if (id !== null) files.push({ id, sequence: files.length, sourceId });
    }
    this.store.replaceFiles("book:" + edition.id, itemId(edition), files, acquisitionId);
    bindBookSources(this.db, { version: "book:" + edition.id });
    if (edition.preferred_score >= 0) this.publish(edition);
  }

  remove(edition: ManifestationRow) {
    this.store.remove("book:" + edition.id);
    if (edition.preferred_score >= 0) this.publish(edition);
  }

  sourceChanged(item: Item, releaseId: number, failed: boolean) {
    // A change to an alternate must not silently override a saved selection.
    const affected = this.db.query(`
      SELECT 1 FROM assets a LEFT JOIN lifecycle_publications p ON p.item_id=? AND p.status='active'
      WHERE a.source_release_id=? AND
        CASE WHEN ? THEN p.version_id='book:' || a.manifestation_id ELSE p.version_id IS NULL END LIMIT 1
    `).get(itemId(item), releaseId, Number(failed));
    if (affected) this.publish(item);
  }

  publish(item: Item, publisher?:EditionPublisher|null) {
    const winner = chooseBookPublications(this.db, item.book_id)[item.kind]?.manifestation.id;
    const id = itemId(item);
    const version = winner == null ? null : "book:" + winner;
    if (publisher && (publisher.version !== version || publisher.item !== id))
      throw new Error("Verified book publisher does not match the selected edition");
    // Editing an alternate does not republish the incumbent. A new manual
    // selection or replacing its files cannot inherit the old grant.
    if (!publisher && this.db.query(`SELECT 1 FROM lifecycle_publications
      WHERE item_id=? AND status='active' AND version_id=?`).get(id,version)) return;
    this.store.publish(id,version,publisher?.acquisition);
  }
}
