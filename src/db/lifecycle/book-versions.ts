import { AttemptStore, VersionStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import type { Insertable } from "kysely";
import type { AssetRow, ManifestationRow } from "../../app-types";
import { chooseBookPublications } from "./book-editions";
import type { EditionPublisher } from "./book-outputs";
import type { DB } from "../schema";
import { dbSql, typedGet } from "../typed";
import { bindBookSources } from "./file-proofs";

type Facts = DB["manifestation_keys"];
type Item = Pick<ManifestationRow, "book_id" | "kind">;
const itemId = (item: Item) => item.kind + ":" + item.book_id;

export function editionRows(db: Database) {

  return dbSql.selectFrom("manifestation_keys as k")
    .innerJoin("lifecycle_versions as v", "k.version_id", "v.id")
    .select(["k.id", "k.book_id", "k.kind", "k.label", "k.edition_note", "k.selection_note",
      "k.language", "k.duration_ms", "k.total_size", "k.preferred_score", "v.created_at",
      "k.updated_at", "k.acquisition_key"]).as("m");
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

  editContainer(edition: ManifestationRow, asset: AssetRow, change: { add: string[] } | { remove: string[] }) {
    const version = "book:" + edition.id, item = itemId(edition);
    const { position } = this.db.query<{position:number},[string,string,number,number]>(`
      SELECT count(*) AS position FROM lifecycle_version_files vf
      JOIN asset_file_keys f ON f.inventory_id=vf.file_id JOIN assets a ON a.id=f.asset_id
      WHERE vf.version_id=? AND vf.item_id=? AND (a.sequence_in_manifestation,a.id)<(?,?)
    `).get(version,item,asset.sequence_in_manifestation,asset.id)!;
    const sourceId = asset.source_release_id === null ? null : "book:" + asset.source_release_id;
    this.store.spliceFiles(version,item,position,"remove" in change ? change.remove : [],
      "add" in change ? change.add.map(id => ({id,sourceId})) : []);
    bindBookSources(this.db, { version });
  }

  remove(edition: ManifestationRow) {
    this.store.remove("book:" + edition.id);
    if (edition.preferred_score >= 0) this.publish(edition);
  }

  publishPerformance(edition:ManifestationRow, policy:string, publisher:EditionPublisher) {
    const version = "book:"+edition.id;
    const from = itemId(edition), to = from+":"+policy;
    if (edition.kind !== "audio" || publisher.item !== from || publisher.version !== version)
      throw new Error("Performance does not match the verified recording");
    const attempts = new AttemptStore(this.db);
    attempts.cover(publisher.acquisition,[to],"evidence");
    for (const {id} of this.db.query<{id:string},[string,string]>(`
      SELECT DISTINCT acquisition_id AS id FROM lifecycle_file_sources WHERE version_id=? AND item_id=?
    `).all(version,from)) attempts.cover(id,[to],"evidence");
    this.store.share(version,from,to);
    const previous = this.db.query("SELECT 1 FROM lifecycle_publications WHERE item_id=? AND status='active'").get(to);
    this.store.publish(to,version,publisher.acquisition);
    return previous ? null : to;
  }

  sourceChanged(item: Item, releaseId: number, failed: boolean) {
    if (failed) {
      const shared = this.db.query<{item_id:string;version_id:string},[string,number]>(`
        SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' AND item_id<>?
        AND version_id IN (SELECT version_id FROM lifecycle_file_sources WHERE acquisition_id='book:' || ?)`)
        .all(itemId(item),releaseId);
      for (const row of shared) this.store.unpublish(row.item_id,row.version_id);
    }
    // A change to an alternate must not silently override a saved selection.
    const affected = this.db.query(`
      SELECT 1 FROM lifecycle_file_sources s LEFT JOIN lifecycle_publications p ON p.item_id=s.item_id AND p.status='active'
      WHERE s.item_id=? AND s.acquisition_id='book:' || ? AND
        CASE WHEN ? THEN p.version_id=s.version_id ELSE p.version_id IS NULL END LIMIT 1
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
