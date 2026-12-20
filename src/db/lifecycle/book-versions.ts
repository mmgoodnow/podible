import { dbSql, typedGet, sql } from "@podible/database";
import { VersionStore } from "@podible/lifecycle/store";
import { sourceOrigin } from "@podible/lifecycle/contributions";
import type { Database } from "bun:sqlite";
import type { Insertable } from "@podible/database";
import type { AssetRow, ManifestationRow } from "../../app-types";
import { chooseBookPublications } from "./book-editions";
import type { DB } from "@podible/database/schema";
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
    if (!typedGet(this.db, dbSql.selectFrom("book_offers as b")
      .innerJoin("lifecycle_release_sources as r", join => join.on(sql<boolean>`r.release_id='book:' || b.id`))
      .innerJoin("lifecycle_acquisition_items as i", "i.acquisition_id", "r.acquisition_id")
      .select("b.id").where("b.id", "=", releaseId).where("b.book_id", "=", item.book_id)
      .where("b.media_type", "=", item.kind).where("i.item_id", "=", itemId(item))))
      throw new Error("Asset release does not match book or format");
  }

  editContainer(edition: ManifestationRow, asset: AssetRow, change: { add: string[] } | { remove: string[] }) {
    const version = "book:" + edition.id, item = itemId(edition);
    const { position } = typedGet(this.db, sql<{position:number}>`
      SELECT count(*) AS position FROM lifecycle_version_files vf
      JOIN asset_file_keys f ON f.inventory_id=vf.file_id JOIN assets a ON a.id=f.asset_id
      WHERE vf.version_id=${version} AND vf.item_id=${item} AND (a.sequence_in_manifestation,a.id)<(${asset.sequence_in_manifestation},${asset.id})
    `)!;
    const source = "add" in change && asset.source_release_id !== null
      ? sourceOrigin(this.db,"book:" + asset.source_release_id) : null;
    this.store.spliceFiles(version,item,position,"remove" in change ? change.remove : [],
      "add" in change ? change.add.map(id => source
        ? {id,sourceId:source.acquisition_id,part:source.part} : {id,sourceId:null}) : []);
    bindBookSources(this.db, { version });
  }

  remove(edition: ManifestationRow) {
    this.store.remove("book:" + edition.id);
    if (edition.preferred_score >= 0) this.publish(edition);
  }

  sourceChanged(item: Item, releaseId: number, failed: boolean) {
    if (this.store.sourceChanged(itemId(item),"book:"+releaseId,failed)) this.publish(item);
  }

  publish(item: Item) {
    const winner = chooseBookPublications(this.db, item.book_id)[item.kind]?.manifestation.id;
    const id = itemId(item);
    const version = winner == null ? null : "book:" + winner;
    return this.store.publish(id,version,null,"refresh");
  }
}
