import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";

export const selectionsSchema = `
  CREATE TABLE IF NOT EXISTS lifecycle_selections (
    media TEXT NOT NULL,
    acquisition_id TEXT NOT NULL CHECK(length(acquisition_id)>0),
    selected_json TEXT NOT NULL,
    selected_key TEXT GENERATED ALWAYS AS (json_extract(selected_json,'$.key')) NOT NULL,
    review_json TEXT CHECK(json_valid(review_json) OR review_json IS NULL),
    UNIQUE(media, acquisition_id, selected_key)
  ) STRICT;
  CREATE TABLE IF NOT EXISTS lifecycle_selected_copies (
    sequence INTEGER PRIMARY KEY,
    copy_json TEXT NOT NULL,
    id TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.id')) NOT NULL UNIQUE,
    media TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.scope.media')) NOT NULL,
    target_id TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.scope.targetId')) NOT NULL,
    acquisition_id TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.acquisitionId')) NOT NULL,
    selected_key TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.selectedOfferKey')) NOT NULL,
    offer_key TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.offer.key')) NOT NULL,
    UNIQUE(media, acquisition_id, selected_key, offer_key),
    FOREIGN KEY(media, acquisition_id, selected_key)
      REFERENCES lifecycle_selections(media, acquisition_id, selected_key)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_selection_source
    ON lifecycle_selected_copies(media, target_id, selected_key, sequence);
`;

type Identity = number | string;
type Scope = { media: string; targetId: Identity };
type Offer = { key: string; provider: string; infoHash: string | null; locator?:unknown };
type Copy = { id: string; scope: Scope; acquisitionId: Identity; selectedOfferKey: string; offer: Offer };
type Group = { selected: Offer; review?: unknown; copies: Copy[] };

export function selectedCopyId(value: string): string {
  const hash = new Bun.CryptoHasher("sha256").update(value).digest("hex");
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-4${hash.slice(13, 16)}-8${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

function sameIdentity(a: Offer, b: Offer) {
  return a.provider === b.provider && a.infoHash === b.infoHash && Bun.deepEquals(a.locator,b.locator,true);
}

export class SelectionStore {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void = () => {}) {}
  keys(media:string, acquisitionId: Identity) {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_selections").select("selected_key")
      .where("media", "=", media).where("acquisition_id", "=", String(acquisitionId)).orderBy(sql`rowid`))
      .map(row => row.selected_key);
  }

  get(media: string, acquisitionId: Identity, key: string): Group | null {
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_selections").select(["selected_json", "review_json"])
      .where("media", "=", media).where("acquisition_id", "=", String(acquisitionId)).where("selected_key", "=", key));
    if (!row) return null;
    const copies = typedAll(this.db, dbSql.selectFrom("lifecycle_selected_copies").select("copy_json")
      .where("media", "=", media).where("acquisition_id", "=", String(acquisitionId))
      .where("selected_key", "=", key).orderBy("sequence"));
    return { selected: JSON.parse(row.selected_json), copies: copies.map(c => JSON.parse(c.copy_json)),
      ...(row.review_json === null ? {} : { review: JSON.parse(row.review_json) }) };
  }

  copy(id: string): Copy | null {
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_selected_copies").select("copy_json").where("id", "=", id));
    return row ? JSON.parse(row.copy_json) : null;
  }

  forSource(scope: Scope, acquisitionId: Identity, key: string): Copy[] {
    // Retained packs can serve later acquisitions. Keep local matches first,
    // then prefer the last recorded evidence per offer, as in the source list.
    const local = this.get(scope.media, acquisitionId, key)?.copies ?? [];
    if (local.some(c => c.scope.targetId !== scope.targetId))
      throw new Error("Selected copies do not belong to this source and target");
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_selected_copies").select("copy_json")
      .where("media", "=", scope.media).where("target_id", "=", String(scope.targetId))
      .where("selected_key", "=", key).orderBy("sequence"));
    const known = new Map(local.map(c => [c.offer.key, c]));
    for (const row of rows) {
      const copy: Copy = JSON.parse(row.copy_json);
      known.set(copy.offer.key, copy);
    }
    return [...known.values()];
  }

  remember(scope: Scope, acquisitionId: Identity, selected: Offer, alternatives: Offer[], review?: unknown): Group {
    for (const id of [scope.targetId,acquisitionId]) {
      if (typeof id==="number" ? !Number.isSafeInteger(id) || id<=0 : !id.trim()) throw Error("Invalid selection identity");
    }
    if (typeof scope.targetId==="string" && typeof acquisitionId!=="string") throw Error("Mismatched selection identities");
    return this.db.transaction(() => {
      this.beforeWrite();
      const previous = this.get(scope.media, acquisitionId, selected.key);
      if (previous && (!sameIdentity(previous.selected, selected) ||
          previous.copies.some(c => c.scope.targetId !== scope.targetId)))
        throw new Error("Selection identity changed");
      if (!previous || review !== undefined) {
        typedRun(this.db, dbSql.insertInto("lifecycle_selections").values({
          media: scope.media, acquisition_id: String(acquisitionId), selected_json: JSON.stringify(selected),
          review_json: review === undefined ? null : JSON.stringify(review),
        }).onConflict(oc => oc.columns(["media", "acquisition_id", "selected_key"]).doUpdateSet(eb => ({
          selected_json: eb.ref("excluded.selected_json"), review_json: eb.ref("excluded.review_json"),
        }))));
      }
      const known = new Map(previous?.copies.map(c => [c.offer.key, c]));
      for (const offer of alternatives) {
        if (offer.key === selected.key) continue;
        const existing = known.get(offer.key);
        if (existing) {
          if (!sameIdentity(existing.offer, offer)) throw new Error("Copy identity changed");
          continue;
        }
        if (known.size >= 2000) throw new Error("Too many selected copies");
        const copy = { id: selectedCopyId(JSON.stringify([scope, acquisitionId, selected.key, offer.key])),
          scope, acquisitionId, selectedOfferKey: selected.key, offer };
        typedRun(this.db, dbSql.insertInto("lifecycle_selected_copies").values({ copy_json: JSON.stringify(copy) }));
        known.set(offer.key, copy);
      }
      return { selected: previous && review === undefined ? previous.selected : selected,
        review: review === undefined ? previous?.review : review, copies: [...known.values()] };
    }).immediate();
  }
}
