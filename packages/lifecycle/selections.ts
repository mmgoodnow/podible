import type { Database } from "bun:sqlite";

export const selectionsSchema = `
  CREATE TABLE IF NOT EXISTS lifecycle_selections (
    media TEXT NOT NULL,
    acquisition_id INTEGER NOT NULL CHECK(acquisition_id > 0),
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
    target_id INTEGER GENERATED ALWAYS AS (json_extract(copy_json,'$.scope.targetId')) NOT NULL,
    acquisition_id INTEGER GENERATED ALWAYS AS (json_extract(copy_json,'$.acquisitionId')) NOT NULL,
    selected_key TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.selectedOfferKey')) NOT NULL,
    offer_key TEXT GENERATED ALWAYS AS (json_extract(copy_json,'$.offer.key')) NOT NULL,
    UNIQUE(media, acquisition_id, selected_key, offer_key),
    FOREIGN KEY(media, acquisition_id, selected_key)
      REFERENCES lifecycle_selections(media, acquisition_id, selected_key)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_selection_source
    ON lifecycle_selected_copies(media, target_id, selected_key, sequence);
`;

type Scope = { media: string; targetId: number };
type Offer = { key: string; provider: string; infoHash: string | null };
type Copy = { id: string; scope: Scope; acquisitionId: number; selectedOfferKey: string; offer: Offer };
type Group = { selected: Offer; review?: unknown; copies: Copy[] };

export function selectedCopyId(value: string): string {
  const hash = new Bun.CryptoHasher("sha256").update(value).digest("hex");
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-4${hash.slice(13, 16)}-8${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

function sameIdentity(a: Offer, b: Offer) {
  return a.provider === b.provider && a.infoHash === b.infoHash;
}

export class SelectionStore {
  constructor(private readonly db: Database) {}
  keys(media:string, acquisitionId:number) {
    return this.db.query<{selected_key:string},[string,number]>(
      "SELECT selected_key FROM lifecycle_selections WHERE media=? AND acquisition_id=? ORDER BY rowid"
    ).all(media,acquisitionId).map(row => row.selected_key);
  }

  get(media: string, acquisitionId: number, key: string): Group | null {
    const row = this.db.query<{ selected_json: string; review_json: string | null }, [string, number, string]>(
      `SELECT selected_json, review_json FROM lifecycle_selections
       WHERE media=? AND acquisition_id=? AND selected_key=?`).get(media, acquisitionId, key);
    if (!row) return null;
    const copies = this.db.query<{ copy_json: string }, [string, number, string]>(
      `SELECT copy_json FROM lifecycle_selected_copies
       WHERE media=? AND acquisition_id=? AND selected_key=? ORDER BY sequence`).all(media, acquisitionId, key);
    return { selected: JSON.parse(row.selected_json), copies: copies.map(c => JSON.parse(c.copy_json)),
      ...(row.review_json === null ? {} : { review: JSON.parse(row.review_json) }) };
  }

  copy(id: string): Copy | null {
    const row = this.db.query<{ copy_json: string }, [string]>(
      "SELECT copy_json FROM lifecycle_selected_copies WHERE id=?").get(id);
    return row ? JSON.parse(row.copy_json) : null;
  }

  forSource(scope: Scope, acquisitionId: number, key: string): Copy[] {
    // Retained packs can serve later acquisitions. Keep local matches first,
    // then prefer the last recorded evidence per offer, as in the source list.
    const local = this.get(scope.media, acquisitionId, key)?.copies ?? [];
    if (local.some(c => c.scope.targetId !== scope.targetId))
      throw new Error("Selected copies do not belong to this source and target");
    const rows = this.db.query<{ copy_json: string }, [string, number, string]>(
      `SELECT copy_json FROM lifecycle_selected_copies
       WHERE media=? AND target_id=? AND selected_key=? ORDER BY sequence`).all(scope.media, scope.targetId, key);
    const known = new Map(local.map(c => [c.offer.key, c]));
    for (const row of rows) {
      const copy: Copy = JSON.parse(row.copy_json);
      known.set(copy.offer.key, copy);
    }
    return [...known.values()];
  }

  remember(scope: Scope, acquisitionId: number, selected: Offer, alternatives: Offer[], review?: unknown): Group {
    return this.db.transaction(() => {
      const previous = this.get(scope.media, acquisitionId, selected.key);
      if (previous && (!sameIdentity(previous.selected, selected) ||
          previous.copies.some(c => c.scope.targetId !== scope.targetId)))
        throw new Error("Selection identity changed");
      if (!previous || review !== undefined) {
        this.db.run(`INSERT INTO lifecycle_selections(media, acquisition_id, selected_json, review_json)
          VALUES(?,?,?,?) ON CONFLICT(media, acquisition_id, selected_key) DO UPDATE SET
          selected_json=excluded.selected_json, review_json=excluded.review_json`,
          [scope.media, acquisitionId, JSON.stringify(selected), review === undefined ? null : JSON.stringify(review)]);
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
        this.db.run("INSERT INTO lifecycle_selected_copies(copy_json) VALUES(?)", [JSON.stringify(copy)]);
        known.set(offer.key, copy);
      }
      return { selected: previous && review === undefined ? previous.selected : selected,
        review: review === undefined ? previous?.review : review, copies: [...known.values()] };
    })();
  }
}

export function migrateSelectionStore(db: Database) {
  if (!db.inTransaction) throw new Error("Selection migration requires a transaction");
  const groups = db.query<{ key: string; value_json: string }, []>(
    "SELECT key,value_json FROM app_state WHERE key GLOB 'release-selection:*:[0-9]*:*'");
  const savedCopy = db.query<{ value_json: string }, [string]>("SELECT value_json FROM app_state WHERE key=?");
  let expected = 0;
  for (const row of groups.all()) {
    const match = /^release-selection:([^:]+):(\d+):([a-f0-9]{64})$/.exec(row.key);
    if (!match) continue;
    const [, media, acquisition, digest] = match;
    const group: Group = JSON.parse(row.value_json);
    if (new Bun.CryptoHasher("sha256").update(group.selected.key).digest("hex") !== digest)
      throw new Error("Selection identity changed");
    db.run("INSERT INTO lifecycle_selections(media,acquisition_id,selected_json,review_json) VALUES(?,?,?,?)",
      [media!, Number(acquisition), JSON.stringify(group.selected),
        group.review === undefined ? null : JSON.stringify(group.review)]);
    for (const copy of group.copies) {
      const saved = savedCopy.get("cross-seed:selected-copy:" + copy.id);
      if (copy.scope.media !== media || copy.acquisitionId !== Number(acquisition) ||
          copy.selectedOfferKey !== group.selected.key || !saved || !Bun.deepEquals(copy, JSON.parse(saved.value_json),true))
        throw new Error("Inconsistent selected copy evidence");
      expected++;
    }
    db.run("DELETE FROM app_state WHERE key=?", [row.key]);
  }
  if (db.query(`SELECT 1 FROM app_state s,json_each(s.value_json) k
    WHERE s.key GLOB 'book-release-selection:*' AND NOT EXISTS (
      SELECT 1 FROM lifecycle_selections l WHERE s.key='book-release-selection:'||l.acquisition_id
        AND l.selected_key=k.value AND l.media IN ('audio','ebook'))`).get())
    throw Error("Missing book selection");
  db.run("DELETE FROM app_state WHERE key GLOB 'book-release-selection:*'");
  // Source order can interleave additions to different acquisitions.
  const inserted = db.run(`INSERT INTO lifecycle_selected_copies(copy_json)
    SELECT c.value_json FROM app_state s, json_each(s.value_json) ids
    LEFT JOIN app_state c ON c.key='cross-seed:selected-copy:' || ids.value
    WHERE s.key GLOB 'release-selection:source:*' ORDER BY s.key, ids.key`);
  const removed = db.run("DELETE FROM app_state WHERE key GLOB 'cross-seed:selected-copy:*'");
  if (inserted.changes !== expected || removed.changes !== expected)
    throw new Error("Incomplete selected copy evidence");
  db.run("DELETE FROM app_state WHERE key GLOB 'release-selection:source:*'");
}
