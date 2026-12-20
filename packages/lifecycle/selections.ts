import type { Database } from "bun:sqlite";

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
  constructor(private readonly db: Database) {}
  keys(media:string, acquisitionId: Identity) {
    return this.db.query<{selected_key:string},[string,Identity]>(
      "SELECT selected_key FROM lifecycle_selections WHERE media=? AND acquisition_id=? ORDER BY rowid"
    ).all(media,acquisitionId).map(row => row.selected_key);
  }

  get(media: string, acquisitionId: Identity, key: string): Group | null {
    const row = this.db.query<{ selected_json: string; review_json: string | null }, [string, Identity, string]>(
      `SELECT selected_json, review_json FROM lifecycle_selections
       WHERE media=? AND acquisition_id=? AND selected_key=?`).get(media, acquisitionId, key);
    if (!row) return null;
    const copies = this.db.query<{ copy_json: string }, [string, Identity, string]>(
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

  forSource(scope: Scope, acquisitionId: Identity, key: string): Copy[] {
    // Retained packs can serve later acquisitions. Keep local matches first,
    // then prefer the last recorded evidence per offer, as in the source list.
    const local = this.get(scope.media, acquisitionId, key)?.copies ?? [];
    if (local.some(c => c.scope.targetId !== scope.targetId))
      throw new Error("Selected copies do not belong to this source and target");
    const rows = this.db.query<{ copy_json: string }, [string, Identity, string]>(
      `SELECT copy_json FROM lifecycle_selected_copies
       WHERE media=? AND target_id=? AND selected_key=? ORDER BY sequence`).all(scope.media, scope.targetId, key);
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
    if (typeof scope.targetId!==typeof acquisitionId) throw Error("Mismatched selection identities");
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

export function migrateSelectionIdentities(db: Database) {
  if (!db.inTransaction) throw Error("Selection upgrade requires a transaction");
  const types = db.query<{type:string},[]>(`SELECT type FROM pragma_table_xinfo('lifecycle_selections') WHERE name='acquisition_id'
    UNION ALL SELECT type FROM pragma_table_xinfo('lifecycle_selected_copies') WHERE name IN ('target_id','acquisition_id')`).all();
  if (types.length === 3 && types.every(row=>row.type==="TEXT")) return;
  if (types.length !== 3 || types.some(row=>row.type!=="INTEGER") ||
      db.query("PRAGMA foreign_key_check(lifecycle_selected_copies)").get() ||
      db.query(`SELECT 1 FROM lifecycle_selected_copies WHERE target_id<=0 OR
        json_type(copy_json,'$.scope.targetId')!='integer' OR json_type(copy_json,'$.acquisitionId')!='integer'
        OR json_type(copy_json,'$.id')!='text' LIMIT 1`).get())
    throw Error("Invalid selection identity before upgrade");
  db.exec(`DROP INDEX lifecycle_selection_source;
    ALTER TABLE lifecycle_selected_copies RENAME TO prior_copies;
    ALTER TABLE lifecycle_selections RENAME TO prior_selections;
    ${selectionsSchema}
    INSERT INTO lifecycle_selections(rowid,media,acquisition_id,selected_json,review_json)
      SELECT rowid,media,CAST(acquisition_id AS TEXT),selected_json,review_json FROM prior_selections;
    INSERT INTO lifecycle_selected_copies(sequence,copy_json) SELECT sequence,copy_json FROM prior_copies;`);
  if (db.query(`SELECT 1 WHERE (SELECT count(*) FROM prior_selections)<>(SELECT count(*) FROM lifecycle_selections)
      OR (SELECT count(*) FROM prior_copies)<>(SELECT count(*) FROM lifecycle_selected_copies)`).get() ||
      db.query(`SELECT rowid,media,CAST(acquisition_id AS TEXT),selected_json,selected_key,review_json FROM prior_selections
      EXCEPT SELECT rowid,* FROM lifecycle_selections`).get() ||
      db.query(`SELECT sequence,copy_json,id,media,CAST(target_id AS TEXT),CAST(acquisition_id AS TEXT),selected_key,offer_key FROM prior_copies
      EXCEPT SELECT * FROM lifecycle_selected_copies`).get() ||
      db.query("PRAGMA foreign_key_check(lifecycle_selected_copies)").get())
    throw Error("Selection identity changed during upgrade");
  db.exec("DROP TABLE prior_copies; DROP TABLE prior_selections");
}

export function migrateSelectionStore(db: Database) {
  if (!db.inTransaction) throw new Error("Selection migration requires a transaction");
  // A book's insertion order lives in its explicit key list, not the
  // app_state rowid or the lexicographic order of hashed group keys.
  const books = db.query<{key:string;value_json:string},[]>(
    "SELECT key,value_json FROM app_state WHERE key GLOB 'book-release-selection:*'").all();
  const order = new Map<string,number>();
  const digestOf = (key:string)=>new Bun.CryptoHasher("sha256").update(key).digest("hex");
  for (const row of books) {
    const release = row.key.slice("book-release-selection:".length);
    const keys:unknown = JSON.parse(row.value_json);
    if (!/^[1-9]\d*$/.test(release) || !Array.isArray(keys) || keys.some(k=>typeof k!=="string") ||
        new Set(keys).size!==keys.length) throw Error("Invalid book selection order");
    for (const key of keys) for (const media of ["audio","ebook"])
      order.set("release-selection:"+media+":"+release+":"+digestOf(key),order.size);
  }
  const groups = db.query<{ key:string;value_json:string;selected:string;review:string|null }, []>(
    `SELECT key,value_json,value_json->'$.selected' selected,value_json->'$.review' review
     FROM app_state WHERE key GLOB 'release-selection:*:[0-9]*:*' AND key NOT GLOB 'release-selection:source:*'`)
    .all().sort((a,b)=>(order.get(a.key) ?? Infinity)-(order.get(b.key) ?? Infinity));
  const savedCopy = db.query<{ value_json: string }, [string]>("SELECT value_json FROM app_state WHERE key=?");
  const sequences = new Map<string,string[]>();
  let expected = 0;
  for (const row of groups) {
    const match = /^release-selection:([^:]+):(\d+):([a-f0-9]{64})$/.exec(row.key);
    if (!match) throw Error("Invalid selection group identity");
    const [, media, acquisition, digest] = match;
    const group: Group = JSON.parse(row.value_json);
    if (digestOf(group.selected.key) !== digest || !Number.isSafeInteger(Number(acquisition)) || Number(acquisition)<=0)
      throw new Error("Selection identity changed");
    db.run("INSERT INTO lifecycle_selections(media,acquisition_id,selected_json,review_json) VALUES(?,?,?,?)",
      [media!, acquisition!, row.selected, row.review]);
    const ids = group.copies.map(copy=>copy.id).reverse();
    for (const copy of group.copies) {
      const saved = savedCopy.get("cross-seed:selected-copy:" + copy.id);
      if (copy.scope.media !== media || copy.acquisitionId !== Number(acquisition) || sequences.has(copy.id) ||
          !Number.isSafeInteger(copy.scope.targetId) || Number(copy.scope.targetId)<=0 ||
          copy.selectedOfferKey !== group.selected.key || !saved || !Bun.deepEquals(copy, JSON.parse(saved.value_json),true))
        throw new Error("Inconsistent selected copy evidence");
      sequences.set(copy.id,ids);
      expected++;
    }
    db.run("DELETE FROM app_state WHERE key=?", [row.key]);
  }
  const converted = db.query<{selected_key:string},[string]>(`SELECT selected_key FROM lifecycle_selections
    WHERE acquisition_id=? AND media IN ('audio','ebook') ORDER BY rowid`);
  for (const book of books) {
    const keys = converted.all(book.key.slice("book-release-selection:".length)).map(row=>row.selected_key);
    if (!Bun.deepEquals(keys,JSON.parse(book.value_json),true)) throw Error("Missing book selection or changed order");
  }
  db.run("DELETE FROM app_state WHERE key GLOB 'book-release-selection:*'");
  // Source order can interleave additions to different acquisitions.
  const prior = db.query<{sequence:number},[]>(
    "SELECT coalesce(max(sequence),0) sequence FROM lifecycle_selected_copies").get()!.sequence;
  const inserted = db.run(`INSERT INTO lifecycle_selected_copies(copy_json)
    SELECT c.value_json FROM app_state s, json_each(s.value_json) ids
    LEFT JOIN app_state c ON c.key='cross-seed:selected-copy:' || ids.value
    WHERE s.key GLOB 'release-selection:source:*' ORDER BY s.key, ids.key`);
  const removed = db.run("DELETE FROM app_state WHERE key GLOB 'cross-seed:selected-copy:*'");
  if (inserted.changes !== expected || removed.changes !== expected)
    throw new Error("Incomplete selected copy evidence");
  const migrated = db.query<{id:string},[number]>("SELECT id FROM lifecycle_selected_copies WHERE sequence>? ORDER BY sequence");
  for (const {id} of migrated.iterate(prior)) {
    if (sequences.get(id)?.pop()!==id) throw Error("Changed selected copy order");
  }
  db.run("DELETE FROM app_state WHERE key GLOB 'release-selection:source:*'");
}
