import type { Database } from "bun:sqlite";
import { DemandStore, InventoryStore } from "@podible/lifecycle/store";
import { removeBookReleases } from "./releases";
import { LegacyRequests } from "./legacy-requests";
import { usesLifecycle } from "./installation";
import { requestReads } from "./request-reads";

type Family = "books" | "movies" | "tv";
export type Request = {
  userId: number;
  scopeId: number;
  at: string;
} & (
  | { family: "tv"; source: "direct" | "seerr"; requestKey: string; episodeIds: readonly number[] }
  | { family: "books" | "movies"; source: "direct"; requestKey?: never; episodeIds?: never }
);
const prefix = { books: "book:", movies: "movie:", tv: "tv:" };

class CatalogDemand {
  private readonly store: DemandStore;
  constructor(private readonly db: Database) { this.store = new DemandStore(db); }

  private key({ family, scopeId, userId, requestKey }: Request) {
    if (family === "tv") {
      if (!requestKey) throw new Error("Missing TV request key");
      return this.db.query<{ id: number }, [number,number,string]>(`
        INSERT INTO tv_request_keys(user_id,target_id,request_key) VALUES(?,?,?)
        ON CONFLICT(user_id,target_id,request_key) DO UPDATE SET user_id=excluded.user_id RETURNING id`)
        .get(userId,scopeId,requestKey)!.id;
    }
    const [table,column] = family === "books" ? ["book_request_keys","book_id"] : ["movie_request_keys","target_id"];
    return this.db.query<{ id: number },[number,number]>(`INSERT INTO ${table}(user_id,${column}) VALUES(?,?)
      ON CONFLICT(user_id,${column}) DO UPDATE SET user_id=excluded.user_id RETURNING id`).get(userId,scopeId)!.id;
  }

  private scope(family: Family, scopeId: number, episodes?: readonly number[]) {
    switch (family) {
      case "books":
        return { workId: "book:" + scopeId, items: ["audio","ebook"].map(format =>
          ({ id: format + ":" + scopeId, format, policyKey: "default" })) };
      case "movies": {
        const row = this.db.query<{ movie_id: number; policy_key: string },[number]>(
          "SELECT movie_id,policy_key FROM movie_target_keys WHERE id=?").get(scopeId);
        if (!row) throw new Error("Missing movie");
        return { workId: "movie:" + row.movie_id,
          items: [{ id: "movie:" + scopeId, format: "movie", policyKey: row.policy_key }] };
      }
      case "tv": {
        const row = this.db.query<{ entry_id: number; policy_key: string },[number]>(
          "SELECT entry_id,policy_key FROM tv_target_keys WHERE id=?").get(scopeId);
        if (!row || !episodes?.length) throw new Error("Missing TV coverage");
        return { workId: "tv:" + row.entry_id, items: episodes.map(episode =>
          ({ id: "tv:" + scopeId + ":" + episode, format: "tv", policyKey: row.policy_key })) };
      }
    }
  }

  request(input: Request, mode: "renew" | "extend" = "renew") {
    return this.db.transaction(() => {
      const { family, userId, scopeId, source, at, episodeIds } = input;
      const key = this.key(input), id = prefix[family] + key;
      const scope = this.scope(family,scopeId,episodeIds);
      this.store.request({ id, family, userId, source, ...scope },at,mode);
      if (family === "books") {
        this.store.withdraw("library:" + scopeId,null,at);
        if (source === "direct") this.db.run(`UPDATE lifecycle_requests SET source='direct',created_at=?
          WHERE id=? AND source='adopted'`,[at,id]);
      }
      if (family === "tv") {
        for (const [index, item] of scope.items.entries()) this.db.run(`
          INSERT INTO lifecycle_tv_items(item_id,target_id,entry_id,episode_id)
          SELECT ?,id,entry_id,? FROM tv_target_keys WHERE id=? ON CONFLICT(item_id) DO NOTHING`,
          [item.id,episodeIds[index]!,scopeId]);
      }
      return key;
    }).immediate();
  }

  extendTv(requestId: number, episodeIds: readonly number[]) {
    const prior = this.db.query<{ target_id: number; user_id: number; request_key: string },[number]>(
      "SELECT * FROM tv_request_keys WHERE id=?").get(requestId);
    if (!prior) throw new Error("Missing TV request");
    this.request({ family:"tv", userId:prior.user_id, scopeId:prior.target_id, requestKey:prior.request_key,
      source:"seerr", episodeIds, at:new Date().toISOString() }, "extend");
  }

  markSeerr(family: "movies" | "tv", requestId: number) {
    const result = this.db.run("UPDATE lifecycle_requests SET source='seerr' WHERE id=?", [prefix[family] + requestId]);
    if (!result.changes) throw new Error("Missing imported request");
  }

  withdraw(family: Family, requestId: number, at: string) {
    const id = prefix[family] + requestId;
    const row = this.db.query<{ user_id: number },[string]>("SELECT user_id FROM lifecycle_requests WHERE id=?").get(id);
    if (!row) throw new Error("Missing lifecycle request");
    return this.store.withdraw(id,row.user_id,at).length > 0;
  }

  ensureBook(bookId: number) {
    const row = this.db.query<{ added_at: string },[number]>("SELECT added_at FROM books WHERE id=?").get(bookId);
    if (!row || this.db.query(`SELECT 1 FROM ${requestReads(this.db).book} WHERE book_id=?`).get(bookId)) return;
    this.store.request({ family:"books", userId:null, source:"library", id:"library:" + bookId,
      ...this.scope("books",bookId) },row.added_at,"renew");
  }

  removeBook(bookId: number) {
    const work = "book:" + bookId;
    if (this.db.query(`SELECT 1 FROM lifecycle_version_items m JOIN lifecycle_items i ON i.id=m.item_id
      JOIN lifecycle_version_items sibling USING(version_id) JOIN lifecycle_items other ON other.id=sibling.item_id
      WHERE i.work_id=? AND other.work_id<>i.work_id LIMIT 1`).get(work))
      throw new Error("Cannot remove a version shared with another work");
    const attempts = `SELECT 'book:' || id FROM book_offers WHERE book_id=?1
      UNION SELECT acquisition_id FROM jobs WHERE type='acquire' AND book_id=?1 AND release_id IS NULL`;
    this.db.run(`DELETE FROM lifecycle_versions WHERE id IN (
      SELECT v.version_id FROM lifecycle_version_items v JOIN lifecycle_items i ON i.id=v.item_id WHERE i.work_id=?)`,[work]);
    removeBookReleases(this.db, bookId);
    const inventory = new InventoryStore(this.db);
    for (const {id} of this.db.query<{id:string},[number]>(
      `SELECT id FROM lifecycle_acquisitions WHERE id IN (${attempts})`).all(bookId)) inventory.detach(id);
    this.db.run(`DELETE FROM lifecycle_acquisition_items WHERE acquisition_id IN (${attempts})`,[bookId]);
    this.db.run(`DELETE FROM lifecycle_acquisitions WHERE id IN (${attempts})`,[bookId]);
    this.db.run(`DELETE FROM lifecycle_requests WHERE id=? OR id IN
      (SELECT 'book:' || id FROM book_request_keys WHERE book_id=?)`, ["library:" + bookId,bookId]);
    this.db.run("DELETE FROM lifecycle_events WHERE item_id IN (SELECT id FROM lifecycle_items WHERE work_id=?)",[work]);
    this.db.run("DELETE FROM lifecycle_items WHERE work_id=?",[work]);
    this.db.run("DELETE FROM lifecycle_works WHERE id=?",[work]);
  }
}

export function requests(db: Database) {
  if (!db.inTransaction) throw new Error("Request changes require a transaction");
  return usesLifecycle(db) ? new CatalogDemand(db) : new LegacyRequests(db);
}
