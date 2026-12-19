import type { Database } from "bun:sqlite";
import { DemandStore, LifecycleStore } from "@podible/lifecycle/store";
import { requestReads } from "./request-reads";

type Family = "books" | "movies" | "tv";
export type Request = {
  userId: number;
  scopeId: number;
  at: string;
} & (
  | { family: "tv"; source: "direct" | "seerr"; requestKey: string; episodeIds: readonly number[] }
  | { family: "movies"; source: "direct" | "seerr"; requestKey: string; episodeIds?: never }
  | { family: "books"; source: "direct"; requestKey?: never; episodeIds?: never; performance?: string }
);
const prefix = { books: "book:", movies: "movie:", tv: "tv:" };

class CatalogDemand {
  private readonly store: DemandStore;
  constructor(private readonly db: Database) { this.store = new DemandStore(db); }

  private key({ family, scopeId, userId, requestKey }: Request) {
    if (family !== "books") {
      if (!requestKey) throw new Error("Missing request key");
      const table = family === "tv" ? "tv_request_keys" : "movie_request_keys";
      return this.db.query<{ id: number }, [number,number,string]>(`
        INSERT INTO ${table}(user_id,target_id,request_key) VALUES(?,?,?)
        ON CONFLICT(user_id,target_id,request_key) DO UPDATE SET user_id=excluded.user_id RETURNING id`)
        .get(userId,scopeId,requestKey)!.id;
    }
    return this.db.query<{ id: number },[number,number]>(`INSERT INTO book_request_keys(user_id,book_id) VALUES(?,?)
      ON CONFLICT(user_id,book_id) DO UPDATE SET user_id=excluded.user_id RETURNING id`).get(userId,scopeId)!.id;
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
      if (input.family === "books" && input.performance)
        scope.items.push({id:"audio:"+scopeId+":"+input.performance,format:"audio",policyKey:input.performance});
      const {itemIds} = this.store.submit({ id, family, userId, source, ...scope, mode },at);
      if (family === "books") this.store.withdraw("library:" + scopeId,null,at);
      if (family === "tv") {
        for (const [index, itemId] of itemIds.entries()) this.db.run(`
          INSERT INTO lifecycle_tv_items(item_id,target_id,entry_id,episode_id)
          SELECT ?,id,entry_id,? FROM tv_target_keys WHERE id=? ON CONFLICT(item_id) DO NOTHING`,
          [itemId,episodeIds[index]!,scopeId]);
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

  withdraw(family: Family, requestId: number, at: string) {
    const id = prefix[family] + requestId;
    const row = this.db.query<{ user_id: number },[string]>("SELECT user_id FROM lifecycle_requests WHERE id=?").get(id);
    if (!row) throw new Error("Missing lifecycle request");
    return this.store.withdraw(id,row.user_id,at);
  }

  ensureBook(bookId: number) {
    const row = this.db.query<{ added_at: string },[number]>("SELECT added_at FROM books WHERE id=?").get(bookId);
    if (!row || this.db.query(`SELECT 1 FROM ${requestReads.book} WHERE book_id=?`).get(bookId)) return;
    this.store.submit({ family:"books", userId:null, source:"library", id:"library:" + bookId,
      ...this.scope("books",bookId),mode:"renew" },row.added_at);
  }

  removeBook(bookId: number) {
    const ids = (sql: string) => this.db.query<{id:string},[number]>(sql).all(bookId).map(row => row.id);
    const privateReleases = ids("SELECT 'book:' || id AS id FROM book_offers WHERE book_id=?");
    new LifecycleStore(this.db).forgetWork("book:" + bookId,{
      attempts: [...privateReleases, ...ids(`SELECT DISTINCT acquisition_id AS id FROM jobs
        WHERE type='acquire' AND book_id=? AND release_id IS NULL AND acquisition_id IS NOT NULL`)],
      requests: ["library:" + bookId, ...ids("SELECT 'book:' || id AS id FROM book_request_keys WHERE book_id=?")],
      privateReleases,
    });
  }
}

export function requests(db: Database) {
  if (!db.inTransaction) throw new Error("Request changes require a transaction");
  return new CatalogDemand(db);
}
