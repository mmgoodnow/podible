import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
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

export function bookAcquisitions(bookId:number) {
  return dbSql.selectFrom("lifecycle_acquisition_items as m")
    .innerJoin("lifecycle_items as i","i.id","m.item_id")
    .select("m.acquisition_id").distinct().where("i.work_id","=","book:"+bookId);
}

// Book cleanup also rewrites the shared reader view. A reservation for a
// different format on the same work still protects that view. An expired
// lease or missing timer is not evidence that the acquisition finished.
export function hasOpenBookAcquisition(db:Database,bookId:number) {
  return !!typedGet(db,dbSql.selectFrom("lifecycle_acquisitions").select("id")
    .where("status","=","open").where("id","in",bookAcquisitions(bookId)).limit(1));
}

class CatalogDemand {
  private readonly store: DemandStore;
  constructor(private readonly db: Database) { this.store = new DemandStore(db); }

  private key({ family, scopeId, userId, requestKey }: Request) {
    if (family !== "books") {
      if (!requestKey) throw new Error("Missing request key");
      const table = family === "tv" ? "tv_request_keys" : "movie_request_keys";
      return typedGet(this.db, dbSql.insertInto(table).values({ user_id: userId, target_id: scopeId, request_key: requestKey })
        .onConflict(c => c.columns(["user_id", "target_id", "request_key"]).doUpdateSet(eb => ({ user_id: eb.ref("excluded.user_id") })))
        .returning("id"))!.id;
    }
    return typedGet(this.db, dbSql.insertInto("book_request_keys").values({ user_id: userId, book_id: scopeId })
      .onConflict(c => c.columns(["user_id", "book_id"]).doUpdateSet(eb => ({ user_id: eb.ref("excluded.user_id") })))
      .returning("id"))!.id;
  }

  private scope(family: Family, scopeId: number, episodes?: readonly number[]) {
    switch (family) {
      case "books":
        return { workId: "book:" + scopeId, items: ["audio","ebook"].map(format =>
          ({ id: format + ":" + scopeId, format, policyKey: "default" })) };
      case "movies": {
        const row = typedGet(this.db, dbSql.selectFrom("movie_target_keys").select(["movie_id", "policy_key"]).where("id", "=", scopeId));
        if (!row) throw new Error("Missing movie");
        return { workId: "movie:" + row.movie_id,
          items: [{ id: "movie:" + scopeId, format: "movie", policyKey: row.policy_key }] };
      }
      case "tv": {
        const row = typedGet(this.db, dbSql.selectFrom("tv_target_keys").select(["entry_id", "policy_key"]).where("id", "=", scopeId));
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
        for (const [index, itemId] of itemIds.entries()) typedRun(this.db, dbSql.insertInto("lifecycle_tv_items").columns(["item_id", "target_id", "entry_id", "episode_id"])
          .expression(dbSql.selectFrom("tv_target_keys").select(eb => [
            eb.val(itemId).as("item_id"), "id as target_id", "entry_id", eb.val(episodeIds[index]!).as("episode_id"),
          ]).where("id", "=", scopeId)).onConflict(c => c.column("item_id").doNothing()));
      }
      return key;
    }).immediate();
  }

  extendTv(requestId: number, episodeIds: readonly number[]) {
    const prior = typedGet(this.db, dbSql.selectFrom("tv_request_keys").selectAll().where("id", "=", requestId));
    if (!prior) throw new Error("Missing TV request");
    this.request({ family:"tv", userId:prior.user_id, scopeId:prior.target_id, requestKey:prior.request_key,
      source:"seerr", episodeIds, at:new Date().toISOString() }, "extend");
  }

  withdraw(family: Family, requestId: number, at: string) {
    const id = prefix[family] + requestId;
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_requests").select("user_id").where("id", "=", id));
    if (!row) throw new Error("Missing lifecycle request");
    return this.store.withdraw(id,row.user_id,at);
  }

  ensureBook(bookId: number) {
    const row = typedGet(this.db, dbSql.selectFrom("books").select("added_at").where("id", "=", bookId));
    if (!row || typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(requestReads.book)} WHERE book_id=${bookId}`)) return;
    this.store.submit({ family:"books", userId:null, source:"library", id:"library:" + bookId,
      ...this.scope("books",bookId),mode:"renew" },row.added_at);
  }

  removeBook(bookId: number) {
    const privateReleases = typedAll(this.db, dbSql.selectFrom("book_offers").select("id")
      .where("book_id", "=", bookId)).map(row => "book:" + row.id);
    const attempts = typedAll(this.db,bookAcquisitions(bookId)).map(row=>row.acquisition_id);
    const requests = typedAll(this.db, dbSql.selectFrom("book_request_keys").select("id")
      .where("book_id", "=", bookId)).map(row => "book:" + row.id);
    new LifecycleStore(this.db).forgetWork("book:" + bookId,{
      attempts: [...new Set([...privateReleases, ...attempts])],
      requests: ["library:" + bookId, ...requests],
      privateReleases,
    });
  }
}

export function requests(db: Database) {
  if (!db.inTransaction) throw new Error("Request changes require a transaction");
  return new CatalogDemand(db);
}
