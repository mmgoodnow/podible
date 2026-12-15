import type { Database } from "bun:sqlite";
import type { Request } from "./demand";
import { requestLifetime } from "../../media/request-lifecycle";

/** Delete with the pre-conversion schema. No writes to the shared tables. */
export class LegacyRequests {
  constructor(private readonly db: Database) {}

  request({ family, scopeId, userId, requestKey, episodeIds, at }: Request) {
    if (family === "books") {
      this.db.query(`INSERT INTO book_requests(book_id,user_id,source,created_at) VALUES(?,?,'direct',?)
        ON CONFLICT(book_id,user_id) DO UPDATE SET source='direct',created_at=excluded.created_at
        WHERE book_requests.source='adopted'`).run(scopeId, userId, at);
      return this.db.query<{ id: number }, [number, number]>(
        "SELECT id FROM book_requests WHERE book_id=? AND user_id=?").get(scopeId,userId)!.id;
    }
    const tv = family === "tv";
    const table = tv ? "tv_requests" : "movie_requests";
    const values = tv ? [userId,scopeId,requestKey] : [userId,scopeId];
    const columns = tv ? "user_id,target_id,request_key" : "user_id,target_id";
    const previous = this.db.query<{ created_at: string; withdrawn_at: string | null }, (string | number)[]>(
      `SELECT created_at,withdrawn_at FROM ${table} WHERE user_id=? AND target_id=?${tv ? " AND request_key=?" : ""}`).get(...values);
    const row = this.db.query<{ id: number }, (string | number)[]>(`
      INSERT INTO ${table}(${columns},created_at) VALUES(${tv ? "?,?,?" : "?,?"},?)
      ON CONFLICT(${columns}) DO UPDATE SET withdrawn_at=NULL,created_at=excluded.created_at RETURNING id`)
      .get(...values, requestLifetime(previous, "request")!.createdAt)!;
    if (tv) this.extendTv(row.id, episodeIds);
    return row.id;
  }

  extendTv(requestId: number, episodeIds: readonly number[]) {
    const add = this.db.query(`INSERT OR IGNORE INTO tv_request_episodes(request_id,entry_id,episode_id)
      SELECT r.id,t.entry_id,? FROM tv_requests r JOIN tv_targets t ON t.id=r.target_id WHERE r.id=?`);
    for (const episode of episodeIds) add.run(episode,requestId);
  }

  withdraw(family: Request["family"], id: number, at: string) {
    if (family === "books") return this.db.run("DELETE FROM book_requests WHERE id=?", [id]).changes === 1;
    const table = family === "tv" ? "tv_requests" : "movie_requests";
    return this.db.run(`UPDATE ${table} SET withdrawn_at=? WHERE id=? AND withdrawn_at IS NULL`, [at,id]).changes === 1;
  }

  // Library demand, external origins and cascade deletion are implicit here.
  ensureBook(_bookId: number) {}
  removeBook(_bookId: number) {}
  markSeerr(_family: "movies" | "tv", _requestId: number) {}
}
