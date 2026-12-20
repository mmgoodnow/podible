import { typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { DemandStore } from "@podible/lifecycle/store";
import type { Claim } from "@podible/engine/demand";

// Request history includes withdrawals. Membership is immutable across
// eviction; automated discovery omits episodes explicitly marked absent.
const membership = `SELECT k.id AS request_id,i.entry_id,i.episode_id FROM tv_request_keys k
  JOIN lifecycle_request_items m ON m.id='tv:' || k.id
  JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=k.target_id`;

function history(kind: "movie" | "tv") {
  const lifetime = kind === "tv" ? "k.request_key,r.withdrawn_at,r.created_at" : "r.created_at,r.withdrawn_at";
  return `(SELECT k.id,k.user_id,k.target_id,${lifetime} FROM ${kind}_request_keys k
    JOIN lifecycle_requests r ON r.id='${kind}:' || k.id AND r.user_id=k.user_id)`;
}

function claims(kind: "movie" | "tv") {
  return `(SELECT k.id,k.user_id,k.target_id,r.created_at,r.source FROM ${kind}_request_keys k
    JOIN lifecycle_requests r ON r.id='${kind}:' || k.id AND r.user_id=k.user_id WHERE r.withdrawn_at IS NULL)`;
}

export const claimColumns = "r.id AS requestId,r.user_id AS userId,r.created_at AS createdAt,r.source";

const bookHistory = `(SELECT k.id,k.book_id,k.user_id,r.source,r.created_at,r.withdrawn_at FROM book_request_keys k
  JOIN lifecycle_requests r ON r.id='book:' || k.id AND r.user_id=k.user_id)`;

export const requestReads = {
  bookHistory,
  book: `(SELECT * FROM ${bookHistory} WHERE withdrawn_at IS NULL)`,
  movie: history("movie"),
  tv: history("tv"),
  movieClaims: claims("movie"),
  tvClaims: claims("tv"),
  episodes: "(" + membership + ")",
  wanted: `(${membership} WHERE NOT EXISTS (SELECT 1 FROM tv_episode_absences a
    WHERE a.target_id=i.target_id AND a.episode_id=i.episode_id))`,
};

// Keep explicit requests for an evicted resource, including those that
// reuse an existing claim. Also cover claims without a catalog request key.
export function latestRetentionRequest(db: Database, prior: string | null,
  scope: { movie: number } | { series: number; episodes: number[] }) {
  const items = "movie" in scope ? ["movie:" + scope.movie] :
    typedAll(db, sql<{ item: string }>`
      SELECT 'tv:' || k.id || ':' || e.value AS item
      FROM tv_target_keys k CROSS JOIN json_each(${JSON.stringify(scope.episodes)}) e WHERE k.entry_id=${scope.series}
    `).map(row => row.item);
  const date = new DemandStore(db).latestRequestAt(items);
  return date && (prior === null || Date.parse(date) > Date.parse(prior)) ? date : prior;
}

// Format-level book membership is stored once per item. A library claim
// has no catalog request key, but still represents real demand.
export function bookClaims(db: Database, bookId: number): Claim[] {
  const history = typedAll(db, sql<{ requestId:number|null; source:string; userId:number|null; createdAt:string; withdrawn:string|null }>`
    SELECT DISTINCT k.id AS requestId,d.source,d.user_id AS userId,d.created_at AS createdAt,d.withdrawn_at AS withdrawn
    FROM lifecycle_items i JOIN lifecycle_demands d ON d.item_id=i.id
    LEFT JOIN book_request_keys k ON 'book:' || k.id=d.id AND k.book_id=${bookId} AND k.user_id=d.user_id
    WHERE i.work_id=${"book:" + bookId} ORDER BY k.id`);
  if (!history.length) throw new Error("Missing book demand");
  return history.filter(row => row.withdrawn === null)
    .map(({source,userId,createdAt,requestId}): Claim => {
      if (source === "library" && requestId === null) return {source,userId,createdAt};
      if (requestId === null || userId === null || (source !== "direct" && source !== "adopted" && source !== "seerr"))
        throw new Error("Invalid book demand");
      return {source,userId,createdAt,requestId};
    });
}
