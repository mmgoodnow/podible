import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import type { LibraryFormat } from "@podible/application/formats";

// Resolve item identities and live request authority only.
type Claim = { work: string; item: string; target: number; request: number };
// Ordinary catch-up can remain serial. Only a live, unsuspended request
// benefits from letting unrelated endpoints make progress independently.
export function wantedFormats(db: Database) {
  const rows = typedAll(db, sql<{ format: string }>`
    SELECT DISTINCT i.format FROM lifecycle_items i JOIN lifecycle_demands d ON d.item_id=i.id
    WHERE d.withdrawn_at IS NULL
      AND NOT EXISTS (SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=i.id)`);
  return new Set(rows.map(row => row.format));
}

export function scopes(db: Database, media: LibraryFormat) {
  const rows = typedAll(db, sql<Claim>`
    SELECT i.work_id AS work, i.id AS item,
      CAST(substr(i.id,instr(i.id,':')+1) AS INTEGER) AS target,
      min(CAST(substr(d.id,instr(d.id,':')+1) AS INTEGER)) AS request
    FROM lifecycle_items i JOIN lifecycle_demands d ON d.item_id=i.id
    WHERE i.format=${media} AND d.withdrawn_at IS NULL
      AND NOT EXISTS (SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=i.id)
      AND CASE i.format
        WHEN 'tv' THEN EXISTS (SELECT 1 FROM tv_request_keys r JOIN lifecycle_tv_items t
          ON t.target_id=r.target_id AND t.item_id=i.id WHERE d.id='tv:'||r.id AND r.user_id=d.user_id)
        WHEN 'movie' THEN EXISTS (SELECT 1 FROM movie_request_keys r
          WHERE i.id='movie:'||r.target_id AND d.id='movie:'||r.id AND r.user_id=d.user_id)
        ELSE (d.source='library' AND d.user_id IS NULL AND d.id='library:'||substr(i.work_id,6))
          OR EXISTS (SELECT 1 FROM book_request_keys r WHERE d.id='book:'||r.id
            AND r.book_id=CAST(substr(i.work_id,6) AS INTEGER) AND r.user_id=d.user_id)
      END
    GROUP BY i.id ORDER BY work,target,item`);
  const groups = new Map<number, Claim[]>();
  for (const row of rows) {
    const set = groups.get(row.target) ?? [];
    set.push(row);
    groups.set(row.target, set);
  }
  return groups;
}
