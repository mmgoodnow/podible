import type { Database } from "bun:sqlite";
import { typedAll, sql } from "@podible/database";
import type { ClaimHistory } from "@podible/engine/demand";
import { incompleteClaims } from "./attempts";

// Keep unproven members in the result. An empty history, an incomplete
// roster or a live claim (including suspended demand) all protect the file.
export function claimHistory(db: Database, items: readonly string[]): ClaimHistory[] {
  const dates = new Map<string,(string|null)[]>();
  const rows = typedAll(db, sql<{item_id:string; withdrawn_at:string|null}>`
    WITH members(item_id) AS (SELECT DISTINCT value FROM json_each(${JSON.stringify(items)}))
    SELECT m.item_id, CASE WHEN NOT ${sql.raw(incompleteClaims)} THEN d.withdrawn_at END AS withdrawn_at
      FROM members m LEFT JOIN lifecycle_demands d ON d.item_id=m.item_id`);
  for (const {item_id,withdrawn_at} of rows) {
    const history = dates.get(item_id) ?? [];
    history.push(withdrawn_at);
    dates.set(item_id,history);
  }
  return [...dates].map(([itemId,withdrawals]) => ({itemId,withdrawals}));
}
