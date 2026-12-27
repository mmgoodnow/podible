import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet } from "@podible/database";
import { live } from "@podible/operations/store";

// Cheap read hint for the idle poller. A positive hint is never authority
// to run work. Re-read the clock and all reservations in the transaction.
export function dueHint(db: Database, kinds: readonly string[], now: number) {
  return !!typedGet(db, dbSql.selectFrom("operations").select("id").where("status", "in", live)
    .where("due_ms", "<=", now).where("kind", "in", kinds).limit(1));
}

// Running owners remain visible across every registration and connection.
// No ordering or page limit here. A blocked queue head must not hide work.
export function operationSnapshot(db: Database, now: number) {
  if (!db.inTransaction) throw Error("Operation snapshot requires a transaction");
  return typedAll(db, dbSql.selectFrom("operations as o")
    .select(["o.id", "o.kind", "o.stage", "o.input_json", "o.status", "o.due_ms", "o.receipt",
      "o.book_id", "o.release_id", "o.max_attempts", "o.dedupe_key", "o.generation", "o.created_at"])
    .where("o.status", "in", live)
    .where(eb => eb.or([eb("o.status", "=", "running"), eb("o.due_ms", "<=", now)])));
}
