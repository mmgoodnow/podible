import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, sql } from "@podible/database";
import type { IndependentWork } from "@podible/operations/store";
import { metricsKind, retiredComparisons } from "../job-types";
import { isServiceKind, isServiceStage } from "../service-operations";
import { acquisitionWork, reuseWork } from "./lifecycle/acquisition-schedule";
import { metricsId } from "./operations";

export const metricsWork: IndependentWork = {
  kind: metricsKind, leaseMs: 90_000, concurrency: 1,
  accepts: row => row.kind === metricsKind && row.id === metricsId && row.stage === "observe" && row.input_json === '{"v":1}',
};

export function validateOperations(db: Database, extra: readonly IndependentWork[] = []) {
  const registry = new Map([metricsWork, acquisitionWork, reuseWork].map(work => [work.kind, work]));
  for (const work of extra) {
    if (registry.has(work.kind) || isServiceKind(work.kind) || retiredComparisons.some(kind => kind === work.kind))
      throw Error("Reserved operation kind");
    registry.set(work.kind, work);
  }
  const rows = typedAll(db, dbSql.selectFrom("operations")
    .select(["id", "kind", "stage", "input_json", "status", "created_at"])
    .where("status", "not in", ["done", "cancelled"]));
  for (const row of rows) {
    if (row.created_at !== null) {
      if (isServiceStage(row.kind,row.stage)) continue;
      // Retired failures are readable history, never runnable.
      if (row.status === "failed" && (row.stage === "archived" || retiredComparisons.some(kind => kind === row.kind))) continue;
    } else if (registry.get(row.kind)?.accepts(row)) continue;
    throw Error(`Unconverted operation ${row.kind}/${row.stage} prevents SQLite worker startup`);
  }
}

export function initializeOperations(db: Database, extra?: readonly IndependentWork[]) {
  db.exec("PRAGMA foreign_keys = ON;");
  if (!db.query<{ foreign_keys: number }, []>("PRAGMA foreign_keys").get()?.foreign_keys)
    throw new Error("Lifecycle storage requires foreign keys");
  if (!typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='operation_cutover'`))
    throw new Error("Unconverted operations: missing operation cutover marker");
  const rows = typedAll(db, dbSql.selectFrom("operation_cutover").select("version"));
  if (rows.length !== 1 || rows[0]?.version !== 1) throw new Error("Invalid operation cutover");
  validateOperations(db,extra);
  return true;
}
