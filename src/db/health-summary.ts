import type { Database } from "bun:sqlite";
import { dbSql, sql, typedAll } from "@podible/database";
import type { JobRow } from "../app-types";

export function healthSummary(db: Database, rows: readonly Pick<JobRow, "status">[]) {
  const jobs: Record<string, number> = {};
  for (const job of rows) jobs[job.status] = (jobs[job.status] ?? 0) + 1;
  const counts = typedAll(db, dbSql.selectFrom("book_offers as o")
    .innerJoin("lifecycle_release_sources as a", join =>
      join.on("a.release_id", "=", sql<string>`'book:' || ${sql.ref("o.id")}`))
    .select(eb => ["a.phase as status", eb.fn.countAll<number>().as("c")])
    .groupBy("a.phase"));
  return { jobs, releases: Object.fromEntries(counts.map(row => [row.status, row.c])), queueSize: jobs.queued ?? 0 };
}
