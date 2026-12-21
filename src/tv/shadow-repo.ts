import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import type { JobRow } from "../app-types";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { tvShadowInputSchema, tvShadowResultSchema, type TvShadowInput, type TvShadowResult, type TvShadowCase } from "./shadow-types";


function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") return `{${Object.entries(value).sort(([a], [b]) => a.localeCompare(b))
    .map(([key, entry]) => `${JSON.stringify(key)}:${canonical(entry)}`).join(",")}}`;
  return JSON.stringify(value);
}

export class TvShadowRepo {
  constructor(private db: Database, private beforeWrite: () => void, private getJob: (id: number) => JobRow | null) {}
  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }
  capture(raw: TvShadowInput) {
    const input = tvShadowInputSchema.parse(raw);
    const { observedAt, sonarr, libraryPath, ...observation } = input.observation;
    const hash = createHash("sha256").update(canonical({ ...input, observation })).digest("hex");
    return this.transaction(() => {
      const prior = typedGet(this.db, dbSql.selectFrom("tv_shadow_cases").select("id").where("input_hash", "=", hash));
      if (prior) return { caseId: prior.id, created: false };
      const row = typedGet(this.db, dbSql.insertInto("tv_shadow_cases").values({
        input_hash: hash, input_json: JSON.stringify(input), created_at: new Date().toISOString(),
      }).returning("id"))!;
      return { caseId: row.id, created: true };
    });
  }
  attachJob(id: number, jobId: number) {
    this.transaction(() => {
      const job = this.getJob(jobId);
      if (job?.type !== "tv_shadow_evaluate" || JSON.parse(job.payload_json ?? "{}").caseId !== id)
        throw new Error("TV shadow job does not own this case");
      const changed = typedRun(this.db, dbSql.updateTable("tv_shadow_cases").set({ job_id: jobId }).where("id", "=", id)
        .where(eb => eb.or([eb("job_id", "is", null), eb("job_id", "=", jobId)]))).changes;
      if (!changed) throw new Error("TV shadow case already has a different execution");
    });
  }
  finish(id: number, jobId: number, raw: TvShadowResult) {
    const result = JSON.stringify(tvShadowResultSchema.parse(raw));
    this.transaction(() => {
      const changed = typedRun(this.db, dbSql.updateTable("tv_shadow_cases").set({ result_json: result })
        .where("id", "=", id).where("job_id", "=", jobId).where("result_json", "is", null)).changes;
      if (!changed) {
        const row = typedGet(this.db, dbSql.selectFrom("tv_shadow_cases").select("result_json").where("id", "=", id).where("job_id", "=", jobId));
        if (row?.result_json !== result) throw new Error("TV shadow result is immutable or execution changed");
      }
    });
  }
  get(id: number): TvShadowCase | null {
    const row = typedGet(this.db, dbSql.selectFrom("tv_shadow_cases").selectAll().where("id", "=", id));
    if (!row) return null;
    const job = row.job_id ? this.getJob(row.job_id) : null;
    return {
      id: row.id, createdAt: row.created_at, jobId: row.job_id,
      status: job?.status ?? "unattached",
      error: job?.error ? "TV audit execution failed; inspect server diagnostics or retry the evaluation" : null,
      input: tvShadowInputSchema.parse(JSON.parse(row.input_json)),
      result: row.result_json ? tvShadowResultSchema.parse(JSON.parse(row.result_json)) : null,
    };
  }
  list(before?: number, limit = 25, includeHistory = false): TvShadowCase[] {
    return (typedAll(this.db, sql<{ id: number }>`SELECT c.id FROM tv_shadow_cases c WHERE c.id < ${before ?? Number.MAX_SAFE_INTEGER} AND (${includeHistory ? 1 : 0} OR NOT EXISTS (
      SELECT 1 FROM tv_shadow_cases newer WHERE newer.id>c.id
      AND json_extract(newer.input_json,'$.observation.key')=json_extract(c.input_json,'$.observation.key')
    )) ORDER BY c.id DESC LIMIT ${limit}`))
      .map(({ id }) => this.get(id)!);
  }
}
