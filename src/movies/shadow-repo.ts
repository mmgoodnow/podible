import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import type { JobRow } from "../app-types";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import {
  shadowInputSchema,
  shadowResultSchema,
  shadowReviewSchema,
  type ShadowInput,
  type ShadowResult,
} from "./shadow-types";

export class MovieShadowRepo {
  constructor(
    private db: Database,
    private beforeWrite: () => void,
    private getJob: (id: number) => JobRow | null,
  ) {}
  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }
  capture(raw: ShadowInput) {
    const input = shadowInputSchema.parse(raw);
    // Poll time/outcome are not decision inputs; changing them must not repay the agent.
    const { observedAt, radarr, libraryPath, ...evidence } = input.observation;
    const hash = createHash("sha256")
      .update(JSON.stringify({ ...input, observation: evidence }))
      .digest("hex");
    return this.transaction(() => {
      const existing = typedGet(this.db, dbSql.selectFrom("movie_shadow_cases").select("id").where("input_hash", "=", hash));
      if (existing) return { caseId: existing.id, created: false };
      const row = typedGet(this.db, dbSql.insertInto("movie_shadow_cases").values({
        input_hash: hash, input_json: JSON.stringify(input), created_at: new Date().toISOString(),
      }).returning("id"))!;
      return { caseId: row.id, created: true };
    });
  }
  attachJob(id: number, jobId: number) {
    this.transaction(() => typedRun(this.db, dbSql.updateTable("movie_shadow_cases")
      .set({ job_id: jobId }).where("id", "=", id)));
  }
  finish(id: number, result: ShadowResult) {
    const result_json = JSON.stringify(shadowResultSchema.parse(result));
    this.transaction(() => typedRun(this.db, dbSql.updateTable("movie_shadow_cases")
      .set({ result_json }).where("id", "=", id)));
  }
  review(id: number, review: Parameters<typeof shadowReviewSchema.parse>[0]) {
    const review_json = JSON.stringify(shadowReviewSchema.parse(review));
    this.transaction(() => typedRun(this.db, dbSql.updateTable("movie_shadow_cases")
      .set({ review_json }).where("id", "=", id)));
  }
  get(id: number) {
    const row = typedGet(this.db, dbSql.selectFrom("movie_shadow_cases").selectAll().where("id", "=", id));
    if (!row) return null;
    const job = row.job_id ? this.getJob(row.job_id) : null;
    return {
      id: row.id,
      createdAt: row.created_at,
      jobId: row.job_id,
      status: job?.status ?? "queued",
      error: job?.error ?? null,
      input: shadowInputSchema.parse(JSON.parse(row.input_json)),
      result: row.result_json
        ? shadowResultSchema.parse(JSON.parse(row.result_json))
        : null,
      review: row.review_json
        ? shadowReviewSchema.parse(JSON.parse(row.review_json))
        : null,
    };
  }
  list(before?: number, limit = 50, includeHistory = false) {
    return (
      typedAll(this.db, sql<{ id: number }>`SELECT c.id FROM movie_shadow_cases c WHERE c.id < ${before ?? Number.MAX_SAFE_INTEGER} AND (${includeHistory ? 1 : 0} OR NOT EXISTS (
          SELECT 1 FROM movie_shadow_cases newer WHERE newer.id > c.id
          AND json_extract(newer.input_json, '$.observation.key') = json_extract(c.input_json, '$.observation.key')
        )) ORDER BY c.id DESC LIMIT ${limit}`)
    ).map(({ id }) => this.get(id)!);
  }
}
