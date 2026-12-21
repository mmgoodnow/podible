import type { Database } from "bun:sqlite";
import { dbSql, typedGet, typedRun, sql } from "@podible/database";
import { z } from "zod";

export const rankingsSchema = `
  CREATE TABLE IF NOT EXISTS lifecycle_rankings (
    ranking_id TEXT PRIMARY KEY CHECK(length(ranking_id)=64 AND ranking_id NOT GLOB '*[^0-9a-f]*'),
    plan_json TEXT NOT NULL CHECK(json_valid(plan_json))
  ) STRICT;
`;

export const rankingId = z.string().regex(/^[0-9a-f]{64}$/);

export function fingerprint(plan: unknown) {
  return new Bun.CryptoHasher("sha256").update(JSON.stringify(plan)).digest("hex");
}

export class RankingStore {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void = () => {}) {}

  save(plan: { acquisitionId: string }) {
    if (!this.db.inTransaction) throw new Error("Ranking must be committed with its checkpoint");
    this.beforeWrite();
    const id = fingerprint(plan);
    const inserted = typedRun(this.db, dbSql.insertInto("lifecycle_rankings")
      .values({ ranking_id: id, plan_json: JSON.stringify(plan) }).onConflict(oc => oc.column("ranking_id").doNothing()));
    if (!inserted.changes && fingerprint(this.read(id)) !== id)
      throw new Error("Mismatched selection checkpoint");
    return id;
  }

  read(id: string): unknown {
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_rankings").select("plan_json")
      .where("ranking_id", "=", rankingId.parse(id)));
    return row ? JSON.parse(row.plan_json) : null;
  }

  has(id: string) {
    // Pre-ranking recovery tails have a source job but no acquisition.
    return !!typedGet(this.db, dbSql.selectFrom("lifecycle_rankings").select("ranking_id")
      .where("ranking_id", "=", rankingId.parse(id)).where(sql<boolean>`json_type(plan_json,'$.acquisitionId') IS NOT NULL`));
  }
}
