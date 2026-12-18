import type { Database } from "bun:sqlite";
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
  constructor(private readonly db: Database) {}

  save(plan: { acquisitionId: string }) {
    if (!this.db.inTransaction) throw new Error("Ranking must be committed with its checkpoint");
    const id = fingerprint(plan);
    const inserted = this.db.query(`INSERT INTO lifecycle_rankings(ranking_id,plan_json)
      VALUES(?,?) ON CONFLICT(ranking_id) DO NOTHING`).run(id,JSON.stringify(plan));
    if (!inserted.changes && fingerprint(this.read(id)) !== id)
      throw new Error("Mismatched selection checkpoint");
    return id;
  }

  read(id: string): unknown {
    const row = this.db.query<{plan_json:string},[string]>(
      "SELECT plan_json FROM lifecycle_rankings WHERE ranking_id=?").get(rankingId.parse(id));
    return row ? JSON.parse(row.plan_json) : null;
  }

  has(id: string) {
    // Pre-ranking recovery tails have a source job but no acquisition.
    return !!this.db.query(`SELECT 1 FROM lifecycle_rankings WHERE ranking_id=?
      AND json_type(plan_json,'$.acquisitionId') IS NOT NULL`).get(rankingId.parse(id));
  }
}

export function migrateRankingStore(db: Database) {
  if (!db.inTransaction) throw new Error("Ranking migration requires a transaction");
  for (const prefix of ["acquisition:ranking:", "release-selection:book:"]) {
    db.run(`INSERT INTO lifecycle_rankings(ranking_id,plan_json)
      SELECT substr(key,?),value_json FROM app_state WHERE key GLOB ?`, [prefix.length+1,prefix+"*"]);
    db.run("DELETE FROM app_state WHERE key GLOB ?",[prefix+"*"]);
  }
}
