import type { Database } from "bun:sqlite";
import { dbSql, typedGet, typedRun } from "@podible/database";

export function claimAcquisitionLatency(db: Database, media: "movie" | "tv", acquisitionId: number) {
  return typedRun(db, dbSql.insertInto("acquisition_latency_receipts").orIgnore()
    .values({ media, acquisition_id: acquisitionId })).changes === 1;
}

export function readAcquisitionEventTime(db: Database, media: "movie" | "tv", key: string, stage: "available" | "publishing") {
  const table = media === "movie" ? "movie_events" : "tv_events";
  return typedGet(db, dbSql.selectFrom(table).select("created_at")
    .where("event_key", "=", key).where("stage", "=", stage))?.created_at ?? null;
}
