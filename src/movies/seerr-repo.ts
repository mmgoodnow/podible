import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import type { SeerrRequest } from "./seerr";
export class MovieSeerrRepo {
  constructor(
    private db: Database,
    private beforeWrite: () => void,
  ) {}
  feed(instance: string) {
    return typedGet(this.db, dbSql.selectFrom("movie_request_feeds").select(["baseline_id as baselineId", "cursor", "created_at as createdAt"])
      .where("instance", "=", instance));
  }
  start(instance: string, baselineId: number, cursor: string) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      typedRun(this.db, dbSql.insertInto("movie_request_feeds").orIgnore().values({
        instance, baseline_id: baselineId, cursor, created_at: new Date().toISOString(),
      }));
      return this.feed(instance)!;
    });
  }
  advance(instance: string, cursor: string) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      typedRun(this.db, dbSql.updateTable("movie_request_feeds").set({ cursor: sql<string>`max(cursor, ${cursor})` })
        .where("instance", "=", instance));
    });
  }
  origin(instance: string, id: number) {
    return typedGet(this.db, dbSql.selectFrom("movie_request_origins").select("request_id as requestId")
      .where("instance", "=", instance).where("external_request_id", "=", id));
  }
  attach(instance: string, source: SeerrRequest, requestId: number) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      typedRun(this.db, dbSql.insertInto("movie_request_origins").values({
        instance, external_request_id: source.id, request_id: requestId,
        source_json: JSON.stringify(source), created_at: new Date().toISOString(),
      }));
    });
  }
  list(limit = 50, instance?: string) {
    return (
      typedAll(this.db, dbSql.selectFrom("movie_request_origins")
        .select(["instance", "external_request_id as externalRequestId", "request_id as requestId", "source_json", "created_at as createdAt"])
        .$if(instance != null, q => q.where("instance", "=", instance!))
        .orderBy("created_at", "desc").orderBy("external_request_id", "desc").limit(limit))
    ).map((r) => ({
      instance: r.instance,
      externalRequestId: r.externalRequestId,
      requestId: r.requestId,
      source: JSON.parse(r.source_json) as SeerrRequest,
      createdAt: r.createdAt,
    }));
  }
}
