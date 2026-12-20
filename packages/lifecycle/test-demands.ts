import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedRun } from "@podible/database";
import { z } from "zod";

const id = z.number().int().positive().safe();
export const registration = z.strictObject({ id, clientId: z.string(), hash: z.string().regex(/^[a-f0-9]{40}$/) });
const marker = z.strictObject({
  kind: z.string().min(1), itemId: id, userId: id, requestId: id, afterTorrent: id.or(z.literal(0)), createdAt: z.iso.datetime(),
  phase: z.enum(["testing", "released", "withdrawn", "retired"]), registrations: z.array(registration).max(64),
});
export type TestRequest = z.infer<typeof marker>;

// The receipt outlives the request and sometimes its entire catalog entry.
// Never cascade its removal while a daemon acknowledgement is outstanding.
export function installTestDemands(db:Database) {
  if (!db.inTransaction) throw new Error("Test demand installation must be atomic");
  db.exec(`CREATE TABLE lifecycle_test_demands(
    family TEXT NOT NULL, subject_id INTEGER NOT NULL, user_id INTEGER NOT NULL, request_id INTEGER NOT NULL,
    after_torrent INTEGER NOT NULL, created_at TEXT NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN ('testing','released','withdrawn','retired')),
    registrations_json TEXT NOT NULL CHECK(json_type(registrations_json)='array'),
    PRIMARY KEY(family,subject_id)
  ) STRICT`);
}

// A real request, even from the original admin, adopts the item permanently.
export function keepRequestedItem(db:Database, family:TestRequest["kind"], itemId:number) {
  typedRun(db, dbSql.deleteFrom("lifecycle_test_demands").where("family", "=", family).where("subject_id", "=", itemId));
}

export function saveTestDemand(db:Database, value:TestRequest) {
  const test = marker.parse(value);
  typedRun(db, dbSql.insertInto("lifecycle_test_demands").orReplace().values({
    family: test.kind, subject_id: test.itemId, user_id: test.userId, request_id: test.requestId,
    after_torrent: test.afterTorrent, created_at: test.createdAt, phase: test.phase,
    registrations_json: JSON.stringify(test.registrations),
  }));
}

export function testDemands(db:Database, ...key: [] | [family:string,subject:number]) {
  const query = dbSql.selectFrom("lifecycle_test_demands").select([
    "family as kind", "subject_id as itemId", "user_id as userId", "request_id as requestId",
    "after_torrent as afterTorrent", "created_at as createdAt", "phase", "registrations_json as registrations",
  ]);
  return typedAll(db, key.length
    ? query.where("family", "=", key[0]).where("subject_id", "=", key[1])
    : query.where("phase", "!=", "retired").orderBy("created_at").orderBy("family").orderBy("subject_id"))
    .map(row => marker.parse({...row,registrations:JSON.parse(row.registrations)}));
}
