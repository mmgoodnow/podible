import type { Database } from "bun:sqlite";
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
  if (!db.inTransaction) throw new Error("Test demand conversion must be atomic");
  db.exec(`CREATE TABLE lifecycle_test_demands(
    family TEXT NOT NULL, subject_id INTEGER NOT NULL, user_id INTEGER NOT NULL, request_id INTEGER NOT NULL,
    after_torrent INTEGER NOT NULL, created_at TEXT NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN ('testing','released','withdrawn','retired')),
    registrations_json TEXT NOT NULL CHECK(json_type(registrations_json)='array'),
    PRIMARY KEY(family,subject_id)
  ) STRICT`);
  for (const {key,value_json} of db.query<{key:string;value_json:string},[]>(
    "SELECT key,value_json FROM app_state WHERE key GLOB 'test-request:v1:*'").all()) {
    const row = marker.parse(JSON.parse(value_json));
    if (key !== "test-request:v1:"+row.kind+":"+row.itemId) throw new Error("Test request identity changed");
    saveTestDemand(db,row);
    db.run("DELETE FROM app_state WHERE key=?",[key]);
  }
}

// A real request, even from the original admin, adopts the item permanently.
export function keepRequestedItem(db:Database, family:TestRequest["kind"], itemId:number) {
  db.run("DELETE FROM lifecycle_test_demands WHERE family=? AND subject_id=?",[family,itemId]);
}

export function saveTestDemand(db:Database, value:TestRequest) {
  const test = marker.parse(value);
  db.run(`INSERT OR REPLACE INTO lifecycle_test_demands
    (family,subject_id,user_id,request_id,after_torrent,created_at,phase,registrations_json)
    VALUES(?,?,?,?,?,?,?,?)`,[test.kind,test.itemId,test.userId,test.requestId,test.afterTorrent,
      test.createdAt,test.phase,JSON.stringify(test.registrations)]);
}

export function testDemands(db:Database, ...key: [] | [family:string,subject:number]) {
  const filter = key.length ? "family=? AND subject_id=?" : "phase!='retired' ORDER BY created_at,family,subject_id";
  return db.query<Omit<TestRequest,"registrations"> & {registrations:string},(string|number)[]>(`
    SELECT family AS kind,subject_id AS itemId,user_id AS userId,request_id AS requestId,
      after_torrent AS afterTorrent,created_at AS createdAt,phase,registrations_json AS registrations
    FROM lifecycle_test_demands WHERE ${filter}`).all(...key)
    .map(row => marker.parse({...row,registrations:JSON.parse(row.registrations)}));
}
