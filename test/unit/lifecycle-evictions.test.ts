import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { EvictionStore, installEvictions } from "@podible/lifecycle/evictions";
import { migrateEvictions } from "../../src/db/lifecycle/evictions";

test("cleanup reservations require no application tables and finish only once", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installEvictions(db);
  const store = new EvictionStore(db);
  const key = {namespace:"collection",id:"one"};
  const first = crypto.randomUUID(), second = crypto.randomUUID();
  const plan = {id:"removal",createdAt:new Date().toISOString(),device:"disk",files:[{id:first},{id:second}]};
  expect(()=>store.reserve(key,plan,1)).toThrow("Invalid cleanup reservation");
  db.transaction(()=>store.reserve(key,plan,1))();
  expect(store.pending("disk")).toBe(true);
  expect(store.pending("other")).toBe(false);
  expect(store.forJob(1)).toEqual([{id:plan.id,namespace:key.namespace}]);
  expect(()=>db.run("UPDATE lifecycle_evictions SET job_id=2")).toThrow("immutable");
  expect(()=>store.read(plan.id,{parse:()=>plan},()=>({...key,id:"two"}))).toThrow("does not match");
  let restored = false;
  for (const absent of [[],[first],[crypto.randomUUID()],[second,second]]) {
    expect(db.transaction(() => store.finish(plan.id,{outcome:"superseded",present:[first],absent,
      restore() { restored = true; return {}; }}))).toThrow("partition");
  }
  expect(restored).toBe(false);
  expect(store.pending("disk")).toBe(true);
  expect(db.transaction(() => store.finish(plan.id,{outcome:"evicted",present:[first],absent:[second]}))).toThrow("partition");
  const result = {outcome:"evicted" as const,present:[],absent:[first,second]};
  const finish = db.transaction(()=>store.finish(plan.id,result));
  finish();
  expect(finish).toThrow("completed");
  expect(store.pending("disk")).toBe(false);
  expect(store.completed(key)).toEqual([{plan_json:JSON.stringify(plan),result_json:JSON.stringify(result)}]);
});

test("an orphaned episode rolls back the entire cleanup migration even with FK enforcement disabled", () => {
  using db = new Database(":memory:");
  db.exec(`PRAGMA foreign_keys=OFF;
    CREATE TABLE jobs(id INTEGER PRIMARY KEY);
    CREATE TABLE retention_resources(namespace TEXT,resource_id TEXT);
    CREATE TABLE tv_target_keys(id INTEGER PRIMARY KEY);
    CREATE TABLE tv_episodes(id INTEGER PRIMARY KEY);
    INSERT INTO tv_target_keys VALUES(1);
    INSERT INTO tv_episodes VALUES(2);
    CREATE TABLE retention_evictions(id TEXT PRIMARY KEY,namespace TEXT,resource_id TEXT,plan_json TEXT,
      job_id INTEGER,created_at TEXT,finished_at TEXT,result_json TEXT);
    CREATE TABLE tv_episode_absences(target_id INTEGER,episode_id INTEGER,eviction_id TEXT REFERENCES retention_evictions(id));
    INSERT INTO tv_episode_absences VALUES(1,2,'missing')`);
  expect(()=>db.transaction(()=>migrateEvictions(db))()).toThrow("Invalid cleanup references");
  expect(db.query("SELECT * FROM tv_episode_absences").values()).toEqual([[1,2,"missing"]]);
  expect(db.query("SELECT * FROM retention_evictions").all()).toEqual([]);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='lifecycle_evictions'").get()).toBeNull();
});
