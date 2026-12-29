import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { bookRankings } from "../../src/media/book-ranking";
import { RankingStore, rankingsSchema } from "@podible/lifecycle/rankings";
import { openDatabase } from "../../src/db";
import { bridge, historicalFixture } from "../fixtures/application";
import { fingerprint, rankings } from "../../src/media/ranking";
import { z } from "zod";

test("a ranking is committed with its decision and cannot resume another attempt", () => {
  using db = new Database(":memory:");
  db.run(rankingsSchema);
  const store = new RankingStore(db);
  const choices = rankings(z.string(),z.null());
  const plan = {acquisitionId:"one",baseline:fingerprint("initial"),first:1,position:1,
    attempts:["first","backup"],context:null};
  const save = () => choices.save(store,plan);
  expect(save).toThrow("committed with its checkpoint");
  expect(db.transaction(() => {
    save();
    throw new Error("interrupted");
  })).toThrow("interrupted");
  expect(db.query("SELECT * FROM lifecycle_rankings").get()).toBeNull();
  const id = db.transaction(save)();
  expect(choices.read(store,id,"one",{position:1,offset:0,baseline:plan.baseline}).remaining).toEqual(["backup"]);
  for (const expected of [{position:2},{offset:1},{baseline:fingerprint("upgrade")}])
    expect(() => choices.read(store,id,"one",expected)).toThrow("Mismatched selection checkpoint");
  expect(() => choices.read(store,id,"two")).toThrow("different acquisition");
  expect(db.transaction(() => choices.save(store,{...plan,first:2,position:2}))).toThrow("Mismatched selection checkpoint");
});

test("revision 38 book rankings retain the approved member and digest through migration", () => {
  const file = historicalFixture();
  const part = {mediaType:"ebook" as const,title:"Atlas",provider:"fixture",url:"https://example.invalid/book",
    guid:null,infoHash:"a".repeat(40),sizeBytes:null,seeders:null,leechers:null,raw:{}};
  const plan = {v:1,acquisitionId:"discovery:7",baseline:"b".repeat(64),first:0,position:0,
    attempts:[{ids:null,selection:{manifestation:{label:null,editionNote:null,language:null},parts:[part]}}],
    context:{backup:false,review:{mode:"deterministic",trigger:"none",confidence:1,reason:"fixture",error:null}}};
  const id = fingerprint(plan);
  {
    using old = new Database(file);
    expect(old.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[38]]);
    old.run("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)",
      ["acquisition:ranking:"+id,JSON.stringify(plan),new Date().toISOString()]);
  }
  bridge(file);
  // The archived bridge stops at 56. Exercise its persisted checkpoint in
  // isolation, while preserving the live worker's startup boundary.
  expect(() => openDatabase(file)).toThrow("Unsupported lifecycle installation");
  using db = new Database(file);
  db.exec("PRAGMA foreign_keys = ON");
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[56]]);
  const store = new RankingStore(db);
  const page = bookRankings.read(store,id,plan.acquisitionId,{offset:0});
  expect(page.current.selection.parts).toEqual([part]);
  const {acquisitionId,baseline,first,position,attempts,context} = page;
  expect(db.transaction(()=>bookRankings.save(store,{acquisitionId,baseline,first,position,attempts,context},id))()).toBe(id);
  expect(db.query("SELECT count(*) FROM lifecycle_rankings").values()).toEqual([[1]]);
  db.run("UPDATE lifecycle_rankings SET plan_json=?",[JSON.stringify({...plan,baseline:"c".repeat(64)})]);
  expect(()=>db.transaction(()=>bookRankings.save(store,{acquisitionId,baseline,first,position,attempts,context},id))())
    .toThrow("Mismatched selection checkpoint");
});
