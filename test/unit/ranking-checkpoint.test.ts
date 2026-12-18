import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { RankingStore, rankingsSchema } from "@podible/lifecycle/rankings";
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
