import { expect, test } from "bun:test";
import { CandidateHistory, searchSources } from "@podible/engine/choices";
import { RejectedRelease } from "@podible/engine/acquisition";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { probeReplacement, rankOffers, sourceMember, sourcePolicy } from "../../src/worker/selection";

const stalled = {key:"original",infoHash:"abc",url:"https://fixture.test/current"};
const backup = {key:"backup",infoHash:"def",url:"https://fixture.test/next"};
const alias = {...backup,key:"alias",infoHash:"ABC"};

test("a missing registration widens only the affected, substitutable feed search", () => {
  const offer = new RejectedRelease("missing-transfer",stalled.key,stalled.infoHash);
  const history = new CandidateHistory([{offer,action:"next"}]);
  const eligible = (row:typeof stalled) => !history.excludes(row.key,row.infoHash);
  expect(history.recovering).toBe(true);
  expect(searchSources({kind:"feed",offers:[stalled]},history,eligible)).toEqual([{kind:"search"}]);
  expect(searchSources({kind:"feed",offers:[backup]},history,eligible)).toEqual([{kind:"feed",offers:[backup]}]);
  expect(searchSources({kind:"feed-only",offers:[stalled]},history,eligible)).toEqual([{kind:"feed-only",offers:[]}]);
  expect(searchSources({kind:"fixed",offer:stalled},history,eligible)).toEqual([{kind:"fixed",offers:[stalled]}]);
});

test("only a complete unfiltered first search may use fresh acquisition decisions", async () => {
  using db = openDatabase(":memory:");
  const history = new CandidateHistory([]);
  const policy = sourcePolicy(new BooksRepo(db),history,()=>{});
  const fresh = (position:number,complete:boolean,rows = [backup]) =>
    policy.review(rows,{position,complete},async ({offers},allowed) => {
      expect(offers).toEqual([backup]);
      return allowed;
    });
  expect(await fresh(0,true)).toBe(true);
  expect(await fresh(0,false)).toBe(false);
  expect(await fresh(1,true)).toBe(false);
  history.exclude([stalled.key]);
  expect(await fresh(0,true,[stalled,backup])).toBe(false);
});

test("a replacement review cannot add the stalled transfer back through discovery", async () => {
  using db = openDatabase(":memory:");
  const policy = sourcePolicy(new BooksRepo(db),new CandidateHistory([]),()=>{});
  const saved:string[] = [];
  const found = await probeReplacement({
    allowed:true,position:0,current:[sourceMember(stalled)],remaining:[],
    members:(offer:typeof backup) => [sourceMember(offer)],eligible:policy.eligible,
    async search(distinct,first) {
      expect(first).toBe(1);
      return policy.review([backup],{position:0,complete:true,distinct},async (pool,allowed) => {
        expect(allowed).toBe(false);
        pool.discovered([alias]);
        expect(() => pool.resolve({offer:alias,review:"invented"})).toThrow("unknown release");
        return {choices:[alias,backup],retain(rows:typeof backup[]) { saved.push(...rows.map(row => row.key)); }};
      });
    },
  });
  expect(found).toBe(true);
  expect(saved).toEqual(["backup"]);
});

test("item indexes refer to the screened batch and cannot restore an excluded part", async () => {
  const rows = [alias,backup].map(({key,infoHash}) => ({
    release:{id:key,externalId:key,provider:"fixture"},
    transfer:{id:key,clientId:"fixture",nativeId:infoHash},
  }));
  const rank = (index:number) => rankOffers({workId:"work",action:"initial",items:[]},{
    rank(_,offers) {
      expect(offers.map(row => row.id)).toEqual(["backup"]);
      return [[index]];
    },
  },{discover:async () => rows},new CandidateHistory([]),1,part => part.hash?.toLowerCase() !== "abc");
  expect(await rank(0)).toEqual([{parts:[rows[1]]}]);
  await expect(rank(1)).rejects.toThrow("unknown index");
});
