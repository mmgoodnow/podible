import { forSourcePolicy } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { CandidateHistory, searchSources, replacementAvailable } from "@podible/engine/choices";
import { RejectedRelease } from "@podible/engine/acquisition";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { rankOffers } from "../../src/worker/ordered-selection";
import { sourceMember, sourcePolicy } from "../../src/worker/selection";
import { discoverReleases } from "../../src/worker/provider-step";

const stalled = {key:"original",infoHash:"abc",url:"https://fixture.test/current"};
const backup = {key:"backup",infoHash:"def",url:"https://fixture.test/next"};
const alias = {...backup,key:"alias",infoHash:"ABC"};

test("a partial replacement page returns its cooldown without suspending the attached download",async () => {
  const found = await replacementAvailable({
    allowed:true,position:0,current:[sourceMember(stalled)],remaining:[],
    members:(row:typeof backup) => [sourceMember(row)],eligible:() => false,
    async search() {
      const {selections:choices,retryInMs} = await discoverReleases({
        deferProvider:() => { throw Error("must not suspend"); },
      },{
        probe:true,
        search:async () => ({offers:[backup]}),
        async review({offers},complete) {
          expect(complete).toBe(false);
          return {selections:offers,deferred:[{provider:"other",retryAt:new Date(0).toISOString()}]};
        },
      });
      return {choices,retryInMs,retain:() => { throw Error("must not retain"); }};
    },
  });
  expect(found).toEqual({retryInMs:1000});
});

test("a new page retains its own screened choices, never the old page's evidence",async () => {
  const saved:string[] = [];
  expect(await replacementAvailable({
    allowed:true,position:1,current:[sourceMember(stalled)],remaining:[alias],
    members:row => [sourceMember(row)],eligible:() => true,
    retain:() => { throw Error("wrong page"); },
    async search(_,first) {
      expect(first).toBe(2);
      return {choices:[alias,backup],retain:rows => saved.push(...rows.map(row => row.key))};
    },
  })).toBe(true);
  expect(saved).toEqual(["backup"]);
});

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
  const policy = sourcePolicy(forSourcePolicy(testStores(db)),history,()=>{});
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
  const policy = sourcePolicy(forSourcePolicy(testStores(db)),new CandidateHistory([]),()=>{});
  const saved:string[] = [];
  const found = await replacementAvailable({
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
    sources:{listings:offers=>offers.map(row=>row.id)},
    rank(_,offers,evidence) {
      expect(evidence).toEqual(["backup"]);
      expect(offers.map(row => row.id)).toEqual(["backup"]);
      return [[index]];
    },
  },rows,new CandidateHistory([]),1,part => part.hash?.toLowerCase() !== "abc");
  expect(rank(0)).toEqual([{parts:[rows[1]]}]);
  expect(()=>rank(1)).toThrow("unknown index");
});
