import { expect, test } from "bun:test";
import { CandidateHistory, candidatePolicy, discover, inventory, rankReviewed, searchSources, replacementAvailable } from "@podible/engine/choices";
import { nextProviderDelay } from "@podible/application/providers";
import { RejectedRelease } from "@podible/engine/rejections";

function sourceMember(row: {key:string; infoHash:string; url:string}) {
  return {key:row.key,hash:row.infoHash,url:row.url};
}

const stalled = {key:"original",infoHash:"abc",url:"https://fixture.test/current"};
const backup = {key:"backup",infoHash:"def",url:"https://fixture.test/next"};
const alias = {...backup,key:"alias",infoHash:"ABC"};

test("a partial replacement page returns its cooldown without suspending the attached download",async () => {
  const found = await replacementAvailable({
    allowed:true,position:0,current:[sourceMember(stalled)],remaining:[],
    members:(row:typeof backup) => [sourceMember(row)],eligible:() => false,
    async search() {
      return discover({
        search: async () => ({ offers: [backup], deferred: [{retryAt:6000}, {retryAt:14000}] }),
        review: async ({ offers, deferred }) => ({
          picked: true,
          result: {choices:offers, retryInMs:nextProviderDelay(deferred,5000)!, retain:() => { throw Error("must not retain"); }},
        }),
        wait: async () => { throw Error("must not suspend"); },
      });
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

test("an incomplete search must retry missing sources before a negative decision", async () => {
  const waits:number[] = [];
  const rows = await discover({
    search:async wave => wave ? {offers:[backup]} : {offers:[stalled],deferred:["slow"]},
    review:async batch => ({picked:batch.offers.includes(backup),result:batch.offers}),
    async wait(failures, wave) {
      expect(failures).toEqual(["slow"]);
      waits.push(wave);
    },
  });
  expect(waits).toEqual([0]);
  expect(rows).toEqual([backup]);
});

test("a replacement review cannot add the stalled transfer back through discovery", async () => {
  const policy = candidatePolicy(new CandidateHistory([]), () => false);
  const saved:string[] = [];
  const found = await replacementAvailable({
    allowed:true,position:0,current:[sourceMember(stalled)],remaining:[],
    members:(offer:typeof backup) => [sourceMember(offer)],eligible:policy.eligible,
    async search(distinct,first) {
      expect(first).toBe(1);
      const pool = inventory([backup], row => policy.eligible(row) && distinct(sourceMember(row)));
      pool.discovered([alias]);
      expect(() => pool.resolve({offer:alias,review:"invented"})).toThrow("unknown release");
      return {choices:[alias,backup],retain(rows:typeof backup[]) { saved.push(...rows.map(row => row.key)); }};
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
  const history = new CandidateHistory([]);
  history.exclude([], ["abc"]);
  const selected = rows.filter(r => !history.excludes(r.release.id, r.transfer.nativeId));
  const rank = (index:number) => rankReviewed(selected, selected.map(row => [row.release]), offers => {
    expect(offers.map(row => row.id)).toEqual(["backup"]);
    return [[index]];
  });
  expect(rank(0)).toEqual([rows[1]]);
  expect(()=>rank(1)).toThrow("unreviewed release group");
});

test("stalled packs split distinct groups of only still missing requested episodes", () => {
  const history = new CandidateHistory([{ offer: new RejectedRelease("stalled", "pack", "hash"), action: "next" }]);
  const missing = new Set([1, 2, 3, 4, 5]);
  expect(history.splitAfterStall("splittable", [], missing)).toBeUndefined();
  expect(history.splitAfterStall("splittable", [1, 2], missing)?.groups).toEqual([[1], [2]]);
  expect(history.splitAfterStall("splittable", [1, 2, 3, 4, 5], missing)?.groups).toEqual([[1, 2, 3], [4, 5]]);
  expect(history.splitAfterStall("splittable", [3, 4], new Set([1, 4]))).toBeUndefined();
  expect(history.splitAfterStall("splittable", [2, 3, 4, 5], new Set([1, 2, 4, 5]))?.groups).toEqual([[2, 4], [5]]);
});

test("replaying a rejected choice keeps its original decision and leaves the next search intact", () => {
  const release = new RejectedRelease("stalled","manual","ABC");
  const history = new CandidateHistory([{offer:release,action:"stop"}]);
  expect(history.record(release,"next",() => { throw Error("Overwrote the saved choice"); })).toBe("stop");
  expect(history.entries).toEqual([release]);
});

test("prior exclusions do not manufacture failures and only one independent split is allowed", () => {
  const history = new CandidateHistory([]);
  history.exclude(["prior"],["ABC"]);
  const items = ["first","second"];
  const missing = new Set(items);
  expect(history.excludes("alias","abc")).toBe(true);
  expect(history.downloadFailed("prior")).toBe(false);
  expect(history.splitAfterStall("splittable",items,missing)).toBeUndefined();
  const stall = new RejectedRelease("stalled","current","DEF");
  history.record(stall,"next");
  history.record(stall,"next");
  expect(history.excludedTransfers).toEqual(["abc","def"]);
  expect(history.downloadFailed("current")).toBe(true);
  expect(history.downloadFailed("prior")).toBe(false);
  for (const scope of ["fixed","already-split"] as const)
    expect(history.splitAfterStall(scope,items,missing)).toBeUndefined();
  expect(history.splitAfterStall("splittable",items,missing)).toEqual({
    stalled:[{key:"current",hash:"def"}],groups:[["first"],["second"]],
  });
  history.record(new RejectedRelease("capacity","alternate","GHI"),"next");
  expect(history.splitAfterStall("splittable",items,missing)).toBeUndefined();
});
