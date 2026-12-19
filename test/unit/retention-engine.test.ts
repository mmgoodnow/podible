import { expect, test } from "bun:test";
import { evict } from "@podible/engine/eviction";
import { auditDeletion, auditProposal, auditPressurePage } from "@podible/engine/retention";
import { beginRetirementPass, MINIMUM_SEED_SECONDS, type RetirementGroup } from "@podible/engine/retirement";

test("withdrawal checks the first registration's high water again after reading the last", async () => {
  let floor = 0, withdrawn = false;
  const group: RetirementGroup = {
    createdAt: new Date(0).toISOString(), withdrawn: false,
    deferred() { throw Error("unexpected deferral"); },
    inventory: () => ({
      transaction: effect => effect(),
      withdraw() { withdrawn = true; },
      finish() { throw Error("not withdrawn"); },
      members: ["first","last"].map(nativeId => ({
        clientId:"client", nativeId, busy: () => false, retired: () => false,
        seedFloor: () => nativeId === "first" ? floor : 0,
        async observe() {
          if (nativeId === "last") floor = MINIMUM_SEED_SECONDS + 1;
          return {registration:"a".repeat(64),trackers:"b".repeat(64),announcedAt:[1],seedSeconds:MINIMUM_SEED_SECONDS};
        },
        async run() { throw Error("not withdrawn"); },
      })),
    }),
  };
  await beginRetirementPass([], () => MINIMUM_SEED_SECONDS * 1000, [() => [group]]);
  expect(floor).toBeGreaterThan(MINIMUM_SEED_SECONDS);
  expect(withdrawn).toBeFalse();
});

test("replay, duplicates and busy registrations do not spend the new admission budget", async () => {
  const calls: string[] = [];
  const row = (nativeId: string) => ({
    clientId:"client", nativeId, busy: () => nativeId === "busy",
    async run() { calls.push(nativeId); return {status:"retired" as const}; },
  });
  await beginRetirementPass([row("replay")], Date.now,
    [() => ["replay","busy","first","second"].map(row)], {limit:1, available: () => true});
  expect(calls).toEqual(["replay","first"]);
});

test("lost pressure lease stops inspection without advancing the page", async () => {
  const calls: number[] = [];
  await expect(auditPressurePage([1,2], () => {
    if (calls.length) throw Error("lost lease");
  }, async id => { calls.push(id); return undefined; }, () => calls.push(3))).rejects.toThrow("lost lease");
  expect(calls).toEqual([1]);
});

test("a settled supersession only verifies restored objects and repairs their views", async () => {
  const calls: string[] = [];
  const forbidden = () => { throw Error("settled removal must not execute"); };
  const status = await evict({
    files:[{id:"a"},{id:"b"}], safety:{kind:"exclusive"},
    journal:{
      finished:true, result:{outcome:"superseded",present:["a"],absent:["b"]},
      measureBefore:forbidden, restored:forbidden,
      async loadProof(file) { calls.push("proof:"+file.id); },
      async verifyRestored(file) { calls.push("verify:"+file.id); },
      async reconcile() { calls.push("repair"); },
    },
    storage:{prepare:forbidden, location:forbidden, stage:forbidden, verifyStaged:forbidden,
      remove:forbidden, restore:forbidden},
    assertCurrent:forbidden, supersedingRevision:forbidden, retireView:forbidden,
    revalidate:forbidden, finish:forbidden, supersede:forbidden,
  });
  expect(status).toBe("superseded");
  expect(calls).toEqual(["proof:a","verify:a","repair"]);
});

test("ranking evidence never changes the retained intent or authorizes deletion", () => {
  const input = {
    resource:{desiredPresence:"present",actualPresence:"present"},
    claims:{activeAcquisitions:0,publishing:false,libraryWriter:false},
    files:[{fileId:"device:inode",ownership:"verified-owned",references:"verified-unshared",verifiedReclaimableBytes:512}],
    watchState:"watched",seeding:{kind:"verified-not-applicable"},
  } as const;
  const usage = {history:[{playCount:1,lastViewedAt:"2020-01-01"}],lastDownload:"2020-01-01",now:Date.parse("2020-02-01")};
  expect(auditProposal(input,usage).eligible).toBeTrue();
  const untrusted = {...input,proposal:usage};
  expect(auditDeletion(untrusted).blockers.map(row=>row.code)).toEqual(["desired-present"]);
});
