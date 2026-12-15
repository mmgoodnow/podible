import { expect, test } from "bun:test";
import { beginRetirementPass, MINIMUM_SEED_SECONDS, retireRecord } from "@podible/engine/retirement";
import { removalPhases, removalTransition } from "@podible/lifecycle/registration";

test("retirement needs a dispatch before confirmation and never reopens a terminal receipt", () => {
  expect(removalTransition(null,"retired")).toBe(false);
  expect(removalTransition("planned","retired")).toBe(false);
  expect(removalTransition("dispatching","retired")).toBe(true);
  expect(removalTransition("uncertain","retired")).toBe(true);
  expect(removalTransition("uncertain","aborted")).toBe(false);
  for (const next of removalPhases) {
    expect(removalTransition("retired",next)).toBe(false);
    expect(removalTransition("aborted",next)).toBe(false);
  }
});

test("pending removal has priority even if rediscovered; a different client is independent", async () => {
  const calls:string[] = [];
  const row = (name:string) => ({
    clientId:"alpha",nativeId:"same",busy:() => false,
    async run() { calls.push(name); return name !== "pending"; },
  });
  const now = 10;
  const pass = await beginRetirementPass([row("pending"),row("replay")],() => now);
  await pass.consider(row("new"));
  await pass.consider({...row("other client"),clientId:"beta"});
  await pass.consider({...row("busy"),nativeId:"busy",busy:() => true});
  expect(pass.deadline).toBe(now+3_600_000);
  await pass.consider({...row("grace"),nativeId:"later",due:now+100});
  expect(pass.deadline).toBe(now+100);
  expect(calls).toEqual(["pending","other client"]);
});

test("confirmed absence can only settle a previous dispatch", async () => {
  let finished = 0;
  const absent = {active(){},record:null,finish() { finished++; }};
  expect(await retireRecord({...absent,dispatchedBefore:false})).toEqual({status:"defer"});
  expect(finished).toBe(0);
  expect(await retireRecord({...absent,dispatchedBefore:true})).toEqual({status:"retired"});
  expect(finished).toBe(1);
});

test.each(["unknown","not claimed","unverified","lost lease","regressed","repeated","expired"] as const)(
  "a client reply cannot complete an unsafe retirement: %s", async fault => {
    const observed = {registration:"a".repeat(64),trackers:"b".repeat(64),announcedAt:[300],seedSeconds:MINIMUM_SEED_SECONDS};
    let active = true, sent = 0, finished = 0;
    let send = () => {};
    const run = retireRecord({
      active() { if (!active) throw new Error("Lease lost"); },
      dispatchedBefore:false,
      record:{
        observed,obligation:"minimum",seedFloor:()=>0,
        claim:authorize => fault === "unverified" || (fault !== "not claimed" &&
          !!authorize(fault === "regressed" ? {...observed,seedSeconds:MINIMUM_SEED_SECONDS+1} : null)),
        async remove(authorize) {
          send = () => { if (authorize(observed)) sent++; };
          if (fault !== "expired") send();
          if (fault === "repeated") send();
        },
        async confirmAbsent() {
          if (fault === "lost lease") active = false;
          if (fault === "unknown") throw new Error("Client unavailable");
          return true;
        },
      },
      finish() { finished++; },
    });
    if (fault === "lost lease" || fault === "unknown") await expect(run).rejects.toThrow();
    else expect((await run).status).toBe(["expired","repeated"].includes(fault) ? "interrupted" : "defer");
    if (fault === "expired") expect(send).toThrow("Expired");
    expect(sent).toBe(["repeated","unknown","lost lease"].includes(fault) ? 1 : 0);
    expect(finished).toBe(0);
  });
