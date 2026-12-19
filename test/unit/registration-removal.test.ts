import { expect, test } from "bun:test";
import { beginRetirementPass, executeRetirement, MINIMUM_SEED_SECONDS, type RemovalProof,
  type RetirementPhase } from "@podible/engine/retirement";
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
    async run() { calls.push(name); return {status:name === "pending" ? "pending" as const : "retired" as const}; },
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

type Intent = {phase:RetirementPhase; removalProof:RemovalProof};

test("confirmed absence can only settle a previous dispatch", async () => {
  const writes:RetirementPhase[] = [];
  for (const phase of [null,"planned","dispatching","uncertain"] as const) {
    const result = await executeRetirement<{phase:RetirementPhase}>({
      prior:phase && {phase},active(){},
      async observe() { return {kind:"absent"}; },
      advance(_,next) { writes.push(next); return {phase:next}; },
    });
    expect(result.status).toBe(!phase || phase === "planned" ? "blocked" : "retired");
    if (!phase || phase === "planned") expect(writes).toEqual([]);
  }
  expect(writes).toEqual(["retired","retired"]);
});

test.each(["unknown","not claimed","unverified","lost lease","regressed","repeated","expired",
  "replacement","stale receipt","revoked","still present","replay revoked","replay floor"] as const)(
  "a client reply cannot complete an unsafe retirement: %s", async fault => {
    const observed = {registration:"a".repeat(64),trackers:"b".repeat(64),announcedAt:[300],seedSeconds:MINIMUM_SEED_SECONDS+1};
    let active = true, eligible = true, sent = 0, confirmed = 0;
    const writes:RetirementPhase[] = [];
    let send = () => {};
    const run = executeRetirement<Intent>({
      active() { if (!active) throw new Error("Lease lost"); },
      prior:fault.startsWith("replay") ? {phase:"uncertain",removalProof:observed} : null,
      advance(intent,phase,_,proof) {
        writes.push(phase);
        const removalProof = fault === "stale receipt" ? {...observed,seedSeconds:observed.seedSeconds+1}
          : proof ?? intent.removalProof;
        return {phase,removalProof};
      },
      async observe() {
        return {
          kind:"present",observed,obligation:"minimum",
          seedFloor:()=>fault === "replay floor" && writes.length ? observed.seedSeconds+1 : 0,
          plan:proof => fault === "not claimed" ? null : {phase:"planned",removalProof:proof},
          eligible:() => eligible,
          async remove(_,authorize) {
            eligible = fault !== "revoked" && fault !== "replay revoked";
            const fresh = fault === "replacement" ? {...observed,registration:"c".repeat(64)}
              : fault === "regressed" ? {...observed,seedSeconds:MINIMUM_SEED_SECONDS}
              : fault === "unverified" ? null : observed;
            send = () => { if (authorize(fresh)) sent++; };
            if (fault !== "expired") send();
            if (fault === "repeated") send();
          },
          async confirmAbsent() {
            confirmed++;
            if (fault === "lost lease") active = false;
            if (fault === "unknown") throw new Error("Client unavailable");
            return fault !== "still present";
          },
        };
      },
    });
    const confirm = ["unknown","lost lease","still present"].includes(fault);
    if (fault === "lost lease" || fault === "unknown")
      await expect(run).rejects.toThrow(fault === "unknown" ? "Client unavailable" : "Lease lost");
    else if (fault === "expired" || fault === "repeated") {
      expect(await run).toMatchObject({status:"pending",intent:{phase:"uncertain"},
        interruption:{status:"interrupted",authorized:fault === "repeated"}});
      if (fault === "expired") expect(send).toThrow("Expired");
    } else if (fault === "still present" || fault.startsWith("replay"))
      expect(await run).toMatchObject({status:"pending",intent:{phase:"uncertain"}});
    else expect((await run).status).toBe(fault === "not claimed" ? "blocked" : "aborted");
    expect(sent).toBe(confirm || fault === "repeated" ? 1 : 0);
    expect(confirmed).toBe(confirm ? 1 : 0);
    expect(writes.filter(phase => phase === "dispatching")).toHaveLength(fault === "not claimed" ? 0 : 1+sent);
    expect(writes).not.toContain("retired");
  });
