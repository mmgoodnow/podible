import { expect, spyOn, test } from "bun:test";
import * as driver from "../../src/worker/lifecycle/driver";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { currentEffects } from "../../src/runtime/execution-effects";
import { assertData } from "../../scripts/stage-0b/architecture/observations";
import { albumRegistration } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { inspector, methods } from "./application-worker-probe";
import { requestAcrossFamilies, scenario } from "./lifecycle-library";

async function integrations(hostile: boolean) {
  await using f = await fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const app = await scenario(f,"grants",true);
  await requestAcrossFamilies(app);
  const inspect = inspector(hostile);
  const seen = new Set<string>();
  const tick = operationDispatcher({...f.context,lifecycleReaders:[albumRegistration]});
  // All families now enter the same driver. Stop at the first decision so
  // we can inspect the real, leased capabilities before the first effect.
  using probe = spyOn(driver,"driveLifecycle").mockImplementation(async (turn, work) => {
    inspect(turn, methods("check","active","transaction"), "turn");
    inspect(work, methods("check","read","project","append","observe","interrupt","finish"), "acquisition");
    turn.check();
    work.check();
    const {state,input} = work.read();
    assertData(state);
    assertData(input);
    const id = state.guards.find(g => g.scope === "lease")!.id;
    expect(currentEffects()!.runId).toBe("acquisition:" + id);
    const reserved = f.db.query<{item:string},[string]>(
      "SELECT item_id AS item FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1 ORDER BY item_id"
    ).all(id).map(row => row.item);
    expect(reserved.length).toBeGreaterThan(0);
    expect(state.demands.map(d => d.item).sort()).toEqual(reserved);
    expect(state.catalog!.items.map(i => i.id).sort()).toEqual(reserved);
    seen.add(id);
    return {to:"waiting",stage:"run",deadline:Date.now()+60_000};
  });
  for (let n=0; n<5; n++) {
    expect(await tick()).toBe(true);
    expect(probe).toHaveBeenCalledTimes(n+1);
    if (hostile) {
      const [turn,work] = probe.mock.calls[n]!;
      expect(turn.check).toThrow();
      expect(work.check).toThrow();
      let entered = false;
      expect(() => turn.transaction(() => { entered = true; })).toThrow();
      expect(entered).toBe(false);
    }
  }
  expect(seen.size).toBe(5);
  expect([...seen].sort()).toEqual(app.sql("SELECT id FROM lifecycle_acquisitions ORDER BY id").flat().map(String));
  expect(offline).not.toHaveBeenCalled();
}

test("S2 workers share integration capabilities", () => integrations(false), 30_000);
test("S2 workers reject excess authority", () => integrations(true), 30_000);
