import { expect, test } from "bun:test";
import type { Defect } from "@podible/engine/values/engine";
import { drive, initial, isPublish, type Offer } from "../fixtures/lifecycle-driver";

test("a confirmed defect permits equal quality, never a blocked or unverified source", () => {
  const state = initial();
  const copy: Offer = { id: "copy", contributions: [{ item: "item" }] };
  const first = drive(state, [{ ...copy, id: "original" }]);
  const before = { ...state, versions: first.ready, files: first.s.files,
    inspections: first.s.inspections, transfers: first.s.transfers };
  const defect: Defect = { item: "item", version: first.ready[0]!.id, id: "d", problem: "wrong-content",
    evidence: { kind: "check", inspection: "original" } };
  const run = (defects: Defect[], offer = copy) => drive({ ...before, defects }, [offer], "retry");
  expect(run([]).adds).toEqual([]);
  expect(run([defect]).actions.filter(isPublish).map(a => a.bindings[0].file)).toEqual(["copy"]);
  expect(run([{ ...defect, source: { release: "copy", identity: "bad" } }]).adds).toEqual([]);
  const unverified = run([defect], { ...copy, observed: [{ item: "unrelated" }] });
  expect(unverified.adds).toEqual(["copy"]);
  expect(unverified.ready).toEqual(first.ready);
  expect(unverified.actions.some(isPublish)).toBe(false);
  const alternate = { ...copy, id: "repair" };
  const arrived = drive(unverified.s, [alternate], "another-source", "arrival");
  expect(arrived.adds).toEqual(["repair"]);
  const recovered = drive(arrived.s, [alternate], "check-transfer");
  expect(recovered.actions.filter(isPublish).map(a => a.bindings[0].file)).toEqual(["repair"]);
});
