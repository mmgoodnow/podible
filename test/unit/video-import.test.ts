import { expect, test } from "bun:test";
import { validateTvImportPlan } from "@podible/tv/import";
import type { Defect } from "@podible/engine/values/engine";
import { drive, initial, isPublish, type Offer } from "../fixtures/lifecycle-driver";

const probe = { streams: [
  { codec_type: "video", codec_name: "h264", width: 1280, height: 720 },
  { codec_type: "audio", tags: { language: "eng" } },
] };
const facts = { identityVerified: true, source: "web" as const, cut: null, proper: false };
const files = [3, 8].map(index => ({ index, name: index + ".mkv", sizeBytes: 100, probe }));
const plan = { reason: "verified", files: files.map(({ index }) => ({
  fileIndex: index, episodeIds: [index], facts, reason: "matched",
})) };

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

test("a TV reading can be partial but cannot invent episodes or assign a file twice", () => {
  const episodes = files.map(({ index }) => ({ id: index, airDate: null, numbering: [] }));
  const validate = (rows: typeof plan.files) => validateTvImportPlan({ ...plan, files: rows }, files, episodes, { year: null, episodes });
  expect(validate(plan.files)).toEqual(plan);
  expect(validate(plan.files.slice(1)).files).toEqual(plan.files.slice(1));
  const first = plan.files[0]!;
  expect(validate([{ ...first, episodeIds: [3, 8] }]).files[0]!.episodeIds).toEqual([3, 8]);
  expect(() => validate([{ ...first, episodeIds: [3, 11] }])).toThrow("episode");
  expect(() => validate([first, first])).toThrow("duplicate file");
});
