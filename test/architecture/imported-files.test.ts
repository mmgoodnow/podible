import { expect, test } from "bun:test";
import { importedFiles } from "@podible/engine/item";
import { candidateRejection, type CandidateEvidence } from "@podible/engine/rules";

const items = ["a", "b", "c"].map(id => ({ id }));
const shared = { id: "7", path: "combined", sizeBytes: 20 };
const separate = { id: "3", path: "separate", sizeBytes: 10 };
const coverage = items.map(({ id }) => ({ itemId: id, files: [id === "c" ? separate : shared] }));
const valid = { eligibility: "eligible", improvement: "better" } as const;

test.each(["a", "b"])("denying %s excludes the entire shared file, not independent files", denied => {
  const input = {
    items, coverage,
    assess({ id }: { id: string }): CandidateEvidence {
      return id === denied ? { ...valid, eligibility: "ineligible" } : valid;
    },
  };
  expect(importedFiles({ ...input, mode: "independent" })).toEqual({ files: new Set(["3"]) });
  expect(importedFiles({ ...input, mode: "complete" })).toEqual({ rejection: "invalid-files" });
});

test("a complete group needs its exact roster; an independent import can cover a subset", () => {
  const input = { items, coverage: coverage.slice(0, 2), assess: () => valid };
  expect(importedFiles({ ...input, mode: "complete" })).toEqual({ rejection: "coverage" });
  expect(importedFiles({ ...input, mode: "independent" })).toEqual({ files: new Set(["7"]) });
  expect(() => importedFiles({ ...input, mode: "complete", coverage: [...input.coverage, coverage[0]!] }))
    .toThrow("Ambiguous");
});

test("an unverified import cannot pass even as the only candidate", () => {
  for (const mode of ["complete", "independent"] as const) {
    expect(importedFiles({
      mode, items: items.slice(2), coverage: coverage.slice(2),
      assess: () => ({ ...valid, eligibility: "needs-verification" }),
    })).toEqual({ rejection: "invalid-files" });
  }
});

test("complete imports assess each item's own ordered files and keep upgrade vetoes", () => {
  const seen: string[][] = [];
  const result = importedFiles({
    mode: "complete", items: items.slice(0, 2),
    coverage: [{ itemId: "b", files: [separate, shared] }, { itemId: "a", files: [shared, separate] }],
    assess({ id }, inspection) {
      seen.push([id, inspection.phase, ...inspection.files.map(file => file.id)]);
      return id === "a" ? valid : { ...valid, improvement: "equal" };
    },
    reject: facts => candidateRejection("imported", true, facts),
  });
  expect(seen).toEqual([["a", "imported", "7", "3"], ["b", "imported", "3", "7"]]);
  expect(result).toEqual({ rejection: "not-improved" });
});
