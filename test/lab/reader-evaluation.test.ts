import { expect, test } from "bun:test";
import { assessReaders } from "./reader-evaluation";

test("the offline reader corpus preserves exact interpretations and abstains on unsafe matches", () => {
  const { totals, errors } = assessReaders();
  const count = (suffix: string) => Object.entries(totals).filter(([stage]) => stage.endsWith(suffix))
    .reduce((sum, [, row]) => sum + row.matches + row.withheld + row.falsePositive + row.missed, 0);
  expect(count("listings")).toBe(45);
  expect(count("files")).toBe(38);
  expect(errors).toEqual([]);
});
