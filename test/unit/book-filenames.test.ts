import { expect, test } from "bun:test";
import { expandStem } from "../../packages/engine-readers/book-filenames";

test("compact files restore catalog word boundaries and retain part, credit and encoding labels", () => {
  const expand = (f:string) => expandStem(f, ["The Amber Grove"], ["Jane Smith"]);
  expect(expand("AmberGrove Part 2.m4b")).toBe("The Amber Grove Part 2.m4b");
  expect(expand("AmberGrovePart2.m4b")).toBe("The Amber Grove Part2.m4b");
  expect(expand("AmberGrove-64kb-Part1_librivox.m4b")).toBe("The Amber Grove-64kb-Part1_librivox.m4b");
  expect(expand("AmberGrove - Narrated by Alex Lee.m4b")).toBe("The Amber Grove - Narrated by Alex Lee.m4b");
  expect(expand("AmberGroveSmith_librivox.m4b")).toBe("The Amber Grove_librivox.m4b");
  expect(expand("AmberGrove_1402 Part 2_librivox.m4b")).toBe("The Amber Grove Part 2_librivox.m4b");
  expect(expand("AmberGrove_1402.poem_librivox.m4b")).toBe("The Amber Grove_librivox.m4b");
  expect(expand("AmberGrove_bt_1402_librivox.m4b")).toBe("The Amber Grove_librivox.m4b");
  expect(expandStem("LettersAndStoriesPart1.m4b", ["Letters & Stories"], [])).toBe("Letters & Stories Part1.m4b");
  expect(expand("AmberGrove_1402.m4b")).toBe("The Amber Grove_1402.m4b");
  expect(expand("AmberGrove_GraphicAudio.m4b")).toBe("The Amber Grove_GraphicAudio.m4b");
});

test("filenames require an unambiguous spelling and cannot erase contrary work or version evidence", () => {
  const expand = (f:string) => expandStem(f, ["The Amber Grove"], ["Jane Smith"]);
  for (const raw of ["AmberGroveBrown_librivox.m4b","AmberGrove2_librivox.m4b","AmberGroveReturnsPart1.m4b",
    "AmberGrove_II_1402_librivox.m4b","AmberGrove_de_1402_librivox.m4b","AmberGrove_1413_librivox.m4b",
    "AmberGrove_ga_1402_librivox.m4b","Grove_librivox.m4b","AmberPart2.m4b","AmberGroveSmith.m4b"])
    expect(expand(raw), raw).toBe(raw);
  expect(expandStem("AmberGrove.m4b", ["The Amber Grove","Amber Grove"], [])).toBe("AmberGrove.m4b");
  expect(expandStem("LettersStories.m4b", ["Letters & Stories"], [])).toBe("LettersStories.m4b");
  const version = (f:string) => expandStem(f, ["Amber Grove (Version 2)"], []);
  expect(version("AmberGroveVer2_librivox.m4b")).toBe("Amber Grove (Version 2)_librivox.m4b");
  for (const raw of ["AmberGroveVer3_librivox.m4b","AmberGrove_librivox.m4b","AmberGrove2_librivox.m4b"])
    expect(version(raw), raw).toBe(raw);
});

test("archive abbreviations can omit internal connectors but cannot drop or reorder title words", () => {
  const expand = (f:string) => expandStem(f, ["Stories from the Amber Grove"], []);
  expect(expand("StoriesAmberGrove_part1_librivox.m4b")).toBe("Stories from the Amber Grove_part1_librivox.m4b");
  for (const raw of ["StoriesAmberGrove.m4b","StoriesGrove_librivox.m4b","GroveAmberStories_librivox.m4b",
    "StoriesAmberGroveReturns_librivox.m4b","StoriesAmberGrove2_librivox.m4b"])
    expect(expand(raw),raw).toBe(raw);
});

test("a shortened archive title needs its full release and cannot omit edition or series numbers", () => {
  const file = "AmberValley_librivox.m4b";
  const name = "Amber Valley: A History of the Coast";
  expect(expandStem(file,[name],[],name)).toBe(name+"_librivox.m4b");
  expect(expandStem(file,[name],[])).toBe(file);
  expect(expandStem(file,[name],[],"Amber Valley: Another Story")).toBe(file);
  for (const suffix of ["Volume II", "Revised Edition", "Part 2", "An Abridged History", "The Trilogy"])
    expect(expandStem(file,["Amber Valley: "+suffix],[],"Amber Valley: "+suffix)).toBe(file);
});
