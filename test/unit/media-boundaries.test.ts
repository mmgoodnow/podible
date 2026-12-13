import { expect, test } from "bun:test";
import path from "node:path";

const src = path.resolve(import.meta.dir, "../../src");

test("only the journal adapter knows Reflow storage tables", async () => {
  const readers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\bworkflow_(runs|steps|events|signals)\b/.test(source)) readers.push(file);
  }
  expect(readers).toEqual(["worker/job-journal.ts"]);
});
