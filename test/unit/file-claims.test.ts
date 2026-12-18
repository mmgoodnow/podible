import { expect, test } from "bun:test";
import { fileClaims } from "@podible/engine/rules";
const items: string[] = ["a","b"];
const make = (multipart=true) => fileClaims(items, [0,1,2], id => id, { multipart });
const row = (itemId:string,...fileIds:number[]) => ({itemId,fileIds});
test("opposite multipart orders share files and exclude unused sources", () => {
  const claim = make();
  expect(claim.complete([row("b",1,0),row("a",0,1)])).toEqual([
    {itemId:"b",files:[1,0]}, {itemId:"a",files:[0,1]},
  ]);
  expect(claim.sources([{id:"first",files:[0,1]}, {id:"second",files:[2]}])).toEqual({
    sources:[{id:"first",fileIds:[0,1]}, {id:"second",fileIds:[]}],unused:{id:"second",fileIds:[]},
  });
});
test("invalid item-first plans fail closed", () => {
  const partial = make(false);
  partial(0, ["a"]);
  expect(() => partial.complete([row("b",1)])).toThrow();
  for (const invalid of [row("a",1),row("other",1),row("b"),row("b",3),row("b",1,1)])
    expect(() => make().complete([row("a",0),invalid])).toThrow();
  expect(() => make().complete([row("a",0)])).toThrow();
  expect(() => make(false).complete([row("a",0,1),row("b",0)])).toThrow();
});
