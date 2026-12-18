import { expect, test } from "bun:test";
import { replacementAvailable } from "@podible/engine/choices";

const current = [{key:"disc-1",hash:"AAA"},{key:"disc-2",hash:"BBB"}];
const request = {
  allowed:true,position:0,current,remaining:["A","AB"],
  members:(name:string) => [{key:name}],eligible:()=>true,
};

test("a later complete group wins without a split or a new search",async () => {
  let saved:string[] = [];
  expect(await replacementAvailable({...request,
    search:async () => { throw Error("Unexpected lookup"); },
    coverage:{missing:["A","B"],covers:async (name,item:string) => name.includes(item),
      separately:async () => { throw Error("Unexpected split"); }},
    retain:rows => { saved = rows; },
  })).toBe(true);
  expect(saved).toEqual(["AB","A"]);
  expect(request.remaining).toEqual(["A","AB"]);
});

test("no stalled part can be its own replacement under another name",async () => {
  const overlapping = {...request,members:(name:string) => [{key:name},{key:"alias",hash:"bbb"}]};
  expect(await replacementAvailable(overlapping)).toBe(false);
  expect(await replacementAvailable({...overlapping,search:async () => ({choices:[],retryInMs:5000})}))
    .toEqual({retryInMs:5000});
});

test("every missing item needs a separate source if no whole group covers it",async () => {
  const coverage = {missing:["A","B","C"],covers:async (name:string,item:string) => name.includes(item)};
  expect(await replacementAvailable({...request,coverage})).toBe(false);
  expect(await replacementAvailable({...request,coverage:{...coverage,separately:async item=>item!=="C"}})).toBe(false);
  expect(await replacementAvailable({...request,coverage:{...coverage,separately:async ()=>true}})).toBe(true);
});

test("fixed choices and exhausted budgets do not probe or move the cursor",async () => {
  for (const policy of [{allowed:false},{position:2},{end:1}]) {
    expect(await replacementAvailable({...request,...policy,
      eligible:()=>{throw Error("Unexpected probe");},
      retain:()=>{throw Error("Unexpected write");},
    })).toBe(false);
  }
});
