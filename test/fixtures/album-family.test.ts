import { expect, test } from "bun:test";
import { albumPolicy, orderedAlbumPolicy, tracks, workId, type Disc } from "./album-family";

const [opening, encore] = tracks;
const scope = {
  workId, action:"initial" as const,
  items:[...tracks].reverse().map(track=>({...track,wanted:true,active:null,files:[]})),
};
const offers = ["continuous","a","z"].map(id=>({id,provider:"catalog",externalId:"opaque-"+id}));
const first = {workId,pressing:"live",edition:"original",number:1,total:2};
const second = {...first,number:2};
const discs = [
  {...second,releaseId:"a"},
  {...first,releaseId:"z"},
  {...first,releaseId:"continuous",pressing:"radio",total:1},
];
const files = ["x","y"].map(id=>({id,path:id,sizeBytes:42}));
const tags = [{...first,fileId:"y"},{...second,fileId:"x"}];

test("disc metadata orders the choice and assigns files independently of provider, file and scope order", () => {
  expect(scope.items.map(item=>orderedAlbumPolicy.position(item.id))).toEqual([1,0]);
  for (const policy of [albumPolicy,orderedAlbumPolicy]) {
    expect(policy.rank(scope,offers,{mirror:"",discs})).toEqual([[2,1],[0]]);
    expect(policy.rank(scope,[...offers].reverse(),{mirror:"",discs})).toEqual([[0,1],[2]]);
    expect(policy.coverage(scope,files,{cues:2,tags:[...tags].reverse()})).toEqual([
      {itemId:encore!.id,fileIds:["x"]},{itemId:opening!.id,fileIds:["y"]},
    ]);
    expect(policy.coverage(scope,files,{cues:1,tags})).toEqual([{itemId:opening!.id,fileIds:["y"]}]);
  }
});

test("no partial, mixed or duplicated pressing can be ranked or assigned", () => {
  expect(albumPolicy.rank(scope,[offers[2]!],{mirror:"",discs})).toEqual([]);
  expect(albumPolicy.coverage(scope,files,{cues:2,tags:tags.slice(0,1)})).toEqual([]);
  for (const mismatch of [{number:1},{total:3},{edition:"remaster"},{workId:"another"},{pressing:"other"}]) {
    const bad = {...second,...mismatch};
    expect(albumPolicy.rank(scope,offers,{mirror:"",discs:[{...bad,releaseId:"a"},...discs.slice(1)]})).toEqual([[0]]);
    expect(albumPolicy.coverage(scope,files,{cues:2,tags:[tags[0]!,{...bad,fileId:"x"}]})).toEqual([]);
  }
  expect(albumPolicy.coverage(scope,files,{cues:2,tags:[tags[0]!,{...second,fileId:"y"}]})).toEqual([]);
});

test("a complete but swapped or substituted pressing fails imported assessment", () => {
  const choice = [offers[2]!,offers[1]!];
  const assess = (tag?:Disc) => albumPolicy.assess(scope.items[0]!,choice,
    {phase:"imported",files:[files[0]!]},{current:null,recording:null,discs,tag}).eligibility;
  expect(assess(second)).toBe("eligible");
  expect(assess(first)).toBe("ineligible");
  expect(assess({...second,pressing:"bootleg"})).toBe("ineligible");
  expect(assess()).toBe("ineligible");
});

test("continuous recordings share one file only across the available cues", () => {
  const single = [files[0]!];
  expect(albumPolicy.coverage(scope,single,{cues:2})).toEqual(scope.items.map(item=>({itemId:item.id,fileIds:["x"]})));
  expect(albumPolicy.coverage(scope,single,{cues:1})).toEqual([{itemId:opening!.id,fileIds:["x"]}]);
  expect(albumPolicy.rank(scope,[{...offers[0]!,externalId:"original"}],{mirror:""})).toEqual([[0]]);
});
