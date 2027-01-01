import { expect, test } from "bun:test";
import type { FileEntry, Some } from "../../packages/engine/values/evidence";
import { context } from "../lab/reader-replay";
import { audiobook } from "../../packages/engine-readers/books";
import { parts, sequenceFiles } from "../../packages/engine-readers/book-parts";

const member = (path: string, index: number): FileEntry => ({ index, path, bytes: 1234, tracks: [], properties: [] });
const members = (first: string, ...rest: string[]): Some<FileEntry> =>
  [member(first, 41), ...rest.map((path,i) => member(path,i+7))];

test("chapter ranges provide one ordered member per file without changing their paths or inferring a final part", () => {
  const raw = members("Moss_Valley_15-26_librivox.m4b", "Moss_Valley_00-07_librivox.m4b", "Moss_Valley_08-14_librivox.m4b");
  const before = JSON.stringify(raw);
  const order = sequenceFiles(raw);
  expect(order).toEqual(new Map([
    [7,"Moss_Valley Part 1_librivox.m4b"], [8,"Moss_Valley Part 2_librivox.m4b"], [41,"Moss_Valley Part 3_librivox.m4b"],
  ]));
  expect(JSON.stringify(raw)).toBe(before);
  expect(parts("Moss_Valley Part 3_librivox.m4b")).toEqual({positions:[3]});
  expect(sequenceFiles(members("MossValley01-13.m4b", "MossValley14-28.m4b")))
    .toEqual(new Map([[41,"MossValley Part 1.m4b"],[7,"MossValley Part 2.m4b"]]));
});

test("chapter counters, splits and leading track numbers must independently support the same order", () => {
  for (const [a,b,c] of [
    ["Moss Valley Chapter 1","Moss Valley Chapter 2","Moss Valley Chapter 3"],
    ["Moss Valley - 000","Moss Valley - 001","Moss Valley - 002"],
    ["Moss Valley 01a","Moss Valley 01b","Moss Valley 02a"],
    ["Moss Valley Part 1, Chapter 01","Moss Valley Part 1, Chapter 02","Moss Valley Part 2, Chapter 01"],
    ["01 - Moss Valley - Part 1 - Ch01","02 - Moss Valley - Part 2 - Ch02","03 - Moss Valley - Epilogue"],
  ]) {
    expect(sequenceFiles(members(c+".mp3",a+".mp3",b+".mp3")),a).toEqual(new Map([
      [7,"Moss Valley Part 1.mp3"], [8,"Moss Valley Part 2.mp3"], [41,"Moss Valley Part 3.mp3"],
    ]));
  }
});

test("missing or conflicting chapters cannot turn a partial or mixed recording into one book", () => {
  for (const [first,...rest] of [
    ["Work 01-09","Work 11-20"], ["Work 01-09","Work 09-20"], ["Work 01-09","Work 10-08"],
    ["Work 02-09","Work 10-19"], ["Work 00-09","Work 00-09"], ["Work 01-09","Work Returns 10-20"],
    ["A/Work 01-09","B/Work 10-20"], ["Work 01-09","Work 10-20","Another Book"],
    ["Work Chapter 1","Work Chapter 3"], ["Work Chapter 1","Work Chapter 1"],
    ["Work Part 1, Chapter 01","Work Part 3, Chapter 01"], ["Work Part 2, Chapter 01","Work Part 2, Chapter 02"],
    ["Work Part 1, Chapter 01","Work Part 1, Chapter 02"], ["Work 01a","Work 01c"], ["Work 01","Work 02"],
    ["01 - Work - Part 1 - Ch01","02 - Work - Part 2 - Ch03"], ["Work - 001","Work - 003","Work - 004"],
  ]) {
    expect(sequenceFiles(members(first+".mp3",...rest.map(s=>s+".mp3"))),first).toBe("inconsistent-parts");
  }
  expect(sequenceFiles(members("Work 01-04.m4b","Work 05-09.mp3"))).toBe("inconsistent-parts");
});

test("explicit release parts and isolated or unnamed files keep their own evidence", () => {
  for (const files of [
    members("Work Part 1.mp3","Work Part 2.mp3"), members("Work 01 of 02.mp3","Work 02 of 02.mp3"),
    members("Work Part 1 of 2.m4b","Work Part 2 of 2.m4b"), members("Work 01-09.m4b"),
    members("01.mp3","02.mp3","03.mp3"), members("Work 1998.m4b","Work 2010.m4b"),
  ]) expect(sequenceFiles(files)).toEqual(new Map());
  expect(parts("Work Pt. II of III")).toEqual({positions:[2],total:3});
  expect(parts("Work Part 03 of 02")).toBe("inconsistent-parts");
  expect(parts("Work d03 of 08.mp3")).toEqual({positions:[3],total:8});
  expect(parts("Work Disc 3 of 2.mp3")).toBe("inconsistent-parts");
  expect(parts("Work D3.mp3")).toBeUndefined();
});

test("the registered book reader binds a whole release to ordered files and cites their unmodified names", () => {
  const {reader,readerVersion,schema}=audiobook;
  const format="audiobook";
  const catalog=context({title:"Moss Valley",author:"A Green",items:["work"],format});
  const files=members("MossValley10-24.m4b","MossValley01-09.m4b","MossValley.sample.m4b");
  for (const stage of ["declared","observed"] as const) {
    const key={kind:"files" as const, release:"offer",stage,work:"work",catalog:"1",revision:"1",reader:readerVersion,schema,format};
    const read=(files:Some<FileEntry>)=>reader.readFiles({catalog,files,key,title:"Moss Valley",neighbors:[]});
    const result=read(files);
    expect(result.bundles).toHaveLength(1);
    const bundle=result.bundles[0];
    expect(bundle.coverage).toEqual({kind:"whole",content:[{index:7,role:"primary"},{index:41,role:"primary"}]});
    for (const file of files.slice(0,2)) {
      expect(bundle.cites).toContainEqual({kind:"text",span:{text:{in:"path",index:file.index},start:0,end:file.path.length}});
    }
    expect(read(members("MossValley01-09.m4b","MossValley11-24.m4b")).bundles).toEqual([]);
    expect(read(members("MossValley01-09.m4b","MossValleyReturns10-24.m4b")).bundles).toEqual([]);
    expect(read(members("Moss Valley Part 2/MossValley01-09.m4b","Moss Valley Part 2/MossValley10-24.m4b")).bundles).toEqual([]);
    const mixed = read([{...files[0],properties:[["language","en"]]},{...files[1],properties:[["language","fr"]]}]);
    expect(mixed.bundles).toEqual([]);
    expect(mixed.conflicts[0]).toMatchObject({reason:"inconsistent-parts", indices:[7,41]});
  }
});
