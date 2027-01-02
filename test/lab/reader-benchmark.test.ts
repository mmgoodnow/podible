import { expect, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import { capture, type HistoricalCase } from "./capture-reader-cases";
import { decisions, seriesChecks } from "./book-decisions";
import { benchmark, pairs, partition, scoreDecisions } from "./reader-benchmark";
import { replay, context } from "./reader-replay";
import { parseName, validateMatches } from "./public-reader-trial";

test("local capture strips paths and private fields and never treats a blocked release as an import", () => {
  using db=new Database(":memory:");
  db.exec(`
    CREATE TABLE books(id,title,author);
    CREATE TABLE book_offers(id,book_id,media_type,title,url);
    CREATE TABLE assets(id,book_id,source_release_id);
    CREATE TABLE asset_file_keys(id,asset_id,source_path,start);
    CREATE TABLE movie_shadow_cases(input_json);
    CREATE TABLE tv_shadow_cases(input_json);
    INSERT INTO books VALUES(1,'Orchard','J Lane');
    INSERT INTO book_offers VALUES(2,1,'audio','Orchard by J Lane [English / MP3]','https://private.invalid/admin'),
      (3,1,'ebook','https://private.invalid/book','private');
    INSERT INTO assets VALUES(4,1,2),(5,1,3);
    INSERT INTO asset_file_keys VALUES(6,4,'/private/Orchard.mp3',0),(7,5,'/private/Orchard.epub',0);
  `);
  for (const outcome of ["blocked","imported","imported"]) {
    const observation={movie:{title:"Other",year:1994},radarr:{outcome},
      releaseTitle:outcome==="blocked"?"blocked":"Other 1994 1080p",account:"private"};
    db.query("INSERT INTO movie_shadow_cases VALUES(?)").run(JSON.stringify({observation,
      files:[{name:"C:\\private\\Other.mkv",path:"private",device:42}]}));
  }
  const episode={key:"private-key",numbering:[{scheme:"tvdb:aired",season:1,episode:2,absolute:2}]};
  db.query("INSERT INTO tv_shadow_cases VALUES(?)").run(JSON.stringify({
    entry:{title:"Garden",episodes:[episode],posterUrl:"private"},
    observation:{sonarr:{outcome:"imported"},releaseTitle:"Garden - 02",episodeKeys:[episode.key]},
    files:[{name:"Garden S01E02.mkv"}],
  }));
  db.exec("PRAGMA query_only=ON");
  const snapshot=capture(db);
  expect(snapshot.cases).toHaveLength(3);
  expect(snapshot.cases[0]).toMatchObject({files:["Orchard.mp3"],release:"Orchard by J Lane [English / MP3]"});
  expect(snapshot.cases[1].files).toEqual(["Other.mkv"]);
  expect(snapshot.cases[2]).toMatchObject({items:["S01E02"],episodes:[{id:"S01E02",absolute:[2]}]});
  expect(snapshot.skipped.duplicate).toBe(1);
  expect(JSON.stringify(snapshot)).not.toMatch(/private|blocked|https?:|account|device|posterUrl/i);
});

test("offline replay checks the real download decision and withholds conflicting files without external requests", () => {
  using network=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network"));
  const first:HistoricalCase = {format:"ebook",title:"Orchard",author:"J Lane",source:"library",
    items:["work"],release:"Orchard by J Lane [English / EPUB]",files:["Orchard.epub"]};
  const another={...first,title:"Orchard Life",release:"Orchard Life by J Lane [English / EPUB]",files:["Orchard Life.epub"]};
  const [pair]=pairs([first,another]);
  expect(replay(pair.input).selected).toBe(pair.linked);
  const bad={...first,files:["Orchard Life.epub"]};
  const run=replay(pairs([bad])[0].input);
  expect(run.selected).toBeUndefined();
  expect(run.inspections).toBe(1);
  expect(partition("ORCHARD!")).toBe(partition(first.title));
  const split=partition(first.title);
  const reserve=Array.from({length:32},(_,i)=>({...first,title:"Another "+i})).find(c=>partition(c.title)!==split)!;
  const report=benchmark([first,reserve],split,2);
  expect(report.total).toMatchObject({cases:1,contrasts:0,choseLinked:1,inspections:1});
  expect(report.modelCalls).toBe(0);
  expect(report.estimatedUsd).toBe(0);
  expect(network).not.toHaveBeenCalled();
});

test("public alias hints cannot override listing rejection or discard part numbers", () => {
  const catalog=context({title:"The Grove",author:"Lane",format:"audiobook",items:["work"]});
  const path="TheGrove-64kb-Part2_librivox.m4b";
  expect(parseName(path)).toEqual({alias:"TheGrove",path:"TheGrove Part 2.m4b"});
  expect(parseName("/private/"+path)).toBeUndefined();
  const run=replay({catalog,format:"audiobook",releases:[{title:"Another by Lane",files:[path]}]},
    file=>parseName(file.path));
  expect(run.inspections).toBe(0);
  expect(run.selected).toBeUndefined();
  expect(run.files.get("0")?.bundles[0]?.coverage).toMatchObject({kind:"parts",parts:[{position:2}]});
  const mapping={alias:0,work:-1};
  expect(validateMatches({matches:[mapping]},1,2).get(0)).toBe(-1);
  for (const matches of [[],[mapping,mapping],[{alias:1,work:0}],[{alias:0,work:2}],[{alias:0,work:0,path:"x"}]])
    expect(()=>validateMatches({matches},1,2)).toThrow();
});

test("refining a whole listing requires one consistent gap-free set and preserves an unstated end", () => {
  const format="audiobook", catalog=context({title:"The Amber Grove",author:"J Lane",format,items:["work"]});
  const trial=(files:string[], title="The Amber Grove by J Lane")=>replay({format,catalog,releases:[{title,files}]});
  const one="AmberGrovePart1.m4b", two="AmberGrovePart2.m4b";
  const open=trial([two,one]);
  expect(open.selected).toBe("0");
  expect(open.files.get("0")?.bundles.map(b=>b.coverage)).toMatchObject([2,1].map(position=>({
    kind:"parts", end:{kind:"open"}, parts:[{position}]})));
  expect(trial(["The Amber Grove Part 1 of 2.m4b","The Amber Grove Part 2 of 2.m4b"]).selected).toBe("0");
  for (const files of [[one],[two],[one,one],[one,"AmberGrovePart3.m4b"],[one,"The Amber Grove Part 2 of 3.m4b"],
    [one,"The Amber Grove Part 2 GraphicAudio.m4b"],[one,"AmberGrovePart2.mp3"],[one,"AmberGroveReturnsPart2.m4b"],
    [one,two,"Other Book Part 3.m4b"],[one,"The Amber Grove by Another Author Part 2.m4b"]]) {
    expect(trial(files).selected,files.join(", ")).toBeUndefined();
  }
  expect(trial([one,two],"The Amber Grove Part 3").selected).toBeUndefined();
});

test("ebook profile skips named unsupported formats before a snatch and checks ISBN suffixes",()=>{
  const format="ebook";
  const catalog=context({title:"The Amber Grove",author:"J Lane",format,items:["work"]});
  const trial=(label:string,file="The Amber Grove by J Lane_9780306406157.epub")=>
    replay({catalog,format,releases:[{title:"The Amber Grove by J Lane "+label,files:[file]}]});
  for (const label of ["[ENG / AZW3]","[AZW3 / MOBI]","MOBI",".azw","[DJVU]"]) {
    const result=trial(label);
    expect([result.inspections,result.selected],label).toEqual([0,undefined]);
  }
  for (const label of ["[ENG / EPUB]","[AZW3 / EPUB]",""]) {
    const result=trial(label);
    expect([result.inspections,result.selected],label).toEqual([1,"0"]);
  }
  for (const file of ["The Amber Grove by J Lane_9780306406158.epub","The Amber Grove 2_9780306406157.pdf",
    "The Amber Grove by Another Writer_9780306406157.epub","The Amber Grove.azw3"])
    expect(trial("",file).selected,file).toBeUndefined();
});

test("full cast production and bracketed audiobook tracks keep the work and writing credit",()=>{
  const format="audiobook";
  const catalog=context({title:"The Amber Grove",author:"J Lane",format,items:["work"]});
  const title="The Amber Grove by J Lane [ENG / MP3]";
  const select=(files:string[],label=title)=>replay({catalog,format,releases:[{title:label,files}]}).selected;
  const tracks=(...names:string[])=>names.map(name=>"J Lane - The Amber Grove (Unabridged)/"+name+".mp3");
  expect(select(["The Amber Grove Full Cast Production.m4b"],"The Amber Grove by J Lane [ENG / M4B]")).toBe("0");
  expect(select(["The Amber Grove Returns Full Cast Production.m4b"])).toBeUndefined();
  const good=tracks("[02] Audible Outro","[00] Audible Intro","[01] Chapter One");
  expect(select([...good,"folder.jpg"])).toBe("0");
  expect(select(good.map(path=>path.replace("J Lane","Other Author")))).toBeUndefined();
  for (const invalid of ["[01] Duplicate","[03] Gap","02 - Other","[02] Book Two"])
    expect(select(tracks("[00] Intro","[01] Chapter One",invalid)),invalid).toBeUndefined();
});

test("a matching book listing cannot authorize a sequel, conflicting credit or incomplete chapter set", () => {
  const format = "audiobook";
  const catalog = context({title:"The Amber Grove", author:"J Lane", format, items:["work"]});
  const title = "The Amber Grove by J Lane [English / M4B]";
  const choose = (...files:string[]) => replay({catalog, format, releases:[{ title, files }]}).selected;
  expect(choose("AmberGrove10-19.m4b","AmberGrove00-09.m4b")).toBe("0");
  for (const files of [
    ["The Amber Grove Returns.m4b"], ["Other Writer - The Amber Grove.m4b"],
    ["AmberGroveII_librivox.m4b"], ["AmberGrove10-19.m4b","AmberGrove01-08.m4b"],
    ["AmberGrove01-10.m4b","AmberGrove10-19.m4b"], ["AmberGrove10-19.m4b","AmberGroveReturns00-09.m4b"],
  ]) expect(choose(...files), files.join(", ")).toBeUndefined();
});

test("only unresolved shortlisted spellings need one batch after deterministic alternatives",()=>{
  using network=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network"));
  const format="audiobook";
  const catalog=context({title:"The Amber Tree in the Grove",author:"J Lane",format,items:["work"]});
  const release=(name:string)=>({title:"The Amber Tree in the Grove by J Lane",files:[name+".m4b"]});
  const abbreviations=[release("AmberTreeGrove"),release("AmberTreeInGrove")];
  const input={format,catalog,releases:abbreviations};
  const before=replay(input);
  expect([before.selected,before.inspections,before.modelCalls]).toEqual([undefined,2,0]);
  const withHelp=replay(input,undefined,spellings=>{
    expect(spellings).toEqual(["AmberTreeGrove","AmberTreeInGrove"]);
    return [1];
  });
  expect([withHelp.selected,withHelp.inspections,withHelp.modelCalls]).toEqual(["1",2,1]);
  const all=replay(input,undefined,()=>[0,1]);
  expect(all.selected).toBe("0");
  const clean=release("The Amber Tree in the Grove");
  const fallback=replay({...input,releases:[...abbreviations,clean]},undefined,()=>{throw Error("Unneeded call")});
  expect([fallback.selected,fallback.modelCalls]).toEqual(["2",0]);
  for (const bad of ["AmberGroveReturns","AmberGrove2","The Amber Tree in the Grove by Another Writer"]) {
    const run=replay({...input,releases:[release(bad)]},undefined,()=>[0]);
    expect([run.selected,run.modelCalls]).toEqual([undefined,0]);
  }
  expect(network).not.toHaveBeenCalled();
});

test("even an always-yes model cannot turn a shared word or a franchise into a different book",()=>{
  const format="audiobook";
  for (const [title,name] of [
    ["Dune Messiah","Dune"],["Children of Dune","Dune"],["God Emperor of Dune","Dune"],
    ["Foundation and Empire","Foundation"],["Second Foundation","Foundation"],
    ["The Second Jungle Book","JungleBook"],["Pride and Prejudice and Zombies","PrideAndPrejudice"],
    ["Dracula's Guest","Dracula"],["Frankenstein Unbound","Frankenstein"],["A Clockwork Orange","Clockwork"],
    ["The Prince and the Pauper","Prince"],["The Lost World","Lost"],
    ["The Secret of the Old Clock","TheSecret"],["Red Rising","RedRisingGuide"],
    ["The Jungle Book","JungleBookReturns"],["The Time Machine","TimeMachineII"],["The War of the Worlds","TheTimeMachine"],
  ]) {
    const catalog=context({title,format,items:["work"]});
    const r=replay({format,catalog,releases:[{title,files:[name+".m4b"]}]},undefined,()=>[0]);
    expect([r.inspections,r.modelCalls,r.selected],title).toEqual([1,0,undefined]);
  }
});

test("count both missed good releases and wrong picks, including a model that always agrees",()=>{
  const before={cases:20,available:10,correctPicks:7,missed:3,wrongPicks:0,correctAbstentions:10,recall:.7,precision:1};
  expect(scoreDecisions(decisions)).toMatchObject({...before,calls:0});
  expect(scoreDecisions(decisions,()=>[])).toMatchObject({...before,calls:5});
  // Two genuine near misses can fool a model that always agrees. Keep them
  // in the score even if all easy, deterministic negatives remain safe.
  const yes=scoreDecisions(decisions,questions=>questions.map((_,i)=>i));
  expect(yes).toMatchObject({rescued:3,lost:0,calls:5,callsDespiteGoodChoice:0,correctPicks:10,missed:0,recall:1});
  expect(yes.wrongPicks).toBeLessThanOrEqual(2);
  // Rejecting every proposed series would also hide two real misses.
  const series=scoreDecisions(seriesChecks,()=>[]);
  expect(series).toMatchObject({available:2,missed:2,correctAbstentions:2,calls:4});
  const alternate=decisions.find(d=>d.input.releases.length===2)!;
  const wrong=scoreDecisions([{...alternate,acceptable:["0"]}]);
  expect(wrong).toMatchObject({correctPicks:0,wrongPicks:1,missed:1,precision:0,recall:0});
});

test("review ambiguous listings in one batch and never override an explicit conflict",()=>{
  const format="audiobook", title="The Amber Grove";
  const catalog=context({title,author:"J Lane",format,items:["work"]});
  const offer=(extra:string,path=title)=>({title:title+extra+" by J Lane",files:[path+".m4b"]});
  const releases=[offer(": Following the Old Trails"),offer(": Deep in the Forest")];
  const r=replay({format,catalog,releases},undefined,(phrases,aliases)=>{
    expect(phrases).toEqual(["Following the Old Trails","Deep in the Forest"]);
    expect(aliases.map(a=>a.role)).toEqual(["subtitle","subtitle"]);
    return [1];
  });
  expect([r.modelCalls,r.inspections,r.selected]).toEqual([1,1,"1"]);
  for (const release of [offer(" Returns: Deep in the Forest"),offer(": A Guide to the Forest"),
    offer(": Part 2 of the Journey"),offer(": Secrets of the Coast by Other Writer"),
  ]) {
    const run=replay({format,catalog,releases:[release]},undefined,()=>[0]);
    expect([run.modelCalls,run.inspections,run.selected],release.title).toEqual([0,0,undefined]);
  }
  const mixed=replay({format,catalog,releases:[offer("","The Amber Grove Hidden Valleys, Book 2"),releases[0]]},
    undefined,(phrases,aliases)=>{
      expect(phrases).toEqual(["Hidden Valleys","Following the Old Trails"]);
      expect(aliases.map(a=>a.role)).toEqual(["series","subtitle"]);
      return [0];
    });
  expect([mixed.modelCalls,mixed.inspections,mixed.selected]).toEqual([1,1,"0"]);
});

test("ebook packaging revisions do not change an edition or erase the end of a work name",()=>{
  const format="ebook", title="The Amber Grove";
  const catalog=context({title,author:"J Lane",format,items:["work"]});
  const trial=(file:string)=>replay({format,catalog,releases:[{title:title+" Edition 2 by J Lane",files:[file+".epub"]}]});
  expect(trial(title+" Edition 2 (v1.2)").selected).toBe("0");
  for(const file of [title+" Edition 3 (v1.2)",title+" (v1.2) Returns",title+" (v2)",title+" 2 (v1.2)"])
    expect(trial(file).selected,file).toBeUndefined();
});

test("use credited folders for ordered chapters and validate every subtitle and part number",()=>{
  const format="audiobook", title="The Secrets of Glass Harbor", author="Nora Vale";
  const catalog=context({title,author,format,items:["work"]});
  const trial=(files:string[],label=title)=>replay({format,catalog,releases:[{title:label+" by "+author,files}]});
  const tracks=Array.from({length:32},(_,i)=>String(i).padStart(2,"0")+" - Chapter "+i+".mp3");
  const paths=tracks.map(t=>title+" by "+author+"/"+t).reverse();
  const flat=trial(paths);
  expect(flat.selected).toBe("0");
  const coverage=flat.files.get("0")!.bundles[0].coverage;
  expect(coverage.kind==="whole" && coverage.content.map(m=>m.index)).toEqual(tracks.map((_,i)=>31-i));
  for (const files of [tracks,paths.filter((_,i)=>i!==12),[paths[0],...paths],
    paths.map(t=>t.replace(author,"Other Writer")),paths.map(t=>t.replace("Chapter 5.","Narrated by Someone."))])
    expect(trial(files).selected).toBeUndefined();
  const subtitle="A History of Tides",label=title+": "+subtitle;
  const files=[45,54,51].flatMap((count,i)=>Array.from({length:count},(_,j)=>
    author+" - "+label+" (Unabridged)/Part "+(i+1)+"/"+subtitle+" Part "+(i+1)+" - "+String(j+1).padStart(2,"0")+".mp3")).reverse();
  const nested=trial(files,label);
  expect(nested.selected).toBe("0");
  expect(nested.files.get("0")!.bundles.map(b=>b.coverage.kind==="parts" && b.coverage.parts[0].content.length)).toEqual([45,54,51]);
  for (const changed of [files.filter((_,i)=>i!==50),files.filter(f=>!f.includes("/Part 2/")),
      files.map((f,i)=>i?f:f.replace("/Part 3/","/Part 2/")),files.map((f,i)=>i?f:f.replace("/A History","/Other"))])
    expect(trial(changed,label).selected).toBeUndefined();
});
