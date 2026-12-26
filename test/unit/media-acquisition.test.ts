import { expect, test } from "bun:test";
import { acceptCandidate, admitItem, candidateRejection, fileClaims, resolveReleaseIndexes } from "@podible/engine/rules";
import { bookAutomaticUpgradeAllowed, bookManualSelectionKey } from "../../src/library/quality-intent";
import { rankedGroups } from "@podible/engine/choices";
import { assignPart, completeParts, ownsPart, readPartSnapshot, resumeParts, submitParts } from "@podible/engine/parts";

test("a group cannot resume a gap or substitute another transfer", () => {
  const writer = {id:1,state:"live" as const,outstanding:true};
  const first = {writer:writer.id,offer:"one",release:"one",transfer:"A"};
  const empty = {writer:null,offer:"two",release:null,transfer:null};
  const choice = {owner:1,slots:[first,empty]};
  const observed = {offer:"one",source:{writer,release:"one",transfer:"A"}};
  const tail = {offer:"two"};
  const proof = [observed,tail];
  const authority = {writer:1,through:0};
  expect(resumeParts(choice,proof,authority)?.writers).toEqual([writer]);
  expect(resumeParts(choice,proof,{writer:1,through:1})).toBeUndefined();
  expect(resumeParts(choice,proof,{writer:3,through:0})).toBeUndefined();
  expect(resumeParts(choice,[{...observed,source:{...observed.source,transfer:"B"}},tail],authority)).toBeUndefined();
  expect(resumeParts({owner:1,slots:[empty,first]},[tail,observed],authority)).toBeUndefined();
  const second = {...first,offer:"two",release:"two",transfer:"B"};
  const full = [observed,{offer:"two",source:{writer,release:"two",transfer:"B"}}];
  const resume = {writer:1,through:1};
  const complete = {owner:1,slots:[first,second]};
  expect(resumeParts(complete,full,resume)?.assigned).toBe(2);
  const mixed = {owner:1,slots:[first,{...second,writer:2}]};
  expect(resumeParts(mixed,[observed,{offer:"two",source:{writer:{...writer,id:2},release:"two",transfer:"B"}}],resume)).toBeUndefined();
  expect(ownsPart(complete,0,first)).toBe(true);
  expect(ownsPart(complete,0,{...first,transfer:"B"})).toBe(false);
  expect(ownsPart(mixed,0,first)).toBe(false);
  expect(resumeParts({owner:1,slots:[first,{...second,transfer:"A"}]},
    [observed,{offer:"two",source:{writer,release:"two",transfer:"A"}}],resume)).toBeUndefined();
});

test("publication rejects mixed writers and swapped transfers even with matching file origins", () => {
  const slots = ["a","b"].map(offer => ({offer,writer:1,release:offer,transfer:"transfer:"+offer}));
  const outputs = slots.map(slot => ({...slot,nativeId:slot.offer,files:[slot.offer]}));
  const origins = outputs.map(output => ({...output,file:output.offer,clientId:"client"}));
  const choice = {owner:1,slots};
  expect(completeParts(choice,outputs,origins)).toBe(true);
  const mixed = [outputs[0]!,{...outputs[1]!,writer:2}];
  expect(completeParts({owner:1,slots:mixed},mixed,origins)).toBe(false);
  const swapped = outputs.map((output,i) => ({...output,transfer:slots[1-i]!.transfer}));
  expect(completeParts(choice,swapped,origins.map((origin,i) => ({...origin,transfer:swapped[i]!.transfer})))).toBe(false);
});

test("a group spends one position and a duplicate cannot shrink it into a partial choice", () => {
  const choices = [["a","b"],["b","c"],["d"],["e"]];
  const identities = (group:string[]) => group.map(key => ({key,transfer:key.toLowerCase()}));
  expect(rankedGroups(choices,identities,1)).toEqual([["a","b"],["d"]]);
  expect(() => rankedGroups([["a","A"]],identities)).toThrow("ambiguous");
  expect(() => rankedGroups([[]],identities)).toThrow("Empty");
});

test("an interrupted choice must settle the pinned part before submitting more", async () => {
  const submitted: string[] = [];
  const group = {
    parts:["finished","uncertain","later"],prefix:["finished"],
    reservation:{
      read:() => ({owner:1,slots:[
        {writer:1,offer:"finished",release:"finished",transfer:"first"},
        ...["uncertain","later"].map(offer => ({offer,writer:null,release:null,transfer:null})),
      ]}),
      receipt:(release:string) => ({writer:1,release,transfer:"first"}),
    },
    submit:async (part:string) => { submitted.push(part); return "rejected"; },
    rejected:(result:string) => result === "rejected",
  };
  const dispatch = await submitParts(group);
  expect(dispatch.results).toEqual(["finished","rejected"]);
  expect(dispatch.assertAssigned).toThrow("Cannot acknowledge a rejected choice");
  await expect(submitParts({...group,reservation:undefined})).rejects.toThrow("Invalid registration position");
  await expect(submitParts({...group,prefix:["a","b","c","d"]})).rejects.toThrow("Invalid registration position");
  expect(submitted).toEqual(["uncertain"]);
});

test("only the owner can advance one slot of the same choice", () => {
  const empty = {owner:1,slots:["a","b"].map(offer => ({offer,writer:null,release:null,transfer:null}))};
  const first = {writer:1,offer:"a",release:"a",transfer:"first"};
  const last = {writer:1,offer:"b",release:"b",transfer:"second"};
  expect(assignPart(empty,1,last)).toBeUndefined();
  const start = assignPart(empty,0,first)!;
  expect(start).toEqual({action:"assign",choice:{owner:1,slots:[first,empty.slots[1]]}});
  expect(assignPart(start.choice,0,first)?.action).toBe("keep");
  expect(assignPart(start.choice,0,{...first,transfer:"other"})).toBeUndefined();
  expect(assignPart(start.choice,1,{...last,writer:2})).toBeUndefined();
  expect(assignPart(start.choice,1,{...last,transfer:first.transfer})).toBeUndefined();
  expect(assignPart(start.choice,1,last)?.action).toBe("assign");
  expect(assignPart(empty,0,{...first,writer:2})).toBeUndefined();
  expect(assignPart(start.choice,0,{...first,writer:4})).toBeUndefined();
});

test("a correct last receipt cannot hide a changed earlier transfer", async () => {
  const prefix = ["a","b"].map(offer => ({writer:1,offer,release:offer,transfer:"transfer:"+offer}));
  const slots = [{...prefix[0]!,transfer:"different"},prefix[1]!];
  let sent = false;
  await expect(submitParts({
    parts:["a","b"],prefix,
    reservation:{read:() => ({owner:1,slots}),receipt:(_,result) => result},
    async submit() { sent = true; return prefix[0]!; },
    rejected:() => false,
  })).rejects.toThrow("Ordered choice changed");
  expect(sent).toBe(false);
});

test("dispatch cannot acknowledge a changed prefix", async () => {
  const slots = ["a","b"].map(offer => ({
    writer:1,offer,release:offer,transfer:"transfer:"+offer,
  }));
  const read = () => ({owner:1,slots:[{...slots[0]!}, sent ? slots[1]! : {writer:null,offer:"b",release:null,transfer:null}]});
  let sent = false;
  const receipt = {...slots[1]!};
  await expect(submitParts({
    parts:["a","b"],prefix:[true],reservation:{read,receipt:part => part==="a" ? slots[0]! : receipt},
    async submit() {
      sent = true;
      // Another internally consistent reservation is not this writer's prefix.
      slots[0]!.transfer = "transfer:other";
      return true;
    },
    rejected:() => false,
  })).rejects.toThrow("Ordered choice changed");
});

test.each(["missing","wrong writer","wrong release","wrong transfer"])("dispatch stops at a %s acknowledgement", async failure => {
  const first = {writer:1,offer:"a",release:"A",transfer:"first"};
  const slots = ["a","b"].map(offer => ({offer,writer:null,release:null,transfer:null}));
  let sent = 0;
  const read = () => ({owner:1,slots:sent && failure !== "missing" ? [first,slots[1]!] : slots});
  const receipt = () => ({writer:failure === "wrong writer" ? 3 : 1,release:failure === "wrong release" ? "B" : "A",
    transfer:failure === "wrong transfer" ? "other" : "first"});
  await expect(submitParts({
    parts:["a","b"],reservation:{read,receipt},
    async submit() { sent++; return true; },
    rejected:() => false,
  })).rejects.toThrow("Ordered choice changed");
  expect(sent).toBe(1);
});

test("a group read never combines parts from different snapshots", async () => {
  const rows = [{complete:true},{complete:false}];
  const read = (values:typeof rows) => readPartSnapshot([0,1],async () => values,() => {});
  expect(await read(rows)).toEqual(rows);
  await expect(read([rows[0]!])).rejects.toThrow("Incomplete registration snapshot");
});


test("compare the former feed admission rules across presence, demand and manual choice", () => {
  const bits = [false, true];
  for (const requested of bits) for (const evicted of bits) for (const available of bits) {
    for (const media of ["tv", "movie"]) {
      const item = { media, id: 1 };
      const admitted = admitItem({ item, evicted,
        claims: requested ? [{ source: "direct", requestId: 1, userId: 2, createdAt: "2026-01-01" }] : [],
      }, { available, allowReplacement: () => media === "movie" });
      const previous = requested && !evicted && (media === "movie" || !available);
      expect(!!admitted).toBe(previous);
      if (admitted) expect(admitted.item).toEqual(item);
    }
  }
  for (const media of ["audio", "ebook"] as const) for (const manual of bits)
    for (const canReview of bits) for (const imported of bits) {
      const settings = { getJsonState: (key: string) => manual && key === bookManualSelectionKey(1, media) ? 1 : null };
      expect(bookAutomaticUpgradeAllowed(settings, 1, media)).toBe(!manual);
      expect(bookAutomaticUpgradeAllowed(settings, 1, media === "audio" ? "ebook" : "audio")).toBe(true);
      const admitted = admitItem({ item: { media, id: 1 }, evicted: false,
        claims: [{ source: "library", userId: null, createdAt: "2026-01-01" }],
      }, { available: imported, allowReplacement: () => canReview && bookAutomaticUpgradeAllowed(settings, 1, media) });
      expect(!!admitted).toBe(!imported || (canReview && !manual));
    }
});

test("incomplete release evidence may justify inspection but never activation", () => {
  for (const eligibility of ["eligible", "ineligible", "needs-verification"] as const)
    for (const improves of [false, true]) for (const blocked of [false, true]) {
      const facts = { eligibility, blocked, improvesOrRepairs: () => improves };
      expect(acceptCandidate("release", facts)).toBe(!blocked && eligibility !== "ineligible" &&
        (eligibility !== "eligible" || improves));
      expect(acceptCandidate("imported", facts)).toBe(!blocked && eligibility === "eligible" && improves);
    }
});

test("known downgrades never justify a transfer; uncertainty cannot authorize replacement", () => {
  for (const improvement of ["better","equal","worse","unknown"] as const) {
    const uncertain = { eligibility:"needs-verification" as const,improvement };
    expect(candidateRejection("release",true,uncertain) === null).toBe(["better","unknown"].includes(improvement));
    expect(candidateRejection("imported",true,uncertain)).not.toBeNull();
    expect(candidateRejection("imported",true,{ eligibility:"eligible",improvement }) === null).toBe(improvement === "better");
    expect(candidateRejection("imported",false,{ eligibility:"eligible",improvement })).toBeNull();
    expect(candidateRejection("release",false,{ eligibility:"ineligible",improvement })).toBe("unsupported");
  }
});

test("a follow-up search can add a release, but a decision cannot invent or reuse indexes", () => {
  const offers = [{ id: 5 }];
  expect(() => resolveReleaseIndexes(offers, [1])).toThrow("unknown");
  offers.push({ id: 7 });
  const claimed = new Set<number>();
  expect(resolveReleaseIndexes(offers, [1], claimed)[0]).toBe(offers[1]);
  expect(() => resolveReleaseIndexes(offers, [1], claimed)).toThrow("unique");
  expect(() => resolveReleaseIndexes(offers, [-1])).toThrow("unknown");
  expect(() => resolveReleaseIndexes(offers, [0.5])).toThrow("unknown");
});

test("one file can fill two episodes, one book can span files, but neither can claim another item", () => {
  const episode = { media: "tv", id: 1 }, second = { media: "tv", id: 2 };
  const audio = { media: "audio", id: 1 };
  const files = [{ index: 1 }, { index: 2 }];
  const claim = fileClaims([episode, second], files, file => file.index);
  expect(() => claim(1, [audio])).toThrow("item");
  expect(() => claim(1, [episode, episode])).toThrow("item");
  expect(claim(1, [episode, second])).toBe(files[0]);
  expect(() => claim(2, [second])).toThrow("item");
  const parts = fileClaims([audio], files, file => file.index, { multipart: true });
  expect(parts(2, [audio])).toBe(files[1]);
  expect(() => parts(2, [audio])).toThrow("file");
  expect(() => parts(1, [{ media: "ebook", id: 1 }])).toThrow("item");
  expect(parts(1, [audio])).toBe(files[0]);
});

test("ambiguous input identities fail before the first file can be claimed", () => {
  const item = { media: "movie", id: 1 };
  expect(() => fileClaims([item], [1, 1], index => index)).toThrow("duplicate file");
  expect(() => fileClaims([item, item], [1], index => index)).toThrow("duplicate item");
});
