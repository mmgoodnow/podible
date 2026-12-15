import { expect, test } from "bun:test";
import { acceptCandidate, admitItem, candidateRejection, fileClaims, resolveReleaseIndexes } from "@podible/engine/rules";
import { bookDemand } from "../../src/worker/book-demand";
import { rankedGroups } from "@podible/engine/choices";
import { assignPart, observeParts, recoveryReservation, resumeParts, submitParts, type RecoveryOwner } from "@podible/engine/parts";

test.each(["inline","delegate"] as const)("a %s group cannot resume a gap or substitute another transfer", role => {
  const inline = role === "inline";
  const writer = {id:inline ? 1 : 2,state:"live" as const,outstanding:true};
  const first = {writer:writer.id,offer:"one",release:"one",transfer:"A",role};
  const empty = {writer:null,offer:"two",release:null,transfer:null,role:null};
  const choice = {owner:1,slots:[first,empty]};
  const observed = {offer:"one",source:{writer,release:"one",transfer:"A"}};
  const tail = {offer:"two"};
  const proof = [observed,tail];
  const authority = inline ? {writer:1,through:0} as const : {releasedOwner:1} as const;
  expect(resumeParts(choice,proof,authority)?.writers).toEqual([writer]);
  expect(resumeParts(choice,proof,inline ? {writer:1,through:1} : {releasedOwner:3})).toBeUndefined();
  expect(resumeParts(choice,proof,inline ? {writer:3,through:0} : {releasedOwner:null})).toBeUndefined();
  expect(resumeParts(choice,[{...observed,source:{...observed.source,transfer:"B"}},tail],authority)).toBeUndefined();
  expect(resumeParts({owner:1,slots:[empty,first]},[tail,observed],authority)).toBeUndefined();
  const sibling = {...writer,id:inline ? writer.id : 3};
  const second = {...first,offer:"two",release:"two",writer:sibling.id,transfer:"B"};
  const full = [observed,{offer:"two",source:{writer:sibling,release:"two",transfer:"B"}}];
  const resume = inline ? {writer:1,through:1} as const : {releasedOwner:null} as const;
  expect(resumeParts({owner:1,slots:[first,second]},full,resume)?.assigned).toBe(2);
  expect(resumeParts({owner:1,slots:[first,{...second,transfer:"A"}]},
    [observed,{offer:"two",source:{writer:sibling,release:"two",transfer:"A"}}],resume)).toBeUndefined();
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
    parts:["finished","uncertain","later"],start:1,
    submit:async (part:string) => { submitted.push(part); return "rejected"; },
    rejected:(result:string) => result === "rejected",
  };
  const dispatch = await submitParts(group);
  expect(dispatch.results).toEqual(["rejected"]);
  expect(dispatch.assertAssigned).toThrow("Cannot acknowledge a rejected choice");
  await expect(submitParts({...group,start:3})).rejects.toThrow("Invalid registration position");
  expect(submitted).toEqual(["uncertain"]);
});

test.each(["inline","delegate"] as const)("%s assignment only advances one slot of the same choice", role => {
  const inline = role === "inline";
  const empty = {owner:1,slots:["a","b"].map(offer => ({offer,writer:null,role:null,release:null,transfer:null}))};
  const first = {writer:inline ? 1 : 2,offer:"a",release:"a",transfer:"first"};
  const last = {writer:inline ? 1 : 3,offer:"b",release:"b",transfer:"second"};
  expect(assignPart(empty,1,last)).toBeUndefined();
  const start = assignPart(empty,0,first)!;
  expect(start).toMatchObject({role,action:"assign"});
  expect(assignPart(start.choice,0,first)?.action).toBe("keep");
  expect(assignPart(start.choice,0,{...first,transfer:"other"})).toBeUndefined();
  expect(assignPart(start.choice,1,{...last,writer:inline ? 2 : 1})).toBeUndefined();
  expect(assignPart(start.choice,1,{...last,transfer:first.transfer})).toBeUndefined();
  expect(assignPart(start.choice,1,last)?.action).toBe("assign");
  if (!inline) {
    expect(assignPart(start.choice,1,{...last,writer:first.writer})).toBeUndefined();
    expect(assignPart(start.choice,0,{...first,writer:4})?.action).toBe("replace");
  }
});

test.each(["inline","delegate"] as const)("%s dispatch cannot acknowledge a replaced prefix", async role => {
  const inline = role === "inline";
  const slots = ["a","b"].map((offer,i) => ({
    writer:inline ? 1 : i+2,offer,release:offer,transfer:"transfer:"+offer,role,
  }));
  const read = () => ({owner:1,slots:slots.map(slot => ({...slot}))});
  const receipt = {...slots[1]!};
  await expect(submitParts({
    parts:["a","b"],start:1,reservation:{role,read,receipt:() => receipt},
    async submit() {
      // Another internally consistent reservation is not this writer's prefix.
      slots[0]!.transfer = "transfer:other";
      return true;
    },
    rejected:() => false,
  })).rejects.toThrow("Ordered choice changed");
});

test.each(["missing","wrong writer","wrong release","wrong transfer"])("a delegated dispatch stops at a %s acknowledgement", async failure => {
  const first = {writer:2,offer:"a",release:"A",transfer:"first",role:"delegate" as const};
  const slots = ["a","b"].map(offer => ({offer,writer:null,role:null,release:null,transfer:null}));
  let sent = 0;
  const read = () => ({owner:1,slots:sent && failure !== "missing" ? [first,slots[1]!] : slots});
  const receipt = () => ({writer:failure === "wrong writer" ? 3 : 2,release:failure === "wrong release" ? "B" : "A",
    transfer:failure === "wrong transfer" ? "other" : "first"});
  await expect(submitParts({
    parts:["a","b"],reservation:{role:"delegate",read,receipt},
    async submit() { sent++; return true; },
    rejected:() => false,
  })).rejects.toThrow("Ordered choice changed");
  expect(sent).toBe(1);
});

test("a changed subscription uses the entire second snapshot, never just its completed part", async () => {
  const subscribed: number[] = [];
  const group = {
    parts:[0,1],subscribed:0,
    snapshot:async (index:number) => {
      subscribed.push(index);
      return [{complete:index===0},{complete:index===1}];
    },
    validate() {},
  };
  await expect(observeParts(group)).resolves.toBe("waiting");
  expect(subscribed).toEqual([0,1]);
  await expect(observeParts({...group,snapshot:async () => [null]})).rejects.toThrow("Incomplete registration snapshot");
});

test("neither a sibling nor a restarted parent can override a fixed choice", () => {
  let state: RecoveryOwner | undefined;
  const open = () => recoveryReservation(() => state, owner => { state = owner; });
  expect(open().claim("child","stop")).toBe("stop");
  expect(open().claim("child","next")).toBe("stop");
  expect(open().claim("parent","next")).toBe("stop");
  expect(state).toBe("stop");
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
      const book = {
        addedByUserId: null, addedAt: "2026-01-01",
        id: 1,
        audioStatus: media === "audio" && imported ? "imported" : "wanted",
        ebookStatus: media === "ebook" && imported ? "imported" : "wanted",
      } as const;
      const admitted = bookDemand({ getJsonState: <T>() => manual ? 1 as T : null,
        catalog: { claims: () => [{ source: "library", userId: null, createdAt: book.addedAt }] } }, book, media, canReview);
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
