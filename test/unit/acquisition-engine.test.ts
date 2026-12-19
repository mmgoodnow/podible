import { expect, test } from "bun:test";
import { CandidateHistory, discover } from "@podible/engine/choices";
import { acquire, advance, drive, fulfill, prepared, ReconciledRejection, RejectedRelease, type Alternatives } from "@podible/engine/acquisition";
import { acquisitionRoot, formatJobs, libraryFormats, managedRoots, type LibraryFormat } from "../../src/media/formats";
import { isMachineJob } from "../../src/job-types";
import { managedPaths } from "../../src/media/managed-storage";

const transaction = <T>(decide: () => T) => decide();

test("a choice can end an incomplete search, but a negative decision waits for missing providers", async () => {
  const events: string[] = [];
  const result = await discover({
    async search(wave) {
      events.push("search:" + wave);
      return {offers: wave === 0 ? [] : [wave], deferred:["index"]};
    },
    async review(batch) {
      events.push("review:" + batch.offers[0]);
      return {result:batch.offers[0], picked:batch.offers[0] === 2, deferred:["alias"]};
    },
    async wait(missing, wave) {
      if (wave >= 2) throw new Error("Should not wait for other providers after a pick");
      events.push("wait:" + missing.join(","));
    },
  });
  expect(result).toBe(2);
  expect(events).toEqual(["search:0","wait:index","search:1","review:1","wait:index,alias","search:2","review:2"]);
});

test("registered formats keep their persisted folders and Transmission labels", () => {
  const expected = {
    movie: ["movies", "Podible Movies", "/base/objects", "/base/downloads"],
    tv: ["tv", "Podible TV", "/base/objects", "/base/downloads"],
    audio: ["books", "Podible Books", "/base/.podible/content", "/base/.podible/downloads"],
    ebook: ["books", "Podible Books", "/base/.podible/content", "/base/.podible/downloads"],
  };
  for (const media of libraryFormats) {
    const { rootId } = formatJobs[media];
    const { contentRoot, downloadRoot } = managedPaths(rootId, "/base");
    expect([rootId, managedRoots[rootId].label, contentRoot, downloadRoot]).toEqual(expected[media]);
  }
});

function ranked(id:number) {
  return {release:{id},parts:[{key:String(id)}],approval:{
    checkpoint:{save() {}}, position:id-1, pin:() => "a".repeat(64),
  }};
}

function example(media: LibraryFormat, events: string[]) {
  const phase = (name: string) => async ({ id }: { id: number }) => {
    events.push(name + id);
    return { id };
  };
  return {
    items: [{ media, id: 1 }], assertActive() {},
    recovery: { transaction, substitution: "allowed" as const, record(_:RejectedRelease, action:"next"|"stop") { return action; } },
    discovery:{attempt:(position:number) => position+1},
    admission:{transaction,blocked:() => false},
    async select(id: number) { events.push("select" + id); return ranked(id); },
    attach: phase("attach"),
    async download(input: { id: number }) {
      events.push("download" + input.id);
      return { ready: [input] };
    },
    inspect: phase("inspect"),
    claim: phase("claim"),
    async publish({ id }: { id: number }) { events.push("publish" + id); return "done" as const; },
    async exhausted() { events.push("exhausted"); return "done" as const; },
  };
}

for (const action of ["resume","advance","stop","swap","skip"] as const)
  test("the engine enforces the committed search position before attaching: "+action, async () => {
    const events:string[] = [];
    const adapter = example("movie",events);
    const rankingId = "b".repeat(64);
    const saved = {position:1,key:"2",baseline:"policy",cursor:"approved",rankingId};
    const history = new CandidateHistory([],saved);
    if (action === "advance" || action === "stop")
      history.record(new RejectedRelease("blocked","2"),action === "stop" ? "stop" : "next");
    const run = acquire({
      ...adapter,
      discovery:{...adapter.discovery,resume:() => history.cursor("policy",choice => choice.cursor === "approved")},
      async select(id:number) {
        events.push("select"+id);
        if (action === "skip") return "retry" as const;
        if (id === 3) return ranked(id);
        const offer = action === "swap" ? 3 : id;
        return {release:{id:offer},parts:[{key:String(offer)}],approval:{existing:rankingId}};
      },
    });
    if (action === "swap" || action === "skip") {
      await expect(run).rejects.toThrow(/unsettled/i);
      expect(events).toEqual(["select2"]);
    } else {
      await run;
      const id = action === "advance" ? 3 : 2;
      expect(events).toEqual(action === "stop" ? [] :
        ["select"+id,"attach"+id,"download"+id,"inspect"+id,"claim"+id,"publish"+id]);
    }
  });

test("a failed decision write cannot reach the client or advance to another offer", async () => {
  const events:string[] = [];
  await expect(acquire({
    ...example("movie",events),
    async select(id:number) {
      const proposal = ranked(id);
      proposal.approval.pin = () => { events.push("pin"+id); return "a".repeat(64); };
      proposal.approval.checkpoint.save = () => { throw new Error("lost reservation"); };
      return proposal;
    },
  })).rejects.toThrow("lost reservation");
  expect(events).toEqual(["pin1"]);
});

for (const media of libraryFormats) {
  test(media + ": only a successful inspection can advance to a version", async () => {
    expect(isMachineJob(formatJobs[media].acquire)).toBe(true);
    expect(acquisitionRoot(formatJobs[media].acquire)).toBe(managedRoots[formatJobs[media].rootId].storageRoot);
    expect(acquisitionRoot(formatJobs[media].feed)).toBeUndefined();
    const events: string[] = [];
    const adapter = example(media, events);
    const stages: string[] = [];
    await drive(fulfill(async () => prepared({
      ...adapter,
      async inspect(input: {id:number}) {
        const inspected = await adapter.inspect(input);
        return input.id === 1 ? new RejectedRelease("invalid-files", "first") : inspected;
      },
    })), stage => stages.push(stage));
    expect(stages).toEqual([
      "select", "register", "observe", "inspect",
      "select", "register", "observe", "inspect", "claim", "publish",
    ]);
    expect(events).toEqual([
      "select1", "attach1", "download1", "inspect1",
      "select2", "attach2", "download2", "inspect2", "claim2", "publish2",
    ]);
  });
}

for (const media of libraryFormats) {
  test(media + ": replacement depends on request scope, never on format", async () => {
    for (const substitution of ["fixed", "allowed"] as const) {
      const events: string[] = [];
      const adapter = example(media, events);
      await acquire({
        ...adapter,
        recovery: { transaction, substitution, record({ key }, action) { events.push(action + key); return action; } },
        async download(input) {
          return input.id === 1 ? new RejectedRelease("stalled", "1") : adapter.download(input);
        },
      });
      expect(events).toEqual(substitution === "fixed" ? ["select1", "attach1", "stop1"] :
        ["select1", "attach1", "next1", "select2", "attach2", "download2", "inspect2", "claim2", "publish2"]);
    }
  });
}

for (const stage of ["select","attach"] as const) test("a fixed choice cannot substitute after a "+stage+" skip",async () => {
  const events:string[] = [];
  const adapter = example("audio",events);
  await acquire({
    ...adapter,
    recovery:{...adapter.recovery,substitution:"fixed"},
    async select(id) {
      events.push("select"+id);
      return stage === "select" && id === 1 ? "retry" as const : ranked(id);
    },
    async attach({id}) {
      events.push("submit"+id);
      return id === 1 ? new RejectedRelease("blocked","1") : {id};
    },
    async download(): Promise<never> { throw new Error("Unexpected observation"); },
  });
  expect(events).toEqual(stage === "select" ? ["select1","exhausted"] : ["select1","submit1"]);
});

test("reviewed backups can hand off only the unspent budget, never repeat the search", async () => {
  for (const media of libraryFormats) await exerciseRanking(media);
});

async function exerciseRanking(media:LibraryFormat) {
  async function attempts(first:number,end:number,substitution:"fixed"|"allowed",continuation=true,interrupt=false) {
    const events:string[] = [];
    const adapter = example(media,events);
    const page = (first:number,end:number) => ({
      ...adapter,
      recovery:{...adapter.recovery,substitution},
      discovery:{...adapter.discovery,first,end},
      async select(id:number) {
        if (interrupt) throw Error("Provider offline");
        events.push("select"+id);
        return new RejectedRelease("blocked",String(id));
      },
    });
    await drive(fulfill(async () => prepared(page(first,end),()=>true,continuation ? async position => {
      events.push("search"+position);
      return page(position,position+1);
    } : undefined)));
    return events;
  }
  expect(await attempts(1,2,"allowed")).toEqual(["select2","search2","select3","exhausted"]);
  expect(await attempts(1,2,"fixed")).toEqual(["select2"]);
  expect(await attempts(1,2,"allowed",false)).toEqual(["select2","exhausted"]);
  expect(await attempts(1,3,"allowed")).toEqual(["select2","select3","exhausted"]);
  await expect(attempts(2,4,"allowed")).rejects.toThrow("ranking length");
  await expect(attempts(1,2,"allowed",true,true)).rejects.toThrow("Provider offline");
}

const offer = {key:"offer",infoHash:"hash"};
const eligible = {isBlocked:() => false};
const receipt = (position:number) => ({ ...offer,position,read:(id:number) => ({id}) });

test("a missing identity or conflicting receipts fail before any effects",async () => {
  const events:string[] = [];
  const adapter = example("movie",events);
  const saved = receipt(1);
  for (const checkpoints of [
    {registration:saved,transfer:saved}, {registration:{...saved,infoHash:""}},
    {transfer:{...saved,key:""}}, {registration:{...saved,position:-1}},
  ]) {
    await expect(acquire({...adapter,checkpoints:{...eligible,...checkpoints}})).rejects.toThrow();
  }
  expect(events).toEqual([]);
});

test("a saved out-of-budget registration can settle, never grant an additional search",async () => {
  const events:string[] = [];
  const adapter = example("tv",events);
  await acquire({...adapter,
    checkpoints:{...eligible,registration:receipt(3)},
    async download(input) {
      events.push("download"+input.id);
      return new RejectedRelease("stalled","old");
    },
  });
  expect(events).toEqual(["attach4","download4","exhausted"]);
});

test("the absolute budget excludes retained material and bounds the end of a reviewed batch",async () => {
  const events:string[] = [];
  await acquire({...example("audio",events),discovery:{retained:[-1],first:1,end:100,attempt:n => n},
    async select(id:number) { events.push("check"+id); return "retry" as const; },
  });
  expect(events).toEqual(["check-1","check1","check2","exhausted"]);
});

test("a part blocked during selection cannot be approved or submitted", async () => {
  const events:string[] = [];
  const adapter = example("ebook",events);
  await acquire({
    ...adapter,
    admission:{transaction,blocked:part => part.key === "tail"},
    async select(id) {
      return {release:{id},parts:[{key:"head"},{key:"tail"}],approval:{checkpoint:{save(){events.push("approved");}},position:0,pin:() => "a".repeat(64)}};
    },
    recovery:{transaction,substitution:"fixed",record(rejected,action) {
      events.push(rejected.key+":"+action);
      return action;
    }},
  });
  expect(events).toEqual(["tail:stop"]);
});

test("a newly available pack gets priority without spending another search position", async () => {
  const events: string[] = [];
  const adapter = example("tv", events);
  await acquire({
    ...adapter,
    async select(id: number, next: Alternatives<number>) {
      if (id === 1) next.insertRetained(4, 5);
      events.push("check" + id);
      return "retry" as const;
    },
  });
  expect(events).toEqual(["check1", "check4", "check5", "check2", "check3", "exhausted"]);
  expect(adapter.discovery.attempt(0)).toBe(1);
});

test("a lost request stops before claiming files, not a fallback to a different release", async () => {
  const events: string[] = [];
  const adapter = example("movie", events);
  let active = true;
  await expect(acquire({
    ...adapter,
    assertActive() { if (!active) throw new Error("withdrawn"); },
    async inspect(input) { active = false; return adapter.inspect(input); },
  })).rejects.toThrow("withdrawn");
  expect(events).toEqual(["select1", "attach1", "download1", "inspect1"]);
});

test("only a fresh registration may skip an unattached release", async () => {
  const events: string[] = [];
  const adapter = { ...example("movie", events), async attach() { return new RejectedRelease("blocked", "offer"); } };
  expect(await advance({stage:"register",ports:adapter,release:{id:1}})).toBe("retry");
  await expect(advance({stage:"register",ports:adapter,release:{id:1},pending:offer})).rejects.toThrow("Cannot reconcile pending registration");
  expect(events).toEqual([]);
});

test("restart checks publication before restoring a transfer or discovering alternatives", async () => {
  const events: string[] = [];
  const adapter = {
    ...example("movie",events),
    async select(): Promise<never> { throw new Error("rediscovered releases"); },
    checkpoints:{...eligible,transfer:{...receipt(0),read(id:number) {events.push("restore");return {id};}}},
  };
  const version = {
    async stagedVersion() { events.push("resume"); return {id:4}; },
    *reusableVersions() { events.push("reuse"); yield {id:2}; },
  };
  await acquire({...adapter,...version});
  expect(events.splice(0)).toEqual(["resume","publish4"]);
  await acquire({...adapter,reusableVersions:version.reusableVersions});
  expect(events.splice(0)).toEqual(["restore","download1","inspect1","claim1","publish1"]);
  await acquire({...adapter,checkpoints:eligible,reusableVersions:version.reusableVersions});
  expect(events.splice(0)).toEqual(["reuse","publish2"]);
  await expect(acquire({...adapter,...version,checkpoints:{...eligible,registration:receipt(1)}}))
    .rejects.toThrow("pending registration");
  expect(events).toEqual(["resume"]);
});

test("only a confirmed rejection can advance past the recovered attempt", async () => {
  const events: string[] = [];
  const adapter = {
    ...example("movie",events),
    checkpoints:{...eligible,registration:receipt(1)},
    recovery: { transaction, substitution:"allowed" as const, record(_:RejectedRelease, action:"next"|"stop") { events.push("rejected"); return action; } },
  };
  for (const reason of ["blocked", "capacity", "reuse"] as const) {
    await expect(acquire({ ...adapter, async attach() { return new RejectedRelease(reason, "offer", "hash"); } }))
      .rejects.toThrow("Cannot reconcile pending registration");
  }
  for (const [key,hash] of [["different","hash"],["offer","different"]] as const)
    await expect(acquire({...adapter,async attach():Promise<RejectedRelease> { return new ReconciledRejection("blocked",key,hash,"absent"); }}))
      .rejects.toThrow("Cannot reconcile pending registration");
  await expect(acquire({ ...adapter, async attach() { throw new Error("Interrupted"); } }))
    .rejects.toThrow("Interrupted");
  expect(events).toEqual([]);
  await acquire({ ...adapter, async download(input) {
    if (input.id === 2) return new RejectedRelease("stalled", "offer");
    return adapter.download(input);
  } });
  expect(events).toEqual(["attach2","rejected","select3","attach3","download3","inspect3","claim3","publish3"]);
});

test("a settled blocked registration follows policy before trying any later attempt", async () => {
  for (const proof of ["bound", "absent"] as const) {
    for (const substitution of ["fixed", "allowed"] as const) {
      const events: string[] = [];
      const adapter = example("tv", events);
      await acquire({
        ...adapter,
        checkpoints:{isBlocked:() => true,registration:receipt(1)},
        async attach(input) {
          return input.id === 2 ? new ReconciledRejection("blocked", "offer", "hash", proof) : adapter.attach(input);
        },
        recovery: { transaction, substitution, record({ reason, key, hash }, action) {
          events.push([action, reason, key, hash].join(":"));
          return action;
        } },
      });
      expect(events).toEqual(substitution === "fixed" ? ["stop:blocked:offer:hash"] :
        ["next:blocked:offer:hash", "select3", "attach3", "download3", "inspect3", "claim3", "publish3"]);
    }
  }
});

test("an ambiguous or missing cursor fails before effects", async () => {
  const events: string[] = [];
  const adapter = example("tv",events);
  for (const attempts of [[1],[1,2,2]]) {
    await expect(acquire({ ...adapter,discovery:{attempt:i => attempts[i]!},
      checkpoints:{...eligible,transfer:receipt(1)},
    })).rejects.toThrow("ambiguous recovery attempt");
  }
  await expect(acquire({ ...adapter,discovery:{...adapter.discovery,retained:[-2,-1]},
    checkpoints:{...eligible,inspection:{...offer,position:{retained:() => true},read:() => ({id:2})}},
  })).rejects.toThrow("Ambiguous retained source");
  expect(events).toEqual([]);
});

test("an interrupted retained inspection cannot widen; a rejected local source spends no search position", async () => {
  const events: string[] = [];
  const adapter = example("tv",events);
  const checkpoints = {...eligible,inspection:{...offer,position:{retained:() => false},read:() => ({id:-1})}};
  await expect(acquire({...adapter,checkpoints,async inspect() { throw new Error("Interrupted"); }}))
    .rejects.toThrow("Interrupted");
  expect(events).toEqual([]);
  await acquire({ ...adapter,checkpoints,
    async inspect(input) {
      return input.id < 0 ? new RejectedRelease("invalid-files","offer") : adapter.inspect(input);
    },
  });
  expect(events).toEqual(["select1","attach1","download1","inspect1","claim1","publish1"]);
});

for (const media of libraryFormats) test(media + ": a blocked attachment and inspection follow the same replacement rules",async () => {
  for (const substitution of ["fixed","allowed"] as const) {
    for (const saved of [{transfer:receipt(1)},{inspection:{...offer,position:1,read:() => ({id:2})}}]) {
      const events:string[] = [];
      await acquire({...example(media,events),checkpoints:{...saved,isBlocked:() => true},
        recovery:{transaction,substitution,record(r,action) { events.push(action+":"+r.reason); return action; }},
      });
      expect(events).toEqual(substitution === "fixed" ? ["stop:blocked"] :
        ["next:blocked","select3","attach3","download3","inspect3","claim3","publish3"]);
    }
  }
});

test("publication failure propagates without selecting another release", async () => {
  const events: string[] = [];
  await expect(acquire({
    ...example("tv", events),
    async publish() { throw new Error("pending verification"); },
  })).rejects.toThrow("pending verification");
  expect(events).toEqual(["select1", "attach1", "download1", "inspect1", "claim1"]);
});

function multipart(events:string[], reject?:number) {
  const adapter = example("audio",events);
  const parts = (id:number) => [id*10+1,id*10+2,id*10+3];
  return {
    ...adapter,
    async select(id:number) {
      const proposal = await adapter.select(id);
      return {...proposal, parts:parts(id).map(part => ({key:String(part)}))};
    },
    async download({id}:{id:number}) {
      events.push("download"+id);
      return {ready:parts(id).map(id => ({id}))};
    },
    async inspect(source:{id:number}) {
      const evidence = await adapter.inspect(source);
      return source.id === reject ? new RejectedRelease("invalid-files",String(source.id)) : evidence;
    },
  };
}

for (const reject of [undefined, 12]) test("partial arrival parks only after all ready parts succeed: "+reject, async () => {
  const events:string[] = [];
  const adapter = multipart(events,reject);
  const run = acquire({
    ...adapter,
    recovery:{transaction,substitution:"fixed",record(rejection,action) {
      events.push(action+rejection.key);
      return action;
    }},
    async download(input) {
      const {ready} = await adapter.download(input);
      return {ready:ready.slice(0,2),park():never {
        events.push("park");
        throw new Error("Waiting for third part");
      }};
    },
  });
  if (reject) await run;
  else await expect(run).rejects.toThrow("Waiting for third part");
  expect(events).toEqual(["select1","attach1","download1","inspect11","claim11","publish11","inspect12",
    ...(reject ? ["stop12"] : ["claim12","publish12","park"])]);
});

test("multipart observation cannot bypass the original registration or run under a lost lease", async () => {
  const events:string[] = [];
  const adapter = {
    ...multipart(events),
    checkpoints:{...eligible,registration:receipt(1)},
  };
  await expect(acquire({...adapter,async attach() { return new RejectedRelease("blocked","offer"); }}))
    .rejects.toThrow("Cannot reconcile pending registration");
  let revoked = false;
  await expect(acquire({...adapter,assertActive() { if (revoked) throw new Error("Lost lease"); },
    async attach(input) { revoked = true; return input; }})).rejects.toThrow("Lost lease");
  expect(events).toEqual([]);
  await acquire({...adapter,async attach(input) {
    return input.id === 2 ? new ReconciledRejection("blocked",offer.key,offer.infoHash,"absent") : input;
  }});
  expect(events).toEqual(["select3","download3",
    "inspect31","claim31","publish31","inspect32","claim32","publish32","inspect33","claim33","publish33"]);
});

for (const substitution of ["fixed","allowed"] as const)
  test("a rejected part aborts the remaining outputs and recovers on the original ranking: "+substitution, async () => {
    const events:string[] = [];
    const adapter = multipart(events,22);
    const rankingId = "a".repeat(64);
    const history = new CandidateHistory([],{key:"22",position:1,baseline:"policy",cursor:"approved",rankingId});
    await acquire({
      ...adapter,
      discovery:{...adapter.discovery,resume() {
        const cursor = history.cursor("policy",choice => choice.rankingId === rankingId);
        events.push(cursor.kind);
        return cursor;
      }},
      checkpoints:{...eligible,transfer:{...receipt(1),key:"22"}},
      recovery:{transaction,substitution,record(rejection,action) {
        history.record(rejection,action);
        events.push(action+rejection.key);
        return action;
      }},
    });
    expect(events).toEqual([
      "download2","inspect21","claim21","publish21","inspect22",
      ...(substitution === "fixed" ? ["stop22"] : [
        "next22","advance","select3","attach3","download3",
        "inspect31","claim31","publish31","inspect32","claim32","publish32","inspect33","claim33","publish33",
      ]),
    ]);
  });

test("multipart transfers resume without rerunning earlier phases or exhausting the request", async () => {
  const events: string[] = [];
  const { items, assertActive, download, inspect, claim, publish } = example("audio", events);
  const scope = { items, assertActive };
  const adapter = multipart(events);
  await acquire(adapter);
  expect(events).toEqual(["select1","attach1","download1",
    "inspect11","claim11","publish11","inspect12","claim12","publish12","inspect13","claim13","publish13"]);
  events.length = 0;
  await acquire({...adapter,checkpoints:{...eligible,transfer:receipt(1)}});
  expect(events).toEqual(["download2",
    "inspect21","claim21","publish21","inspect22","claim22","publish22","inspect23","claim23","publish23"]);
  events.length = 0;
  const inspection = {...offer,position:1,read:() => ({id:22})};
  await expect(acquire({...adapter,checkpoints:{...eligible,inspection:{...inspection,
    validate() { throw new Error("Missing part receipts"); },
  }}}))
    .rejects.toThrow("Missing part receipts");
  expect(events).toEqual([]);
  await acquire({...adapter,checkpoints:{...eligible,inspection}});
  expect(events).toEqual(["inspect22","claim22","publish22"]);
  events.length = 0;
  await advance({stage:"resume",ports:{...scope, download, inspect, claim, publish},
    eligibility:{isBlocked:() => false},saved:{...offer,attachment:{id:3}}});
  expect(events).toEqual(["download3", "inspect3", "claim3", "publish3"]);
  events.length = 0;
  await advance({stage:"inspect",ports:{...scope, inspect, claim, publish},source:{id:3}});
  expect(events).toEqual(["inspect3", "claim3", "publish3"]);
});

test("an empty or duplicated item scope cannot start any attempt", async () => {
  const events: string[] = [];
  const adapter = example("tv", events);
  for (const items of [[], [...adapter.items, ...adapter.items]]) {
    await expect(acquire({ ...adapter, items })).rejects.toThrow("distinct acquisition items");
  }
  expect(events).toEqual([]);
});
