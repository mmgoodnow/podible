import { expect, test } from "bun:test";
import { discover, reviewSequence } from "@podible/engine/choices";
import { acquire, importVersion, receiveDownload, registerRelease, ReconciledBlock, RejectedRelease, type Alternatives } from "@podible/engine/acquisition";
import { acquisitionRoot, formatJobs, libraryFormats, managedRoots, type LibraryFormat } from "../../src/media/formats";
import { isMediaJob } from "../../src/worker/media-adapters";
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

function example(media: LibraryFormat, events: string[]) {
  const phase = (name: string) => async ({ id }: { id: number }) => {
    events.push(name + id);
    return { id };
  };
  return {
    items: [{ media, id: 1 }], assertActive() {},
    recovery: { transaction, substitution: "allowed" as const, record() {} },
    discovery:{attempt:(position:number) => position+1},
    async select(id: number) { events.push("select" + id); return { id }; },
    attach: phase("attach"),
    download: phase("download"),
    inspect: phase("inspect"),
    claim: phase("claim"),
    async publish({ id }: { id: number }) { events.push("publish" + id); return "done" as const; },
    async exhausted() { events.push("exhausted"); return "done" as const; },
  };
}

for (const media of libraryFormats) {
  test(media + ": only a successful inspection can advance to a version", async () => {
    expect(isMediaJob(formatJobs[media].feed)).toBe(true);
    expect(isMediaJob(formatJobs[media].acquire)).toBe(true);
    expect(acquisitionRoot(formatJobs[media].acquire)).toBe(managedRoots[formatJobs[media].rootId].storageRoot);
    expect(acquisitionRoot(formatJobs[media].feed)).toBeUndefined();
    const events: string[] = [];
    const adapter = example(media, events);
    await acquire({
      ...adapter,
      async inspect(input) {
        const inspected = await adapter.inspect(input);
        return input.id === 1 ? new RejectedRelease("invalid-files", "first") : inspected;
      },
    });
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
        recovery: { transaction, substitution, record({ key }, action) { events.push(action + key); } },
        async download(input) {
          return input.id === 1 ? new RejectedRelease("stalled", "1") : adapter.download(input);
        },
      });
      expect(events).toEqual(substitution === "fixed" ? ["select1", "attach1", "stop1"] :
        ["select1", "attach1", "next1", "select2", "attach2", "download2", "inspect2", "claim2", "publish2"]);
    }
  });
}

for (const stage of ["select","enqueue"] as const) test("a fixed choice cannot substitute after a "+stage+" skip",async () => {
  const events:string[] = [];
  const adapter = example("audio",events);
  await acquire({
    items:adapter.items,assertActive:adapter.assertActive,discovery:adapter.discovery,
    recovery:{...adapter.recovery,substitution:"fixed"},
    async select(id) {
      events.push("select"+id);
      return stage === "select" && id === 1 ? "retry" as const : {id};
    },
    async enqueueDownloads({id}) {
      events.push("submit"+id);
      return id === 1 ? "retry" as const : "queued" as const;
    },
    exhausted:adapter.exhausted,
  });
  expect(events).toEqual(stage === "select" ? ["select1","exhausted"] : ["select1","submit1","exhausted"]);
});

test("reviewed backups can hand off only the unspent budget, never repeat the search", () => {
  const positions = (first:number, count:number, substitution:"fixed"|"allowed",continuation=true) => {
    const batches:number[] = [];
    for (const batch of reviewSequence({first,saved:"ranking",substitution,continuation})) {
      batches.push(batch.position);
      if (count) batch.rejected(count);
    }
    return batches;
  };
  expect(positions(1,1,"allowed")).toEqual([1,2]);
  expect(positions(1,1,"fixed")).toEqual([1]);
  expect(positions(1,0,"allowed")).toEqual([1]);
  expect(positions(1,1,"allowed",false)).toEqual([1]);
  expect(positions(1,2,"allowed")).toEqual([1]);
  expect(positions(3,0,"allowed")).toEqual([]);
  expect(() => positions(2,2,"allowed")).toThrow("ranking length");
});

test("an in-flight registration requires the exact saved choice before any effects",async () => {
  const events:string[] = [];
  const adapter = example("movie",events);
  const discovery = {...adapter.discovery,pinned:1};
  await expect(acquire({...adapter,discovery})).rejects.toThrow("Missing recovery");
  for (const resumeAfter of [null,1,3]) {
    await expect(acquire({...adapter,discovery,
      async restore() { return {stage:"register",release:{id:2},resumeAfter}; },
    })).rejects.toThrow("Missing recovery");
  }
  expect(events).toEqual([]);
});

test("a saved out-of-budget registration can settle, never grant an additional search",async () => {
  const events:string[] = [];
  const adapter = example("tv",events);
  const discovery = {...adapter.discovery,pinned:3};
  await expect(acquire({...adapter,discovery})).rejects.toThrow("Missing recovery");
  expect(events).toEqual([]);
  await acquire({...adapter,discovery,
    async restore() { return {stage:"register",release:{id:4},resumeAfter:4}; },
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
  expect(await registerRelease(adapter, { id: 1 }, "new")).toBe("retry");
  await expect(registerRelease(adapter, { id: 1 }, "reconcile")).rejects.toThrow("Cannot reconcile pending registration");
  expect(events).toEqual([]);
});

test("restart checks publication before restoring a transfer or discovering alternatives", async () => {
  const events: string[] = [];
  const adapter = {
    ...example("movie",events),
    async select(): Promise<never> { throw new Error("rediscovered releases"); },
    async restore() { events.push("restore"); return {stage:"observe" as const,attachment:{id:1},resumeAfter:null}; },
  };
  await acquire({ ...adapter, async resumePublication() { events.push("resume"); return "done" as const; } });
  expect(events).toEqual(["resume"]);
  await acquire(adapter);
  expect(events).toEqual(["resume","restore","download1","inspect1","claim1","publish1"]);
});

test("only a confirmed rejection can advance past the recovered attempt", async () => {
  const events: string[] = [];
  const adapter = {
    ...example("movie",events),
    async restore() {
      return {stage:"register" as const,release:{id:2},resumeAfter:2};
    },
    recovery: { transaction, substitution:"allowed" as const, record() { events.push("rejected"); } },
  };
  for (const reason of ["blocked", "capacity", "reuse"] as const) {
    await expect(acquire({ ...adapter, async attach() { return new RejectedRelease(reason, "offer", "hash"); } }))
      .rejects.toThrow("Cannot reconcile pending registration");
  }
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
        discovery:{...adapter.discovery,pinned:1},
        async restore() { return { stage: "register", release: { id: 2 }, resumeAfter: 2 }; },
        async attach(input) {
          return input.id === 2 ? new ReconciledBlock("offer", "hash", proof) : adapter.attach(input);
        },
        recovery: { transaction, substitution, record({ reason, key, hash }, action) {
          events.push([action, reason, key, hash].join(":"));
        } },
      });
      expect(events).toEqual(substitution === "fixed" ? ["stop:blocked:offer:hash"] :
        ["next:blocked:offer:hash", "select3", "attach3", "download3", "inspect3", "claim3", "publish3"]);
    }
  }
});

test("an ambiguous or missing cursor fails before effects and a retained source cannot fall back", async () => {
  const events: string[] = [];
  const adapter = example("tv",events);
  for (const attempts of [[1,3],[1,2,2]]) {
    await expect(acquire({ ...adapter,discovery:{end:attempts.length,attempt:i => attempts[i]!},async restore() {
      return {stage:"observe",attachment:{id:2},resumeAfter:2};
    } })).rejects.toThrow("ambiguous recovery attempt");
  }
  expect(events).toEqual([]);
  await expect(acquire({ ...adapter,
    async restore() { return {stage:"inspect",source:{id:2},resumeAfter:null}; },
    async inspect(input) { events.push("inspect" + input.id); return new RejectedRelease("invalid-files", "offer"); },
  })).rejects.toThrow("Retained acquisition requires another source");
  expect(events).toEqual(["inspect2"]);
});

test("publication failure propagates without selecting another release", async () => {
  const events: string[] = [];
  await expect(acquire({
    ...example("tv", events),
    async publish() { throw new Error("pending verification"); },
  })).rejects.toThrow("pending verification");
  expect(events).toEqual(["select1", "attach1", "download1", "inspect1", "claim1"]);
});

test("independent book jobs resume without running earlier phases or exhausting a queued request", async () => {
  const events: string[] = [];
  const { items, assertActive, discovery, select, exhausted, download, inspect, claim, publish } = example("audio", events);
  const scope = { items, assertActive };
  await acquire({
    ...scope, discovery, select, exhausted,
    async enqueueDownloads({ id }) {
      if (id === 2) return "retry" as const;
      events.push("queue" + id);
      return "queued" as const;
    },
  });
  expect(events).toEqual(["select1", "queue1"]);
  events.length = 0;
  await receiveDownload({ ...scope, download, inspect, claim, publish }, { id: 3 });
  expect(events).toEqual(["download3", "inspect3", "claim3", "publish3"]);
  events.length = 0;
  await importVersion({ ...scope, inspect, claim, publish }, { id: 3 });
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
