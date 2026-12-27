import { FakeBookTorrentClient } from "../mocks/book-torrent";
import * as downloads from "../../src/media/download-observation";
import * as storage from "../../src/media/canonical-download";
import { expect, spyOn, test } from "bun:test";
import type { TorrentSnapshot } from "../../src/media/torrent-client";
import { observeOne } from "../fixtures/observe-one";
import { watchDownloads } from "../../src/media/download-observation";
import { activateVerified, assertPublicationInventory, verificationCheck, verificationWindow } from "@podible/engine/activation";
import type { ObservationWait } from "@podible/engine/observation";
import { downloadNetworkProbe } from "../../src/worker/download-network";

test("publication retries require a seal and preserve the deadline and inventory", () => {
  const window = verificationWindow(1_000, 2, 5_000);
  const seal = "a".repeat(64);
  const saved = JSON.parse(JSON.stringify({ seal, window }));
  expect(() => assertPublicationInventory({ seal: "", read: () => "" })).toThrow("Publication changed");
  assertPublicationInventory({ seal: saved.seal, read: () => seal });
  expect(() => assertPublicationInventory({ seal: saved.seal, read: () => "b".repeat(64) })).toThrow("Publication changed");
  expect(verificationCheck(saved.window, 3_000).nextRead(3_000)).toBe(6_000);
});

const base: TorrentSnapshot = {
  ref: { clientId: "fixture", nativeId: "b".repeat(40) }, location: { rootId: "books", relativePath: "fixture" },
  bytesDone: 0, sizeBytes: 100, state: "downloading", complete: false, downloadBytesPerSecond: 0,
  message: "Tracker unavailable", errorKind: "tracker", observedAt: "2026-01-01T00:00:00Z",
};

test("a passive reader waits for the original writer and cannot seal a changed reservation", async () => {
  const client = new FakeBookTorrentClient("fixture");
  const ref = {...base.ref,clientId:client.id};
  client.inspect = async () => ({...base,ref,state:"seeding",complete:true,bytesDone:100,errorKind:undefined});
  const roots = {contentRoot:"fixture",sourceRoot:"source"};
  const plan:storage.CanonicalDownload = {
    ...roots,version:1,clientId:client.id,infoHash:ref.nativeId,contentOwner:crypto.randomUUID(),
    ready:true,sealed:false,files:[{path:"one",size:100,id:crypto.randomUUID(),relativePath:"one"}],
  };
  using read = spyOn(storage,"readCanonicalDownload").mockResolvedValue(plan);
  using seal = spyOn(downloads,"sealObservedDownload");
  const observe = () => watchDownloads({
    assertActive() {},
    wait:{subscribe:() => [undefined],park() { throw Error("waiting for writer"); }},
    parts:[{client,ref,key:ref.nativeId,location:base.location,passive:true,assertActive() {},
      storage:async () => ({...roots,client})}],
    completed:() => ["ready"],
  });
  await expect(observe()).rejects.toThrow("waiting for writer");
  read.mockResolvedValueOnce({...plan,sealed:true,infoHash:"a".repeat(40)});
  await expect(observe()).rejects.toThrow("reservation changed");
  read.mockResolvedValueOnce({...plan,sealed:true});
  expect(await observe()).toEqual({ready:["ready"]});
  expect(seal).not.toHaveBeenCalled();
});

test("losing the lease while sealing prevents the inspection handoff", async () => {
  const events: string[] = [];
  let active = true;
  const assertActive = () => { if (!active) throw new Error("Lost lease"); };
  const client = new FakeBookTorrentClient("fixture");
  const ref = {...base.ref,clientId:client.id};
  client.inspect = async () => {
    events.push("read");
    return {...base,ref,state:"seeding",complete:true,bytesDone:100,errorKind:undefined};
  };
  using seal = spyOn(downloads,"sealObservedDownload").mockImplementation(async () => {
    events.push("sealed");
    active = false;
    return null;
  });
  await expect(watchDownloads({
    assertActive,
    wait: {
      subscribe() { events.push("subscribed"); return [undefined]; },
      park() { throw new Error("Completed download should not park"); },
    },
    completed:rows => rows,
    parts:[{
      key:ref.nativeId,ref,location:base.location,assertActive,client,
      record() { events.push("observed"); },
      storage:async () => ({contentRoot:"fixture",sourceRoot:"source",client}),
    }],
  })).rejects.toThrow("Lost lease");
  expect(events).toEqual(["subscribed","read","observed","sealed"]);
});

// Exercise the shared observation policy directly, preserving the returned
// progress across reads. Lease expiry during a real execution is exercised
// separately by the worker crash and stale-claim proof.
async function observeTurns(ctx: Pick<Parameters<typeof observeOne>[0], "downloadNetworkAvailable">,
  watch: Parameters<typeof observeOne>[2], elapsed: (delay: number) => void, revokeOnProbe = false) {
  let saved: ReturnType<ObservationWait["subscribe"]> = [undefined];
  let active = true;
  const parked = Symbol("parked");
  const wait: ObservationWait = {
    subscribe: () => saved,
    park(next, delay) {
      saved = structuredClone(next);
      elapsed(delay);
      throw parked;
    },
  };
  for (;;) {
    try {
      return await observeOne({
        transferWait: { location: () => wait },
        assertOperationActive() { if (!active) throw Error("Lost claim"); },
        downloadNetworkAvailable: revokeOnProbe ? async () => { active = false; return true; } : ctx.downloadNetworkAvailable,
      }, "watch", watch);
    } catch (error) {
      if (error !== parked) throw error;
    }
  }
}

for (const mode of ["poll", "shared"] as const) {
  function simulate(samples: Partial<TorrentSnapshot>[], network: boolean[]) {
    let time = Date.parse(base.observedAt);
    const delays: number[] = [];
    const result = observeTurns({ downloadNetworkAvailable: async () => {
      if (!network.length) throw new Error("Unexpected network probe");
      return network.shift()!;
    } }, {
      ref: base.ref, location: base.location, stallMs: 10_000,
      readyForInspection: mode === "shared" ? async () => true : undefined,
      observe: async () => {
        if (!samples.length) throw new Error("Unexpected observation");
        return { ...base, ...samples.shift(), observedAt: new Date(time).toISOString() };
      },
      resume: async () => { throw new Error("Should not resume"); },
    }, delay => { delays.push(delay); time += delay; });
    return { result, delays };
  }
  test(`${mode}: tracker warning waits; progress renews the stall window, not the 24-hour deadline`, async () => {
    const run = simulate([{}, { bytesDone: 10 }, { bytesDone: 10 }], [true]);
    expect((await run.result).complete).toBe(false);
    expect(run.delays).toEqual([10_000, 10_000]);
  });
  test(`${mode}: storage errors retain the download`, async () => {
    const run = simulate([{ complete:true,errorKind:"storage" },{ state:"inactive",errorKind:"storage" },
      {bytesDone:10},{state:"seeding",complete:true,bytesDone:100}], []);
    expect((await run.result).complete).toBe(true);
    expect(run.delays).toEqual([60_000,60_000,10_000]);
  });
  test(`${mode}: outages defer recovery and allow reconnection before another stall`, async () => {
    const run = simulate([{}, {}, {}, {}, { state:"seeding",complete: true, bytesDone: 100 }], [false, false, true]);
    expect((await run.result).complete).toBe(true);
    expect(run.delays).toEqual([10_000, 60_000, 60_000, 10_000]);
  });
  test(`${mode}: don't write to a seed-only registration or trust a moved download`, async () => {
    expect((await simulate([{ state: "inactive", seedOnly: true }], []).result).complete).toBe(false);
    expect((await simulate([{ state: "seeding", complete:true, seedOnly:true, bytesDone:100 }], []).result).complete).toBe(true);
    await expect(simulate([{ complete: true, location: { ...base.location, relativePath: "other" } }], []).result)
      .rejects.toThrow("identity or layout");
  });
}

test.each(["stuck", "progress", "offline", "shared", "limit", "offline limit", "lost claim"])(
  "inactive download after an expired stall window: %s", async scenario => {
    const minute = 60_000;
    const startedAt = Date.parse(base.observedAt);
    const elapsed = scenario === "limit" ? 24 * 60 : scenario === "offline limit" ? 24 * 60 - 1 : 11;
    let now = startedAt + elapsed * minute;
    let online = !scenario.startsWith("offline");
    const starts: number[] = [];
    const result = observeTurns({
      downloadNetworkAvailable: async () => online,
    }, {
      ref: base.ref, location: base.location,
      initialProgress: () => ({ startedAt, progressedAt: startedAt, lastBytes: 0 }),
      observe: async () => ({ ...base, state: "inactive", observedAt: new Date(now).toISOString(),
        bytesDone: scenario === "progress" && starts.length ? 10 : 0 }),
      resume: scenario === "shared" ? undefined : async () => { starts.push((now - startedAt) / minute); },
    }, delay => {
      now += online ? 5 * minute : delay;
      if (now > startedAt + (elapsed + 15) * minute) throw new Error("Unbounded inactive wait");
      online = true;
    }, scenario === "lost claim");
    if (scenario === "lost claim") await expect(result).rejects.toThrow("Lost claim");
    else expect((await result).complete).toBe(false);
    const expected = { stuck: [11, 16], progress: [11, 16, 21], offline: [12, 17] };
    expect(starts).toEqual(expected[scenario as keyof typeof expected] ?? []);
  });

test("a storage error retries the client read rather than persisting a failed snapshot", async () => {
  let reads = 0;
  const run = () => observeTurns({}, {
    ref: base.ref, location: base.location,
    observe: async () => ++reads === 1 ? { ...base, errorKind: "storage" } : { ...base, state:"seeding",complete: true },
  }, delay => expect(delay).toBe(60_000));
  expect((await run()).complete).toBe(true);
  expect(reads).toBe(2);
});

test("concurrent recovery checks share anonymous requests; either host responding is enough", async () => {
  let calls = 0;
  const available = downloadNetworkProbe((async (_url, options) => {
    calls++;
    expect(options).toMatchObject({ method: "HEAD", credentials: "omit", redirect: "manual" });
    if (calls !== 2) throw new Error("unreachable");
    return new Response(null, { status: 403 });
  }) as typeof fetch);
  expect(await Promise.all([available(), available()])).toEqual([true, true]);
  expect(calls).toBe(2);
  expect(await available()).toBe(false);
});

const verify = (observe: () => Promise<boolean>) => activateVerified({
  transaction: commit => commit(),
  bindings: () => [{ itemId: "tv:1:1", identity: "exact-destination" }],
  verify: async () => await observe() || "pending",
  pending: () => false,
  promote: () => true,
  unverified() { throw new Error("unexpected rejection"); },
});

test("an unavailable destination remains pending and a provider failure propagates", async () => {
  expect(await verify(async () => false)).toBe(false);
  await expect(verify(async () => { throw new Error("offline"); })).rejects.toThrow("offline");
  expect(await verify(async () => true)).toBe(true);
});

for (const event of [true, false]) test("a destination recheck via " + (event ? "early notification" : "timer") + " retains the scan interval", async () => {
  const start = 1000;
  const first = verificationCheck(verificationWindow(start, 2, 5000), start);
  expect(first.scan).toBe(true);
  expect(first.final).toBe(false);
  expect(await verify(async () => false)).toBe(false);
  const next = verificationCheck(first.afterScan, event ? start + 50 : first.nextRead(start));
  expect(next.scan).toBe(false);
  expect(next.final).toBe(!event);
  expect(await verify(async () => true)).toBe(true);
});

test("a Plex notification is not a successful verification at the deadline", async () => {
  const check = verificationCheck(verificationWindow(1000, 1), 1000);
  expect(check.final).toBe(true);
  expect(await verify(async () => false)).toBe(false);
});
