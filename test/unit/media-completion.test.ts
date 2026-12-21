import { forTvAdmission } from "../fixtures/inputs";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { FakeBookTorrentClient } from "../mocks/book-torrent";
import * as downloads from "../../src/media/download-observation";
import * as storage from "../../src/media/canonical-download";
import { expect, setSystemTime, spyOn, test } from "bun:test";
import type { TorrentSnapshot } from "../../src/media/torrent-client";
import { observeOne } from "../fixtures/observe-one";
import { watchDownloads } from "../../src/media/download-observation";
import { plexSubscription } from "../../src/worker/media-completion";
import { activateVerified } from "@podible/engine/activation";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores, type TestStores } from "../fixtures/stores";
import { OperationStore } from "../../src/db/operations";
import { acquisitionTurn } from "../../src/worker/transfer-wait";
import { downloadNetworkProbe } from "../../src/worker/download-network";
import { publicationWait } from "../../src/worker/publication-wait";
import { publicationCursor, verificationStage } from "@podible/application/publication-cursor";
import type { Claim } from "../../src/db/operations";

test("publication retries require a seal and preserve the deadline and inventory", async () => {
  const identity = { version: "import" };
  const window = { interval:100, deadline:Date.now()+1000, scanAt:0 };
  const seal = "a".repeat(64);
  let state: unknown = { v:1, source:"library", identity, window };
  const resume = () => publicationWait({
    checkpoint(_,value) { state = value; }, wake:() => true,
  }, {stage:verificationStage,state_json:JSON.stringify(state)} as Claim, () => { throw new Error("unexpected wait"); });
  expect(resume).toThrow();
  state = {v:2,source:"library",identity,window,seal};
  const input = {source:"library",identity,seal,assertActive() {},failure:"not ready"};
  await resume().verify(input, async subscribe => subscribe());
  expect(state).toMatchObject({v:2,seal,window:{deadline:window.deadline}});
  const sealed = resume();
  expect(sealed.sealed).toBe(true);
  await expect(sealed.verify({...input,seal:"b".repeat(64)},async subscribe => subscribe())).rejects.toThrow("Publication changed since staging");
  expect(state).toMatchObject({seal});
  expect(publicationCursor.safeParse({v:2,source:"library",identity,window}).success).toBe(false);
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

function admittedTv(repo: TestStores) {
  const viewer = repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer" });
  const request = repo.tv.request(viewer.id, fixtureTvEntry(), {}, ["tvdb:7001"]);
  const { acquisition } = queueTvAcquisition(forTvAdmission(repo), request.requestId, "initial", request.episodeIds);
  return { acquisition, job: repo.jobs.getJob(acquisition.job_id!)!, episode: request.episodeIds[0]! };
}

async function observeTurns(ctx: Pick<Parameters<typeof observeOne>[0], "downloadNetworkAvailable">,
  watch: Parameters<typeof observeOne>[2], elapsed: (delay: number) => void, revokeOnProbe = false) {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const { job } = admittedTv(repo);
  const id = repo.jobs.getJobExecution(job.id)!.run_id;
  let now = Date.now();
  const ops = new OperationStore(db, () => {}, () => now);
  for (;;) {
    const claim = ops.claim(job.type, { id, concurrency: 1, leaseMs: 30_000 })!;
    const assertOperationActive = () => {
      if (ops.get(id)?.lease !== claim.lease) throw new Error("Lost claim");
    };
    const downloadNetworkAvailable = revokeOnProbe ? async () => { ops.cancel(id); return true; } : ctx.downloadNetworkAvailable;
    const turn = await acquisitionTurn(ops, claim, ({transferWait}) =>
      observeOne({ ...ctx, transferWait, assertOperationActive, downloadNetworkAvailable }, "watch", watch), () => now);
    if (!turn.parked) {
      ops.advance(claim, () => ({to:"done"}));
      return turn.result;
    }
    ops.advance(claim, () => turn.next);
    const row = ops.get(id)!;
    expect(row.status).toBe("waiting");
    elapsed(row.due_ms - now);
    now = row.due_ms;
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

async function plexTurns(ctx: Parameters<typeof plexSubscription>[0], input: {
  section:string; timing:{plexAttempts:number;plexRetryMs?:number}; failure:string;
  assertActive():void; isStaged():boolean; attempt(scan:boolean):Promise<boolean>;
}, expectedDelay?: number) {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const { job, acquisition, episode } = admittedTv(repo);
  const id = repo.jobs.getJobExecution(job.id)!.run_id;
  const ops = new OperationStore(db, () => {}, () => Date.now());
  const identity = { acquisitionId: acquisition.id, versionId: 2, configuration: "a".repeat(64), items: [episode] };
  const seal = "b".repeat(64);
  const start = Date.now();
  async function runTurn() {
    const claim = ops.claim(job.type, { id, concurrency: 1, leaseMs: 30_000 })!;
    const turn = await acquisitionTurn(ops, claim, ({publicationWait}) =>
      publicationWait.verify({
        ...input, ...plexSubscription(ctx,input.section,identity,input.timing), seal,
      }, subscribe => {
        const {scan} = subscribe();
        return activateVerified({
          transaction:commit => repo.jobs.transaction(commit),
          bindings:() => [{itemId:`tv:${acquisition.target_id}:${episode}`,identity:seal}],
          verify:async () => await input.attempt(scan) || "pending",
          pending:() => false,
          promote:() => true,
          unverified() { throw new Error("unexpected rejection"); },
        });
      }));
    ops.advance(claim, () => turn.parked ? turn.next : {to:"done"});
    return turn.parked;
  }
  setSystemTime(start);
  try {
    expect(await runTurn()).toBe(expectedDelay !== undefined);
    if (expectedDelay === undefined) return;
    const row = ops.get(id)!;
    expect(row).toMatchObject({ status: "waiting", stage: verificationStage });
    expect(row.due_ms - start).toBe(expectedDelay);
    expect(publicationCursor.parse(JSON.parse(row.state_json!))).toMatchObject({
      v: 2, source: "plex:" + input.section, identity, seal,
      window: { deadline: start + input.timing!.plexRetryMs! },
    });
    setSystemTime(row.due_ms);
    expect(await runTurn()).toBe(false);
  } finally {
    setSystemTime();
  }
}

test("durable Plex checks retry a missing path but never swallow a provider failure", async () => {
  const input = {section:"1",timing:{plexAttempts:2, plexRetryMs:5000},failure:"not yet",
    assertActive() {},isStaged:() => true};
  let reads = 0;
  await expect(plexTurns({}, {...input,attempt:async () => { reads++; return false; }}, 5000)).rejects.toThrow("not yet");
  expect(reads).toBe(2);
  await expect(plexTurns({}, {...input,attempt:async () => { throw new Error("offline"); }})).rejects.toThrow("offline");
  await plexTurns({}, {...input,attempt:async () => true});
});

for (const event of [true, false]) test("native publication rechecks the exact path via " + (event ? "early notification" : "timer"), async () => {
  const scans: boolean[] = [];
  let listener: (() => void) | undefined;
  await plexTurns({ onPlexChange(section, wake) {
    expect(section).toBe("15");
    expect(listener).toBeUndefined();
    listener = wake;
    return () => { listener = undefined; };
  } }, {
    section: "15", timing: { plexRetryMs: event ? 60_000 : 5, plexAttempts: 2 },
    assertActive() {}, isStaged: () => true, failure: "not verified",
    async attempt(scan) {
      expect(listener).toBeDefined();
      scans.push(scan);
      if (event) listener!();
      return scans.length === 2;
    },
  }, event ? 0 : 5);
  expect(scans).toEqual([true, false]);
  expect(listener).toBeUndefined();
});

test("a Plex notification is not a successful verification at the deadline", async () => {
  let removed = false;
  await expect(plexTurns({ onPlexChange(_section, wake) {
    wake();
    return () => { removed = true; };
  } }, {
    section: "16", timing: { plexAttempts: 1 }, failure: "not verified",
    assertActive() {}, isStaged: () => true, async attempt() { return false; },
  })).rejects.toThrow("not verified");
  expect(removed).toBe(true);
});
