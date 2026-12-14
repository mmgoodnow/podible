import { expect, test } from "bun:test";
import type { TorrentSnapshot } from "../../src/media/torrent-client";
import { publishWhenVerified, waitForTorrentCompletion } from "../../src/worker/media-completion";
import type { WorkerContext } from "../../src/worker/context";
import { downloadNetworkProbe } from "../../src/worker/download-network";

test("an initial check queues one deferred start before waiting for download completion", async () => {
  const ref = { clientId: "fixture", nativeId: "a".repeat(40) };
  const snapshot: TorrentSnapshot = {
    ref, location: { rootId: "tv", relativePath: "fixture" }, state: "checking", complete: false,
    bytesDone: 0, sizeBytes: 100, downloadBytesPerSecond: 0, observedAt: new Date().toISOString(), message: null,
  };
  const steps = new Map<string, unknown>();
  let started = 0, inspections = 0, waits = 0;
  const ctx: Pick<WorkerContext, "execution"> = { execution: {
    key: "fixture", assertActive() {},
    async sleep() { throw new Error("Completion must not poll"); },
    armCompletion() {}, clearCompletion() {},
    async run<T>(name: string, effect: () => T | Promise<T>): Promise<T> {
      if (!steps.has(name)) steps.set(name, await effect());
      return steps.get(name) as T;
    },
    async waitForCompletion() {
      expect(started).toBe(1);
      if (++waits === 1) throw new Error("Simulated process stop while waiting");
      return true;
    },
  } };
  const run = () => waitForTorrentCompletion(ctx, "fixture", {
    ref, location: snapshot.location, stallMs: 10_000,
    observe: async () => ++inspections === 1 ? snapshot : { ...snapshot, state: "seeding", bytesDone: 100, complete: true },
    resume: async () => { throw new Error("Immediate resume cannot run during verification"); },
    resumeWhenStable: async () => { started++; },
  });

  await expect(run()).rejects.toThrow("Simulated process stop");
  expect((await run()).complete).toBe(true);
  expect(started).toBe(1);
  expect(inspections).toBe(2);
});

const base: TorrentSnapshot = {
  ref: { clientId: "fixture", nativeId: "b".repeat(40) }, location: { rootId: "books", relativePath: "fixture" },
  bytesDone: 0, sizeBytes: 100, state: "downloading", complete: false, downloadBytesPerSecond: 0,
  message: "Tracker unavailable", errorKind: "tracker", observedAt: "2026-01-01T00:00:00Z",
};

for (const mode of ["event", "poll", "shared"] as const) {
  function simulate(samples: Partial<TorrentSnapshot>[], network: boolean[]) {
    let time = Date.parse(base.observedAt), armed = false;
    const delays: number[] = [];
    const wait = async (_name: string, delay: number) => {
      delays.push(delay);
      time += delay;
      armed = false;
    };
    const execution: NonNullable<WorkerContext["execution"]> = {
      key: "fixture", assertActive() {}, run: async (_name, work) => work(), sleep: wait,
      ...(mode === "event" ? {
        armCompletion() { armed = true; }, clearCompletion() { armed = false; },
        async waitForCompletion(name: string, delay: number) { await wait(name, delay); return false; },
      } : {}),
    };
    const result = waitForTorrentCompletion({ execution, downloadNetworkAvailable: async () => {
      if (!network.length) throw new Error("Unexpected network probe");
      return network.shift()!;
    } }, "watch", {
      ref: base.ref, location: base.location, stallMs: 10_000, pollMs: 10_000,
      initial: mode === "shared" ? { ...base, ...samples.shift() } : undefined,
      observe: async () => {
        expect(armed).toBe(mode === "event");
        if (!samples.length) throw new Error("Unexpected observation");
        return { ...base, ...samples.shift(), observedAt: new Date(time).toISOString() };
      },
      resume: async () => { throw new Error("Should not resume"); },
    });
    return { result, delays, armed: () => armed };
  }
  test(`${mode}: tracker warning waits; progress renews the stall window, not the 24-hour deadline`, async () => {
    const run = simulate([{}, { bytesDone: 10 }, { bytesDone: 10 }], [true]);
    expect((await run.result).complete).toBe(false);
    expect(run.delays).toEqual([10_000, 10_000]);
    expect(run.armed()).toBe(false);
  });
  test(`${mode}: storage errors retain the download and disarm the listener`, async () => {
    const run = simulate([{ complete: true, errorKind: "storage" }], []);
    await expect(run.result).rejects.toThrow("storage error");
    expect(run.armed()).toBe(false);
  });
  test(`${mode}: outages defer recovery and allow reconnection before another stall`, async () => {
    const run = simulate([{}, {}, {}, {}, { complete: true, bytesDone: 100 }], [false, false, true]);
    expect((await run.result).complete).toBe(true);
    expect(run.delays).toEqual([10_000, 60_000, 60_000, 10_000]);
    expect(run.armed()).toBe(false);
  });
  test(`${mode}: don't write to a seed-only registration or trust a moved download`, async () => {
    expect((await simulate([{ state: "inactive", seedOnly: true }], []).result).complete).toBe(false);
    await expect(simulate([{ complete: true, location: { ...base.location, relativePath: "other" } }], []).result)
      .rejects.toThrow("identity or layout");
  });
}

test("a storage error retries the client read rather than persisting a failed snapshot", async () => {
  let reads = 0;
  const saved = new Map<string, unknown>();
  const execution: NonNullable<WorkerContext["execution"]> = {
    key: "test", assertActive() {}, async sleep() { throw new Error("Unexpected sleep"); },
    async run<T>(name: string, work: () => T | Promise<T>) {
      if (!saved.has(name)) saved.set(name, await work());
      return saved.get(name) as T;
    },
  };
  const run = () => waitForTorrentCompletion({ execution }, "retry", {
    ref: base.ref, location: base.location,
    observe: async () => ++reads === 1 ? { ...base, errorKind: "storage" } : { ...base, complete: true },
  });
  await expect(run()).rejects.toThrow("storage error");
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

for (const legacy of [true, false]) test("retry observes Plex after the final scan, saved negative: " + legacy, async () => {
  const steps = new Map<string, unknown>();
  if (legacy) steps.set("movie:publish:0", false);
  const ctx: Pick<WorkerContext, "execution"> = { execution: {
    key: "test", assertActive() {}, async sleep() { throw new Error("unexpected wait"); },
    async run<T>(name: string, effect: () => T | Promise<T>): Promise<T> {
      if (!steps.has(name)) steps.set(name, await effect());
      return steps.get(name) as T;
    },
  } };
  let scans = 0;
  const retry = () => publishWhenVerified(ctx, "movie", {
    section: "1", timing: { plexAttempts: 1 }, failure: "not yet",
    assertActive() {}, isStaged: () => true,
    async attempt() { return ++scans === 2; },
  });
  await expect(retry()).rejects.toThrow("not yet");
  await retry();
  await retry();
  expect(scans).toBe(2);
});

for (const event of [true, false]) test("native publication rechecks the exact path via " + (event ? "early notification" : "timer"), async () => {
  const scans: boolean[] = [];
  let listener: (() => void) | undefined;
  await publishWhenVerified({ onPlexChange(section, wake) {
    expect(section).toBe("15");
    expect(listener).toBeUndefined();
    listener = wake;
    return () => { listener = undefined; };
  } }, "movie", {
    section: "15", timing: { plexRetryMs: event ? 60_000 : 5, plexAttempts: 2 },
    assertActive() {}, isStaged: () => true, failure: "not verified",
    async attempt(scan, pending) {
      expect(pending).toBe(true);
      scans.push(scan);
      if (event) listener!();
      return scans.length === 2;
    },
  });
  expect(scans).toEqual([true, false]);
  expect(listener).toBeUndefined();
});

test("a Plex notification is not a successful verification at the deadline", async () => {
  let removed = false;
  await expect(publishWhenVerified({ onPlexChange(_section, wake) {
    wake();
    return () => { removed = true; };
  } }, "tv", {
    section: "16", timing: { plexAttempts: 1 }, failure: "not verified",
    assertActive() {}, isStaged: () => true, async attempt() { return false; },
  })).rejects.toThrow("not verified");
  expect(removed).toBe(true);
});
