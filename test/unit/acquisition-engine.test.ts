import { expect, test } from "bun:test";
import { acquire, importVersion, receiveDownload, registerRelease, type Alternatives } from "@podible/engine/acquisition";
import { acquisitionRoot, formatJobs, libraryFormats, managedRoots, type LibraryFormat } from "../../src/media/formats";
import { isMediaJob } from "../../src/worker/media-adapters";
import { managedPaths } from "../../src/media/managed-storage";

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
    attempts: [1, 2, 3],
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
        return input.id === 1 ? "retry" as const : inspected;
      },
    });
    expect(events).toEqual([
      "select1", "attach1", "download1", "inspect1",
      "select2", "attach2", "download2", "inspect2", "claim2", "publish2",
    ]);
  });
}

test("a newly available pack gets priority; scoped recovery replaces only future attempts", async () => {
  const events: string[] = [];
  const adapter = example("tv", events);
  await acquire({
    ...adapter,
    async select(id: number, next: Alternatives<number>) {
      if (id === 1) next.insert(4, 5);
      if (id === 5) next.replace(6);
      events.push("check" + id);
      return "retry" as const;
    },
  });
  expect(events).toEqual(["check1", "check4", "check5", "check6", "exhausted"]);
  expect(adapter.attempts).toEqual([1, 2, 3]);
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
  const adapter = { ...example("movie", events), async attach() { return "retry" as const; } };
  expect(await registerRelease(adapter, { id: 1 }, "new")).toBe("retry");
  await expect(registerRelease(adapter, { id: 1 }, "reconcile")).rejects.toThrow("Cannot reconcile pending registration");
  expect(events).toEqual([]);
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
  const { items, assertActive, attempts, select, exhausted, download, inspect, claim, publish } = example("audio", events);
  const scope = { items, assertActive };
  await acquire({
    ...scope, attempts, select, exhausted,
    async enqueueDownloads({ id }) {
      if (id === 2) return "retry" as const;
      events.push("queue" + id);
      return "queued" as const;
    },
  });
  expect(events).toEqual(["select1", "queue1", "select2", "select3", "queue3"]);
  events.length = 0;
  await receiveDownload({
    ...scope, download,
    async enqueueImport({ id }) { events.push("handoff" + id); return "done"; },
  }, { id: 3 });
  expect(events).toEqual(["download3", "handoff3"]);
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
