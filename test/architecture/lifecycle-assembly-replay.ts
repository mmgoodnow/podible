import assert from "node:assert/strict";
import type { Database } from "bun:sqlite";
import type { journal } from "@podible/lifecycle/engine-journal";
import type { FeedDecision, FeedInput, FeedState } from "@podible/engine/values/engine";
import { assertData } from "../../scripts/stage-0b/architecture/observations";

type Key = { jobId: number; generation: number };
type Journey = Key & { rows: ReturnType<ReturnType<typeof journal>["read"]> };
type FeedRow = { id: number; state: string; input: string; decision: string };
type ReplayInput = { journeys: Journey[]; feedRows: FeedRow[]; reverseFeedProfiles: boolean };
type Summary = { process: number; feed: { id: number; original: FeedDecision; reversed?: FeedDecision }[]; journals: (Key & {
  format: string; turns: number; replayed: number; listingsRead: number;
  adds: number; activated: string[]; remainingItems: readonly string[]; delivered: number; phase: "waiting" | "satisfied";
})[] };

export async function assertAssemblyReplay(db: Database, reverseFeedProfiles = false): Promise<Summary> {
  const { journal } = await import("@podible/lifecycle/engine-journal");
  const keys = db.query<Key, []>(`SELECT DISTINCT job_id AS jobId, generation
    FROM lifecycle_engine_events ORDER BY job_id, generation`).all();
  assert(keys.length, "No committed lifecycle journals");
  const journeys: Journey[] = keys.map(key => {
    const rows = journal(db, key.jobId, key.generation).read();
    assert(rows.every((r, i) => r.turn === i && r.decision), "Incomplete lifecycle journal");
    return { ...key, rows: rows.map(row => ({ ...row, metainfo: null })) };
  });
  const feedRows = db.query<FeedRow, []>("SELECT id,state,input,decision FROM lifecycle_engine_feed_decisions ORDER BY id").all();
  const child = Bun.spawn([process.execPath, import.meta.path], {
    stdin: new Blob([JSON.stringify({ journeys, feedRows, reverseFeedProfiles } satisfies ReplayInput)]),
    stdout: "pipe", stderr: "pipe", timeout: 20_000,
  });
  const [code, out, error] = await Promise.all([
    child.exited, new Response(child.stdout).text(), new Response(child.stderr).text(),
  ]);
  assert.equal(code, 0, "Assembly replay failed\n" + error);
  const summary: Summary = JSON.parse(out);
  assert.equal(summary.process, child.pid);
  assert.notEqual(summary.process, process.pid);
  assert.deepEqual(summary.journals.map(({ jobId, generation }) => ({ jobId, generation })), keys);
  assert.deepEqual(summary.feed.map(({ id }) => id), feedRows.map(({ id }) => id));
  return summary;
}

if (import.meta.main) {
  // Only saved observations may enter the replay. Install traps before loading
  // the engine or restoring the first state. No database or torrent bytes cross.
  const forbidden = /\/(?:engine-readers\/|engine\/values\/reading\.|worker\/lifecycle\/(?:readers|providers|effects)\.|fixtures\/album-family\/|node_modules\/(?:openai|@openai|@ai-sdk|ai)\/)/;
  const violations: string[] = [];
  const fail = (path: string): never => {
    violations.push(path);
    throw Error("Forbidden assembly replay dependency " + path);
  };
  Bun.plugin({ name: "assembly-replay", setup(build) {
    build.onLoad({ filter: forbidden }, ({ path }) => fail(path));
  } });
  Object.defineProperty(globalThis, "fetch", { value: () => fail("fetch") });
  const { restore } = await import("../../src/worker/lifecycle/session");
  const { step } = await import("@podible/engine/step");
  const { journeys, feedRows, reverseFeedProfiles }: ReplayInput = JSON.parse(await Bun.stdin.text());
  const summary: Summary = { process: process.pid, journals: [], feed: [] };
  // Rejected evidence has no acquisition journal. Replay its own committed
  // observation, then change just the tiers using the exact same reading.
  for (const row of feedRows) {
    const state: FeedState = JSON.parse(row.state);
    const input: FeedInput = JSON.parse(row.input);
    assert.equal(input.event.kind, "consider");
    const original = step(state, input);
    assertData(original);
    assert.deepEqual(original, JSON.parse(row.decision), "Feed replay diverged at " + row.id);
    const reversed = reverseFeedProfiles ? step({ ...state, policy: { ...state.policy,
      profiles: state.policy.profiles.map(({ item, profile }) => ({
        item, profile: { ...profile, tiers: [...profile.tiers].reverse() },
      })),
    } }, input) : undefined;
    summary.feed.push({ id: row.id, original, reversed });
  }
  for (const { jobId, generation, rows } of journeys) {
    const id = jobId + ":" + generation;
    const replayed: Journey["rows"] = [];
    const activated: string[] = [];
    let listingsRead = 0, adds = 0, delivered = 0;
    // Rebuild from the decisions computed in this process. The expected
    // decisions are used only for comparison and never fed back to restore.
    for (const row of rows) {
      const { state, input } = restore(id, [...replayed, { ...row, decision: null }]);
      if (input.event.kind === "receipt") {
        const { result } = input.event.receipt;
        if (result.kind === "listings-read") listingsRead++;
        if (result.kind === "delivered") delivered++;
      }
      const actual = step(state, input);
      assertData(actual);
      assert.deepEqual(actual, JSON.parse(row.decision!), "Replay diverged at " + id + ":" + row.turn);
      for (const c of actual.changes) if (c.kind === "activate") activated.push(c.item);
      for (const effect of actual.effects) if (effect.action.kind === "add") adds++;
      replayed.push({ ...row, decision: JSON.stringify(actual) });
    }
    const { state, last, input } = restore(id, replayed);
    assert(listingsRead > 0 || state.receipts.some(({ result }) =>
      result.kind === "discovery" && result.search.status === "empty"), "Missing discovery evidence");
    assert.equal(last?.effects.length, 0, "Unobserved final effect");
    const acquisition = state.acquisitions.at(-1);
    assert(acquisition, "Missing acquisition");
    const phase = acquisition.phase;
    assert(phase === "satisfied" || phase === "waiting", "Journal did not settle");
    const remainingItems = acquisition.remainingItems ?? [];
    if (phase === "satisfied") {
      const requested = new Set(state.demands.filter(d => d.state === "wanted" && state.catalog.items.some(i =>
        i.id === d.item && (!i.eligibleAt || i.eligibleAt <= input.at))).map(d => d.item));
      const active = state.versions.filter(v => v.status === "active");
      assert.deepEqual([...active.map(v => v.item), ...remainingItems].sort(), [...requested].sort(),
        "Active and handed-off items must partition the eligible request exactly");
      if (remainingItems.length) {
        assert(activated.length > 0 && active.every(v => v.content.kind === "whole"), "Invalid partial activation");
      }
    } else {
      assert.equal(remainingItems.length, 0, "Waiting acquisitions cannot hand off coverage");
      assert(state.wakes.some(w => w.why === "retry"), "A known gap has no retry");
      assert.equal(activated.length, 0, "Activated incomplete coverage");
    }
    summary.journals.push({ jobId, generation, format: state.catalog.items[0].format,
      turns: rows.length, replayed: replayed.length, listingsRead, adds, activated, remainingItems, delivered, phase });
  }
  assert.deepEqual(violations, []);
  assert.deepEqual(Object.keys(require.cache).filter(path => forbidden.test(path)), []);
  process.stdout.write(JSON.stringify(summary));
}
