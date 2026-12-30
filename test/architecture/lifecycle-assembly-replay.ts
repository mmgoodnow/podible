import assert from "node:assert/strict";
import type { Database } from "bun:sqlite";
import type { journal } from "@podible/lifecycle/engine-journal";
import type { Decision, Event, Facts, Input } from "@podible/engine/values/engine";
import { assertData } from "../../scripts/stage-0b/architecture/observations";

type Key = { acquisitionId: string };
type Journey = Key & { rows: ReturnType<ReturnType<typeof journal>["read"]> };
type LibraryRow = { id: number; state: string; event_id: string; at: string; event: string; decision: string };
type ReplayInput = { journeys: Journey[]; libraryRows: LibraryRow[]; reverseFeedProfiles: boolean };
type Summary = { process: number; library: { id: number; original: Decision; reversed?: Decision }[]; journals: (Key & {
  format: string; turns: number; replayed: number; listingsRead: number;
  adds: number; activated: string[]; remainingItems: readonly string[]; delivered: number; phase: "waiting" | "satisfied";
})[] };

export async function assertAssemblyReplay(db: Database, reverseFeedProfiles = false): Promise<Summary> {
  const { journal } = await import("@podible/lifecycle/engine-journal");
  const keys = db.query<Key, []>(`SELECT DISTINCT acquisition_id AS acquisitionId
    FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL ORDER BY acquisition_id`).all();
  const journeys: Journey[] = keys.map(key => {
    const rows = journal(db, key.acquisitionId).read();
    assert(rows.every((r, i) => r.turn === i && r.decision), "Incomplete lifecycle journal");
    return { ...key, rows: rows.map(row => ({ ...row, metainfo: null })) };
  });
  // Decision history is independent of the executor. Exercise every entry,
  // including a library that has never opened an acquisition.
  const libraryRows = db.query<LibraryRow, []>(`SELECT id,state,event_id,at,event,decision
    FROM lifecycle_engine_events WHERE acquisition_id IS NULL ORDER BY id`).all();
  assert(keys.length || libraryRows.length, "No committed lifecycle history");
  const total = db.query<{ rows: number; ids: number }, []>(`SELECT COUNT(*) AS rows,
    COUNT(DISTINCT event_id) AS ids FROM lifecycle_engine_events`).get()!;
  assert.equal(total.ids, total.rows, "Missing or reused event identity");
  assert.equal(total.rows, libraryRows.length + journeys.reduce((n, j) => n + j.rows.length, 0));
  const child = Bun.spawn([process.execPath, import.meta.path], {
    stdin: new Blob([JSON.stringify({ journeys, libraryRows, reverseFeedProfiles } satisfies ReplayInput)]),
    stdout: "pipe", stderr: "pipe", timeout: 20_000,
  });
  const [code, out, error] = await Promise.all([
    child.exited, new Response(child.stdout).text(), new Response(child.stderr).text(),
  ]);
  assert.equal(code, 0, "Assembly replay failed\n" + error);
  const summary: Summary = JSON.parse(out);
  assert.equal(summary.process, child.pid);
  assert.notEqual(summary.process, process.pid);
  assert.deepEqual(summary.journals.map(({ acquisitionId }) => ({ acquisitionId })), keys);
  assert.deepEqual(summary.library.map(({ id }) => id), libraryRows.map(({ id }) => id));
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
  const { restore } = await import("../../src/runtime/lifecycle-session");
  const { step, apply } = await import("@podible/engine/step");
  const { journeys, libraryRows, reverseFeedProfiles }: ReplayInput = JSON.parse(await Bun.stdin.text());
  const summary: Summary = { process: process.pid, journals: [], library: [] };
  // Replay each stored observation with the same reducer. A receipt must
  // see exactly the state computed here, not a rewritten expected answer.
  const expecting = new Map<string, Facts>();
  for (const row of libraryRows) {
    const state: Facts = JSON.parse(row.state);
    const event: Event = JSON.parse(row.event);
    const input: Input = { id: row.event_id, at: row.at, event };
    assert(state && input.id && row.decision, "Incomplete library event");
    if (event.kind === "receipt") {
      const expected = expecting.get(event.receipt.intent);
      assert(expected, "No committed instruction for " + event.receipt.intent);
      assert.deepEqual(state, expected, "Persisted facts differed before " + input.id);
      expecting.delete(event.receipt.intent);
    }
    const original = step(state, input);
    assertData(original);
    assert.deepEqual(original, JSON.parse(row.decision), "Library replay diverged at " + input.id);
    const next = apply(state, original);
    for (const effect of original.effects) {
      assert(!expecting.has(effect.id), "Instruction identity reused");
      expecting.set(effect.id, next);
    }
    const reversed = reverseFeedProfiles && state.policy ? step({ ...state, policy: { ...state.policy,
      profiles: state.policy.profiles.map(({ item, profile }) => ({
        item, profile: { ...profile, tiers: [...profile.tiers].reverse() },
      })),
    } }, input) : undefined;
    summary.library.push({ id: row.id, original, reversed });
  }
  assert.equal(expecting.size, 0, "A library instruction did not finish");
  for (const { acquisitionId, rows } of journeys) {
    const id = acquisitionId;
    const replayed: Journey["rows"] = [];
    const activated: string[] = [];
    let listingsRead = 0, adds = 0, delivered = 0;
    // Rebuild from the decisions computed in this process. The expected
    // decisions are used only for comparison and never fed back to restore.
    for (const row of rows) {
      const { state, input } = restore(id, [...replayed, { ...row, decision: null }]);
      assert.equal(input.id, row.event_id, "Restore lost the persisted event ID");
      if (input.event.kind === "batch" && input.event.reading) listingsRead++;
      if (input.event.kind === "receipt") {
        const { result } = input.event.receipt;
        if (result.kind === "listings-read" || (result.kind === "discovery" && result.reading)) listingsRead++;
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
    const reused = !adds && activated.length>0 && activated.every(item=>{
      const version=state.versions.find(v=>v.item===item && v.status==="active");
      const source=version?.reusedFrom;
      return source && state.local?.some(l=>!l.blocked && l.publication===source.publication &&
        l.revision===source.revision && l.version.item===source.item &&
        JSON.stringify(l.version.content)===JSON.stringify(version.content)) &&
        state.publications.some(p=>p.version===version.id && p.result.kind==="ready");
    });
    assert(reused || listingsRead > 0 || state.receipts.some(({ result }) =>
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
      if (state.importGrant) {
        assert.equal(state.importGrant.owner, id, "Independent grant belongs to another acquisition");
        requested.add(state.importGrant.item);
      }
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
    summary.journals.push({ acquisitionId, format: state.catalog.items[0].format,
      turns: rows.length, replayed: replayed.length, listingsRead, adds, activated, remainingItems, delivered, phase });
  }
  assert.deepEqual(violations, []);
  assert.deepEqual(Object.keys(require.cache).filter(path => forbidden.test(path)), []);
  process.stdout.write(JSON.stringify(summary));
}
