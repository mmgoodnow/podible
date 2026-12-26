import type { Database } from "bun:sqlite";
import assert from "node:assert/strict";
import { join } from "node:path";
import type { Decision, Event } from "@podible/engine/values/engine";
import { journal } from "@podible/lifecycle/engine-journal";
import { inspectMetainfo } from "../../src/media/metainfo";
import { assertSelection } from "../../scripts/stage-0b/architecture/observations";

type Runs = Parameters<typeof assertSelection>[0];
export type Variation = keyof Runs;
export type ReplayInput = {
  id: string;
  turn: number;
  rows: ReturnType<ReturnType<typeof journal>["read"]>;
};
export type Capture = {
  observation: Runs["original"];
  replayed: number;
  release: string;
};

async function isolated(variant: Variation, bytes: string): Promise<Capture> {
  const child = Bun.spawn([process.execPath, join(import.meta.dir, "lifecycle-replay-child.ts"), variant], {
    stdin: new Blob([bytes]), stdout: "pipe", stderr: "pipe",
  });
  const [exit, output, errors] = await Promise.all([
    child.exited, new Response(child.stdout).text(), new Response(child.stderr).text(),
  ]);
  assert.equal(exit, 0, "Replay failed for " + variant + "\n" + errors);
  return JSON.parse(output);
}

// The journal must contain both the original choice and the resulting metadata.
// Verify that external receipt before asking any child process to replay a choice.
export async function replay(db: Database, jobId: number) {
  const generation = db.query<{generation: number | null}, [number]>(
    "SELECT MAX(generation) AS generation FROM lifecycle_engine_events WHERE job_id=?"
  ).get(jobId)?.generation;
  assert(generation != null, "Missing committed lifecycle journey");
  const rows = journal(db, jobId, generation).read();
  assert(rows.length && rows.every((r, i) => r.turn === i && r.decision), "Incomplete lifecycle journal");
  const turn = rows.findIndex(row => {
    const event: Event = JSON.parse(row.event);
    return event.kind === "receipt" && event.receipt.result.kind === "listings-read";
  });
  assert(turn > 0 && turn + 1 < rows.length, "Missing pre-selection checkpoint");
  const selection: Decision = JSON.parse(rows[turn].decision!);
  const [intent] = selection.effects;
  assert(selection.effects.length === 1 && intent.action.kind === "get-file-list", "Missing original metadata choice");
  const metadata = rows[turn + 1];
  const delivered: Event = JSON.parse(metadata.event);
  assert(delivered.kind === "receipt" && delivered.receipt.intent === intent.id && metadata.metainfo,
    "Missing external metadata receipt");
  const result = delivered.receipt.result;
  assert(result.kind === "file-list" && result.input.key.release === intent.action.release);
  const actual = inspectMetainfo(metadata.metainfo);
  assert.equal(result.input.key.revision, actual.infoHash);
  assert.deepEqual(result.input.members, actual.files.map((f, index) => ({ index, bytes: f.size })));

  // Event replay does not access the client, filesystem or raw torrent data.
  const input: ReplayInput = { id: jobId + ":" + generation, turn, rows: rows.map(r => ({ ...r, metainfo: null })) };
  const wire = JSON.stringify(input);
  const variants = ["original", "unplugged", "reversed", "renamed", "permuted", "excluded"] as const;
  const captures = await Promise.all(variants.map(v => isolated(v, wire)));
  const runs = Object.fromEntries(variants.map((v, i) => [v, captures[i].observation])) as Runs;
  assert.equal(captures[0].release, intent.action.release);
  assert.equal(captures[1].replayed, rows.length - turn);
  assertSelection(runs);
  const processes = captures.map(r => r.observation.process);
  assert.equal(new Set(processes).size, variants.length, "Reused a lifecycle replay process");
  return { format: runs.original.format, jobId, generation, turns: rows.length, replayed: captures[1].replayed,
    variants: [...variants], releases: Object.fromEntries(variants.map((v, i) => [v, captures[i].release])), processes };
}
