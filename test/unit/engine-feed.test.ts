import { expect, test } from "bun:test";
import type { TargetProgress } from "../../src/media/backfill-progress";
import { advanceBackfill } from "../../src/worker/backfill-operation";

// Replay retained batches at the ledger boundary. The worker always passes
// references to the shared reader, never a family-specific matching service.
function backfill(beforeCommit:(ids:number[])=>void, invalid=false) {
  const effects: number[] = [];
  const scope = {media:"audio" as const,targetId:1};
  const progress: TargetProgress = {
    scope, title: "Atlas", retainedDone:false, retainedQueued:0, retainedSkipped:0, providers:[],
  };
  const receipts = new Map<string, {queued:number; skipped:number}>();
  const run = () => advanceBackfill({
    progress: () => progress,
    update: (_, change) => change(progress),
    inventory: () => ({ targets: [{scope,title:"Atlas",query:"Atlas"}], throughId:51 }),
    receipt: key => receipts.get(key) ?? null,
    record(key, _, ids, count) {
      beforeCommit(ids);
      effects.push(...ids);
      const result = {queued:ids.length, skipped:count-ids.length};
      receipts.set(key,result);
      return result;
    },
    retained(mediaType, after, through) {
      return Array.from({length:Math.min(25,through-after)}, (_,i) => ({
        id:invalid && i===24 ? -1 : after+i+1,
        result:{ mediaType, title:"Atlas", provider:"source", raw:{}, sizeBytes:100, seeders:1, infoHash:null },
      }));
    },
  }, undefined);
  return { effects, run };
}

test("retained routing commits one effect per item and release before a later batch fails", async () => {
  let interrupted = false;
  const {effects, run} = backfill(ids => {
    if (ids.length === 1 && !interrupted) {
      interrupted = true;
      throw Error("third batch unavailable");
    }
  });
  await expect(run()).rejects.toThrow("third batch unavailable");
  expect(effects).toEqual(Array.from({length:50},(_,i) => i+1));
  await run();
  expect(effects).toEqual(Array.from({length:51},(_,i) => i+1));
});

test("an invalid retained entry cannot partially dispatch its batch", async () => {
  const {effects, run} = backfill(()=>{},true);
  await expect(run()).rejects.toThrow("unknown scope/release");
  expect(effects).toEqual([]);
});
