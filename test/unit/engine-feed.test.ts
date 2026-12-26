import { expect, test } from "bun:test";
import type { TargetProgress } from "../../src/media/backfill-progress";
import type { BookFeedMatcher } from "../../src/library/feed-identity";
import { advanceBackfill } from "../../src/worker/backfill-operation";

// Replay the worker's retained-page operation with the real identity and
// reference checks. Only the matcher, stored facts and queue are stand-ins.
function backfill(matchBooks: BookFeedMatcher) {
  const effects: number[] = [];
  const unused = (): never => { throw Error("Unexpected service call"); };
  const scope = {media:"audio" as const,targetId:1};
  const progress: TargetProgress = {
    scope, title: "Atlas", retainedDone:false, retainedQueued:0, retainedSkipped:0, providers:[],
  };
  const receipts = new Map<string, {queued:number; skipped:number}>();
  const run = () => advanceBackfill({
    matching: {
      book: () => ({title:"Atlas",author:"Taylor",language:null}), matchBooks,
      movie:unused, matchMovies:unused, series:unused, matchSeries:unused,
    },
    eligible: () => true, progress: () => progress,
    update: (_, change) => change(progress),
    inventory: () => ({ targets: [{scope,title:"Atlas",query:"Atlas"}], throughId:51 }),
    receipt: key => receipts.get(key) ?? null,
    record(key, _, ids, count) {
      effects.push(...ids);
      const result = {queued:ids.length, skipped:count-ids.length};
      receipts.set(key,result);
      return result;
    },
    retained(mediaType, after, through) {
      return Array.from({length:Math.min(25,through-after)}, (_,i) => ({
        id:after+i+1,
        result:{ mediaType, title:"Atlas", provider:"source", raw:{}, sizeBytes:100, seeders:1, infoHash:null },
      }));
    },
  }, undefined);
  return { effects, run };
}

test("retained routing commits one effect per item and release before a later batch fails", async () => {
  let interrupted = false;
  const {effects, run} = backfill(async ({ releases }) => {
    if (releases.length === 1 && !interrupted) {
      interrupted = true;
      throw Error("third batch unavailable");
    }
    const releaseIndexes = releases.flatMap((_,i) => [i, i]);
    const match = {bookId:1,media:"audio" as const,reason:"same work",releaseIndexes};
    return [match,match];
  });
  await expect(run()).rejects.toThrow("third batch unavailable");
  expect(effects).toEqual(Array.from({length:50},(_,i) => i+1));
  await run();
  expect(effects).toEqual(Array.from({length:51},(_,i) => i+1));
});

test("an invalid retained match cannot partially dispatch its batch", async () => {
  const {effects, run} = backfill(async () =>
    [1,51].map(bookId => ({bookId,media:"audio",reason:"same work",releaseIndexes:[0]})));
  await expect(run()).rejects.toThrow("unknown scope/release");
  expect(effects).toEqual([]);
});
