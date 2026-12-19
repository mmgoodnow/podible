import { expect, test } from "bun:test";
import { discoverFeed, type FeedMatch } from "@podible/engine/feed";

type Target = { id: number; media: string };
const items = Array.from({ length: 51 }, (_, i) => ({ id: i + 1, media: "recording" }));
const entries = [{ result: { mediaType: "recording" } }];

test("retained routing commits one effect per item and release before a later batch fails", async () => {
  const effects: number[] = [];
  await expect(discoverFeed<Target, Target & FeedMatch>({
    entries, items, reference: row => row,
    async match(batch) {
      if (batch.includes(items[50])) throw new Error("second batch unavailable");
      return batch.flatMap(item => [
        { ...item, reason: "same work", releaseIndexes: [0, 0] },
        { ...item, reason: "also retained", releaseIndexes: [0], reuseOnly: true },
      ]);
    },
    reuse: item => effects.push(item.id),
  })).rejects.toThrow("second batch unavailable");
  expect(effects).toEqual(items.slice(0, 50).map(item => item.id));
});

test("an invalid retained match cannot partially dispatch its batch", async () => {
  const effects: number[] = [];
  await expect(discoverFeed<Target, Target & FeedMatch>({
    entries, items, reference: row => row,
    async match() {
      return [items[0], items[50]].map(item => ({ ...item, reason: "same work", releaseIndexes: [0] }));
    },
    reuse: item => effects.push(item.id),
  })).rejects.toThrow("unknown scope/release");
  expect(effects).toEqual([]);
});
