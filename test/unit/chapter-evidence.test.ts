import { expect, test } from "bun:test";
import { checkChunk, chunkDigest, type PersistedTranscriptChunk } from "../../src/library/chapter-evidence";

const plan = { index: 3, startMs: 5000, durationMs: 1000, trimStartMs: 200, trimEndMs: 100 };
const words = [{ startMs: 200, endMs: 350, raw: "A", token: "a" }];
const json = JSON.stringify({ ...plan, words, segments: [] });
const saved: PersistedTranscriptChunk = { ...plan, path: "", source: "cache", wordCount: 1, segmentCount: 0 };

test("chunk admission and resume check the same evidence, including old receipts without a digest", () => {
  expect(checkChunk(json, plan)).toEqual({ words, segments: [] });
  expect(checkChunk(json, saved)).toEqual({ words, segments: [] });
  expect(() => checkChunk(json, { ...saved, index: 4 })).toThrow("interval");
  expect(() => checkChunk(json, { ...saved, wordCount: 0 })).toThrow("changed");
  expect(() => checkChunk(json.replace("350", "10"), plan)).toThrow("Invalid");
  expect(() => checkChunk(json.replace("A", "B"), { ...saved, digest: chunkDigest(json) })).toThrow("changed");
});
