import { createHash } from "node:crypto";
import { z } from "zod";

export type StoredTranscriptWord = {
  startMs: number;
  endMs: number;
  text: string;
  token: string;
};

export type StoredTranscriptUtterance = {
  startMs: number;
  endMs: number;
  text: string;
};

export type StoredTranscriptChunk = {
  index: number;
  startMs: number;
  durationMs: number;
  trimStartMs: number;
  trimEndMs: number;
  wordStartIndex: number;
  wordEndIndex: number;
  text: string;
};

export type StoredTranscriptPayload = {
  version: string;
  text: string;
  words: StoredTranscriptWord[];
  utterances?: StoredTranscriptUtterance[];
  chunks?: StoredTranscriptChunk[];
  rawText?: string;
  rawWords?: StoredTranscriptWord[];
};

export type EpubTextKind = "heading" | "body";

export type EpubWord = {
  text: string;
  token: string;
  kind?: EpubTextKind;
};

export type EpubChapterEntry = {
  id: string;
  title: string;
  href: string;
  text: string;
  words: EpubWord[];
  tokens: string[];
  wordCount: number;
  cumulativeWords: number;
  cumulativeRatio: number;
};


const time = z.number().nonnegative();
const chunkPlan = z.object({
  index: z.number().int().nonnegative(), startMs: time, durationMs: time,
  trimStartMs: time, trimEndMs: time,
});
const span = z.object({ startMs: time, endMs: time });
const ordered = (s: z.infer<typeof span>) => s.endMs >= s.startMs;
const word = span.extend({ token: z.string(), raw: z.string() }).refine(ordered);
const segment = span.extend({ text: z.string() }).refine(ordered);
const evidence = chunkPlan.extend({ words: z.array(word), segments: z.array(segment) });
export type TranscriptWord = z.infer<typeof word>;
export type TranscriptSegment = z.infer<typeof segment>;
export type TranscriptChunkPlan = z.infer<typeof chunkPlan>;
export type TranscribedChunk = Pick<z.infer<typeof evidence>, "words" | "segments">;
export type PersistedTranscriptChunk = TranscriptChunkPlan & {
  path: string;
  wordCount: number;
  segmentCount: number;
  source: "cache" | "new";
  // Earlier in-flight analyses saved only the plan and counts.
  digest?: string;
};

export const chunkDigest = (json: string) => createHash("sha256").update(json).digest("hex");

export function checkChunk(json: string, plan: TranscriptChunkPlan | PersistedTranscriptChunk): TranscribedChunk {
  const checked = evidence.safeParse(JSON.parse(json));
  if (!checked.success) throw new Error("Invalid transcript chunk");
  const { words, segments, ...actual } = checked.data;
  if (actual.index !== plan.index || actual.startMs !== plan.startMs || actual.durationMs !== plan.durationMs ||
      actual.trimStartMs !== plan.trimStartMs || actual.trimEndMs !== plan.trimEndMs)
    throw new Error("Transcript chunk is for a different interval");
  if ("wordCount" in plan && (words.length !== plan.wordCount || segments.length !== plan.segmentCount ||
      (plan.digest !== undefined && chunkDigest(json) !== plan.digest)))
    throw new Error("Transcript chunk changed after analysis");
  return { words, segments };
}
