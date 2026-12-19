export type TranscriptUtterance = {
  startMs: number;
  endMs: number;
  text: string;
};

export type TranscriptWord = {
  startMs: number;
  endMs: number;
  text: string;
};

export function wordsToTranscriptUtterances(words: TranscriptWord[]): TranscriptUtterance[] {
  const sorted = [...words]
    .filter((word) => Number.isFinite(word.startMs) && Number.isFinite(word.endMs) && word.text.trim())
    .sort((a, b) => a.startMs - b.startMs);
  const utterances: TranscriptUtterance[] = [];
  let current: TranscriptWord[] = [];

  const flush = () => {
    if (current.length === 0) return;
    utterances.push({
      startMs: current[0]!.startMs,
      endMs: current.at(-1)!.endMs,
      text: current.map((word) => word.text).join(" ").replace(/\s+/g, " ").trim(),
    });
    current = [];
  };

  for (const word of sorted) {
    const previous = current.at(-1);
    if (previous) {
      const gapMs = word.startMs - previous.endMs;
      const durationMs = previous.endMs - current[0]!.startMs;
      if (gapMs >= 900 || durationMs >= 12_000 || /[.!?]$/.test(previous.text)) {
        flush();
      }
    }
    current.push(word);
  }
  flush();
  return utterances;
}
