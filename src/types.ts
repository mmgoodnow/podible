export type AudioSegment = {
  path: string;
  name: string;
  size: number;
  start: number;
  end: number;
  durationMs: number;
  title?: string;
};

export type ChapterTiming = {
  id: string;
  title: string;
  startMs: number;
  endMs: number;
  startOffset?: number;
  endOffset?: number;
};

export type ProbeData = {
  duration?: number;
  tags?: Record<string, string>;
  chapters?: FfprobeChapter[];
};

export type ProbeFailure = {
  file: string;
  mtimeMs: number;
  error: string;
};

export type FfprobeChapter = {
  start_time?: string;
  end_time?: string;
  tags?: Record<string, string>;
};
