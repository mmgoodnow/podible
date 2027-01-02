import type { FileEntry, Some } from "../engine/values/evidence";
import { positions } from "../engine/values/reading";

export function partNumber(label: string) {
  if (/^\d+$/.test(label)) return Number(label);
  // Only interpret canonical Roman numerals following a part or volume marker.
  const digits = label.toUpperCase();
  if (!/^M{0,3}(CM|CD|D?C{0,3})(XC|XL|L?X{0,3})(IX|IV|V?I{0,3})$/.test(digits)) return NaN;
  const values: Record<string, number> = { I:1, V:5, X:10, L:50, C:100, D:500, M:1000 };
  return [...digits].reduce((n, d, i) => n + (values[d] < values[digits[i + 1]] ? -values[d] : values[d]), 0);
}

export const partLabel = /\b(?:parts?|pts?|vol(?:ume)?s?|(?:cd|disc|disk|d)(?=\s*\d{1,3}\s+of\s+\d+\b))\s*[-:#]?\s*(\d+|[ivxlcdm]+)(?:\s*[-–—]\s*(\d+|[ivxlcdm]+))?(?:\s+of\s+(\d+|[ivxlcdm]+))?\b/i;

export function parts(filename: string) {
  if (/\b(?:parts?|pts?|vol(?:ume)?s?)\.?\s*\d+\.\d+/i.test(filename)) return "missing-evidence";
  const name = filename.replace(/[._()[\]]/g, " ");
  const label = partLabel.exec(name)
    ?? /\b(\d+)\s*[-–—]\s*(\d+)\s+of\s+(\d+)\b/i.exec(name);
  const count = /\b(\d+)\s+of\s+(\d+)\b/i.exec(name);
  if (!label && !count) return /\b(?:parts?|pts?|vol(?:ume)?s?)\b/i.test(name) ? "missing-evidence" : undefined;
  if (label) {
    const rest = name.slice(label.index + label[0].length);
    if (/^\s*(?:[&+,]|and\b|of\b)/i.test(rest) || partLabel.test(rest)) return "missing-evidence";
  }
  const first = partNumber(label?.[1] ?? count![1]);
  const last = label?.[2] ? partNumber(label[2]) : first;
  const total = label?.[3] ?? count?.[2];
  if (count && Number(count[1]) !== last) return "inconsistent-parts";
  return positions(first, last, total === undefined ? undefined : partNumber(total)) ?? "inconsistent-parts";
}

export function preview(name: string) {
  return /(?:^|[ ._-])(?:sample|preview|trailer)(?:[ ._-]|$)/i.test(name);
}

type Chapter = {
  index: number, folder: string, stem: string, suffix: string,
  kind: "range" | "track" | "chapter" | "split" | "nested" | "end",
  section: number, first: number, last: number, track?: number
};

// Chapter numbers are local to a single release. A range names ONE file,
// never a promise that the same file should be played for every chapter.
function chapter(file: FileEntry): Chapter | undefined {
  const basename = file.path.split(/[\\/]/).pop()!;
  const folder = file.path.slice(0, file.path.length - basename.length);
  const suffix = /(?:[._ -]librivox)?\.(?:m4[ab]|mp3|mp4)$/i.exec(basename)?.[0];
  if (!suffix) return;
  const core = basename.slice(0,-suffix.length);
  const front = /^(\d{2,3})\s+[-–—]\s+/.exec(core);
  const body = front ? core.slice(front[0].length) : core;
  const base = { index:file.index, folder, suffix, track:front ? Number(front[1]) : undefined };
  const make = (kind: Chapter["kind"], start: number, first: number, last = first, section = 1) => {
    const stem = body.slice(0,start).replace(/[ ,._–—-]+$/, "");
    if (!stem && !folder) return;
    if (parts(stem)) return;
    return { ...base, stem, kind, first, last, section };
  };
  const nested = /(?:^|[ ._-])(?:part|cd|disc)\s*(\d{1,3})(?:(?:,?\s+|\s+-\s+)(?:ch(?:apter)?|track)[ ._-]*|\s+-\s+)(\d{1,3})$/i.exec(body);
  if (nested) return make("nested", nested.index, Number(nested[2]), Number(nested[2]), Number(nested[1]));
  if (parts(body)) return;
  const range = /(?:\bchapters?[ ._-]*)?(\d{1,3})\s*[-–—]\s*(\d{1,3})$/i.exec(body);
  if (range && !/\d$/.test(body.slice(0,range.index)))
    return make("range", range.index, Number(range[1]), Number(range[2]));
  const chapter = /(?:^|[ ._-])(?:ch(?:apter)?|track)[ ._-]*(\d{1,3})$/i.exec(body);
  if (chapter) return make("chapter", chapter.index, Number(chapter[1]));
  if (!/\.mp3$/i.test(suffix)) return;
  const split = /(?:^|[ ._-])(\d{2,3})([a-z])$/i.exec(body);
  if (split) {
    const letter = split[2].toLowerCase().charCodeAt(0)-96;
    return make("split", split.index, letter, letter, Number(split[1]));
  }
  const number = /(?:^|[ ._-])(\d{2,3})$/.exec(body);
  if (number) return make("track", number.index, Number(number[1]));
  const end = /\s+-\s+(?:epilogue|outro)$/i.exec(body);
  if (front && end) return make("end", end.index, 0);
}

// The map is for interpretation only. Use the supplied paths, indices and
// bytes unchanged for citations, inspection, assignment and publication.
export function sequenceFiles(files: Some<FileEntry>): ReadonlyMap<number,string> | "inconsistent-parts" {
  const names = new Map<number,string>();
  if (files.length < 2) return names;
  const audio = files.filter(f => /\.(?:m4[ab]|mp3|mp4)$/i.test(f.path) && !preview(f.path.split(/[\\/]/).pop()!));
  if (audio.length < 2) return names;
  const rows = audio.map(chapter).filter((r): r is Chapter => !!r);
  if (!rows.length) return names;
  if (rows.length !== audio.length) return "inconsistent-parts";
  rows.sort((a,b) => (a.track ?? -1)-(b.track ?? -1) || a.section-b.section || a.first-b.first);
  const start = rows[0];
  if (start.section !== 1 || start.first > 1 || (start.track ?? 1) > 1 || start.kind === "end") return "inconsistent-parts";
  // Two bare numbers can just as easily be two different books. Never
  // discard a single explicit outer part in order to infer a whole work.
  if (start.kind === "track" && rows.length < 3) return "inconsistent-parts";
  if (start.kind === "nested" && !rows.some(r => r.section > 1)) return "inconsistent-parts";
  for (const [i,r] of rows.entries()) {
    if (r.folder !== start.folder || r.stem !== start.stem || r.suffix !== start.suffix ||
        names.has(r.index) || r.last < r.first ||
        (start.track === undefined ? r.track !== undefined : r.track !== start.track + i)) return "inconsistent-parts";
    const previous = rows[i-1];
    if (r.kind === "end") {
      if (i !== rows.length-1 || start.track === undefined) return "inconsistent-parts";
    } else if (r.kind !== start.kind) return "inconsistent-parts";
    else if (previous) {
      if (r.section === previous.section) {
        if (r.first !== previous.last + 1) return "inconsistent-parts";
      } else if (r.section !== previous.section+1 ||
        !(r.first === start.first || (r.track !== undefined && r.first === previous.last+1))) return "inconsistent-parts";
    }
    names.set(r.index, (r.stem ? r.stem+" " : "")+"Part "+(i+1)+r.suffix);
  }
  return names;
}

// A track number restarts inside each disc or release part. Keep both
// coordinates until the reader has verified every member of the recording.
export function directoryTracks(files: Some<FileEntry>, context?: {
  credited(root:string):boolean;
  subtitle?:string;
  normalize(text:string):string;
}) {
  const audio = files.filter(f => /\.(?:m4[ab]|mp3|mp4)$/i.test(f.path) && !preview(f.path.split(/[\\/]/).pop()!));
  if (audio.length < 2) return;
  const tracks = audio.map(f => {
    const split = /^(.+)[\\/]([^\\/]+)\.mp3$/i.exec(f.path);
    if (!split) return;
    const [,folder,base]=split;
    const bare=/^(?:(?:track|chapter)[ ._-]*)?(\d{1,4})$/i.exec(base);
    const bracketed=/^\[(\d{2,4})\]\s+(.+)$/.exec(base);
    const titled=bracketed ?? /^(\d{2,4})\s+[-–—]\s+(.+)$/.exec(base);
    const nested=/^(.+?)\s+part\s+(\d{1,3})\s+[-–—]\s+(\d{1,4})$/i.exec(base);
    if (!bare && !titled && !nested) return;
    const section = /^(.*)[\\/](part|cd|disc)[ ._-]*(\d{1,3}|[ivx]+|one|two|three|four|five|six|seven|eight|nine|ten)(?: of (\d{1,3}))?$/i.exec(folder);
    const root = section?.[1] ?? folder;
    const kind = !section ? "flat" : section[2].toLowerCase()==="part" ? "part" : "disc";
    const word = section?.[3].toLowerCase() ?? "1";
    const number = ["one","two","three","four","five","six","seven","eight","nine","ten"].indexOf(word)+1 || partNumber(word);
    if (titled && (audio.length<3 || !context?.credited(root) ||
        /\b(?:by|narrated|edition|abridged|unabridged|book|vol(?:ume)?|part|omnibus|collection|dramati[sz]ed)\b/i.test(titled[2]))) return;
    if (nested && (kind!=="part" || number!==Number(nested[2]) || !context?.subtitle ||
        context.normalize(nested[1])!==context.subtitle || !context.credited(root))) return;
    return {root,folder,kind,number,total:section?.[4],track:Number(bare?.[1]??titled?.[1]??nested?.[3]),
      layout:bare?"bare":bracketed?"bracketed":titled?"titled":"nested",index:f.index};
  });
  if (!tracks.every(t=>t!==undefined)) return;
  tracks.sort((a,b)=>a.number-b.number || a.track-b.track);
  const first=tracks[0];
  const order=new Map<number,string>();
  const sections=new Map<number,number>();
  for (const [i,t] of tracks.entries()) {
    const prev=tracks[i-1];
    if (t.layout!==first.layout || t.root!==first.root || t.kind!==first.kind || t.total!==first.total || !t.number ||
        (t.total && Number(t.total)!==tracks.at(-1)!.number) || order.has(t.index)) return "inconsistent-parts" as const;
    if (!prev || prev.number!==t.number) {
      if (t.track>1 || t.number!==(prev?.number ?? 0)+1) return "inconsistent-parts" as const;
    } else if (prev.folder!==t.folder || prev.track+1!==t.track) return "inconsistent-parts" as const;
    // Preserve explicit outer parts for late discoveries. Discs are local
    // playback order, just like tracks in a single folder.
    const position=t.kind==="part" ? t.number : i+1;
    const count=t.kind==="part" && t.total ? " of "+t.total : "";
    order.set(t.index,"Part "+position+count+".mp3");
    if (t.kind==="part") sections.set(t.index,t.number);
  }
  return {root:first.root, order, sections};
}
