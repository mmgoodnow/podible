// Offline exporter for the pre-rewrite database. Run on the database host.
// Reduce every row to the allowlist before it leaves that host. Never emit
// arbitrary JSON blobs, identifiers, provider details or directory names.
import { Database } from "bun:sqlite";

export type HistoricalCase = {
  source: "library" | "radarr" | "sonarr";
  format: "audiobook" | "ebook" | "tv" | "movie";
  title: string;
  author?: string;
  aliases?: string[];
  year?: number;
  episodes?: { id: string; absolute: number[] }[];
  release: string;
  files: string[];
  items: string[];
};

function safe(value: unknown): value is string {
  return typeof value === "string" && !!value.trim() && value.length <= 512 &&
    !/[\\/\u0000-\u001f]|(?:https?|magnet):|(?:token|passkey|apikey|auth)=|[a-f0-9]{32,}|\S+@\S+\.\S+/i.test(value);
}

function names(paths: unknown[]) {
  const files:string[] = [];
  for (const p of paths) {
    if (typeof p !== "string" || /(?:https?|magnet):/i.test(p)) return [];
    const file = p.split(/[\\/]/).at(-1);
    if (!safe(file)) return [];
    files.push(file);
  }
  return files;
}

type VideoRow = {
  title: string; original: string | null; year: number | null; release: string;
  files: string; episodes?: string; aliases?: string; wanted?: string;
};
type Episode = { key: string; numbering: { scheme: string; season: number|null; episode: number|null; absolute: number|null }[] };

function video(row: VideoRow, tv: boolean): HistoricalCase | undefined {
  const aliases = (tv ? JSON.parse(row.aliases ?? "[]") ?? [] : [row.original]) as unknown[];
  const sample: HistoricalCase = {
    source: tv ? "sonarr" : "radarr", format: tv ? "tv" : "movie", title: row.title, release: row.release,
    aliases: aliases.filter(safe).filter(a => a !== row.title).slice(0,32),
    files: names(JSON.parse(row.files)), items:["work"],
    ...(Number.isInteger(row.year) && {year: row.year!}),
  };
  if (!tv) return sample;
  const roster = new Map<string, string>();
  sample.episodes = [];
  const episodes: Episode[] = JSON.parse(row.episodes ?? "[]") ?? [];
  for (const ep of episodes) {
    const numbering = ep.numbering ?? [];
    const aired = numbering.find(n => n.scheme === "tvdb:aired");
    if (aired?.season == null || aired.episode == null || !Number.isSafeInteger(aired.season) || !Number.isSafeInteger(aired.episode)) continue;
    const id = "S" + String(aired.season).padStart(2,"0") + "E" + String(aired.episode).padStart(2,"0");
    roster.set(ep.key,id);
    sample.episodes.push({id, absolute:[...new Set(numbering.flatMap(n =>
      n.scheme.startsWith("tvdb:") && n.absolute !== null && Number.isSafeInteger(n.absolute) ? [n.absolute] : []))]});
  }
  const wanted: string[] = JSON.parse(row.wanted ?? "[]") ?? [];
  if (!wanted.length || wanted.some(key => !roster.has(key))) return;
  sample.items = wanted.map(key => roster.get(key)!);
  return sample;
}

export function capture(db: Database, tvLimit = 256) {
  const cases = new Map<string, HistoricalCase>();
  const skipped = { incomplete: 0, duplicate: 0 };
  function keep(c?: HistoricalCase) {
    // A spaced slash separates tags in real release titles. Keep the title
    // verbatim for replay, while rejecting path separators elsewhere.
    if (!c || !safe(c.title) || typeof c.release !== "string" || !safe(c.release.replaceAll(" / ", " ")) || (c.author !== undefined && !safe(c.author)) || !c.files.length) {
      skipped.incomplete++;
      return;
    }
    const key = JSON.stringify([c.format,c.title,c.author,c.year,c.release,[...c.files].sort(),c.items]);
    if (cases.has(key)) skipped.duplicate++;
    else cases.set(key,c);
  }
  const books = db.query<{title:string;author:string;media:string;release:string;files:string},[]>(`
    SELECT b.title, b.author, r.media_type AS media, r.title AS release,
           json_group_array(f.source_path ORDER BY f.start, f.id) AS files
    FROM book_offers r JOIN books b ON r.book_id=b.id
    JOIN assets a ON a.source_release_id=r.id AND a.book_id=b.id
    JOIN asset_file_keys f ON f.asset_id=a.id WHERE r.media_type IN ('audio','ebook')
    GROUP BY r.id ORDER BY r.id`);
  for (const b of books.all()) keep({source:"library", format:b.media==="audio"?"audiobook":"ebook",
    title:b.title, author:b.author, release:b.release, files:names(JSON.parse(b.files)),items:["work"]});
  for (const tv of [false,true]) {
    // Sample row IDs before reading any episode rosters. Some historical
    // catalogs are several MB. Scanning/extracting every blob is expensive.
    const table = tv ? "tv_shadow_cases" : "movie_shadow_cases";
    const ids = db.query<{id:number},[]>("SELECT rowid AS id FROM " + table + " ORDER BY rowid").all();
    const n = Math.min(ids.length, tv ? tvLimit : 256);
    const fields = tv ? `
      input_json->>'$.entry.title' title, NULL original, input_json->>'$.entry.year' year,
      input_json->'$.entry.aliases' aliases, input_json->'$.entry.episodes' episodes,
      input_json->'$.observation.episodeKeys' wanted` : `
      input_json->>'$.observation.movie.title' title, input_json->>'$.observation.movie.originalTitle' original,
      input_json->>'$.observation.movie.year' year`;
    const statement = db.query<VideoRow,[number]>(`
      SELECT ${fields}, input_json->>'$.observation.releaseTitle' release,
        (SELECT json_group_array(value->>'$.name') FROM json_each(input_json,'$.files')) files
      FROM ${table} WHERE rowid=? AND input_json->>'$.observation.${tv?"sonarr":"radarr"}.outcome'='imported'`);
    for (let i=0;i<n;i++) {
      const row = statement.get(ids[Math.floor(i*ids.length/n)]!.id);
      keep(row ? video(row,tv) : undefined);
    }
  }
  return { version: 1 as const, skipped, cases:[...cases.values()] };
}

if (import.meta.main) {
  if (process.stdout.isTTY || process.argv[3]!=="--private-stream" || !process.argv[2]) throw Error("Pipe the export to a private file and supply the database path");
  using db = new Database(process.argv[2], { readonly:true });
  db.exec("PRAGMA query_only=ON");
  process.stdout.write(JSON.stringify(capture(db)));
}
