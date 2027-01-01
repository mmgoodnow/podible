import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import type { NumberTable, TitleGroup } from "@podible/engine/values/evidence";
import type { TvEntry } from "../../tv/types";

import { runMembership } from "./engine-feed-targets";
import { titleTerms } from "../../lifecycle-matching";

type Table = Omit<NumberTable,"source"|"rows"> & {rows: {label:string; subject:string}[]};
type Group = Omit<TitleGroup,"source">;

export function tvRoster(db: Database, work: string, entry: TvEntry, target: number) {
  const seasons = new Map<number, string[]>();
  const tables = new Map<string, Table>();
  const groups: Group[] = [];
  function add(id:string, scheme:string, group:string, label:string, subject:string) {
    const table = tables.get(id) ?? {id, scheme, group, rows:[]};
    table.rows.push({label, subject});
    tables.set(id,table);
  }
  // Do not filter by the requested subset. A number may be ambiguous
  // precisely because it also refers to an episode nobody requested.
  for (const ep of entry.episodes) for (const n of ep.numbering) {
    const canonical = n.scheme === "tvdb:aired";
    if (n.season !== null && n.episode !== null && /:(aired|scene)$/.test(n.scheme)) {
      const label = "S"+String(n.season).padStart(2,"0")+"E"+String(n.episode).padStart(2,"0");
      add(n.scheme, canonical ? "aired" : "alternate", work, label, ep.key);
      // A provider's alternate numbering must not extend an aired season pack.
      if (canonical) {
        const members = seasons.get(n.season) ?? [];
        members.push("tv:"+target+":"+ep.id);
        seasons.set(n.season,members);
      }
    }
    if (n.absolute !== null && n.scheme !== "anidb" && n.scheme !== "anidb:episode")
      add("absolute:"+n.scheme, n.scheme.startsWith("tvdb:") ? "series" : "release", work, String(n.absolute), ep.key);
  }
  const runs=typedAll(db,sql<{id:string; names:string; episode:number; number:number}>`
    SELECT run.catalog_key AS id,
      json_insert(coalesce(run.metadata_json->'$.aliases','[]'),'$[#]',run.metadata_json->>'$.title') AS names,
      n.episode_id AS episode,n.episode AS number
    ${runMembership} AND m.entry_id=${entry.id} ORDER BY run.catalog_key,n.episode_id`);
  const subjects = new Map(entry.episodes.map(ep=>[ep.id,ep.key]));
  const aliases = new Set([entry.title,...entry.aliases].map(name=>titleTerms(name).join(" ")));
  const byRun = new Map<string,typeof runs>();
  for (const row of runs) {
    const group=byRun.get(row.id) ?? [];
    group.push(row);
    byRun.set(row.id,group);
  }
  for (const [id,rows] of byRun) {
    // A title also used for the entire series does not establish a run.
    const names = (JSON.parse(rows[0]!.names) as string[]).filter(name=>name.trim() &&
      (id===entry.key || !aliases.has(titleTerms(name).join(" "))));
    if (!names.length) continue;
    const local=rows.map(row=>subjects.get(row.episode)!);
    groups.push({id,names:[names[0]!,...names.slice(1)],scope:"run",subjects:[local[0]!,...local.slice(1)],properties:[]});
    for (const row of rows) add("local:"+id,"local",id,String(row.number),subjects.get(row.episode)!);
  }
  return {groups,tables:[...tables.values()].sort((a,b)=>Number(b.scheme==="aired")-Number(a.scheme==="aired") ||
    (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)),seasons};
}
