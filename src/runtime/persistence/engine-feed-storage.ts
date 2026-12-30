import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import { libraryFormats, type LibraryFormat } from "@podible/application/formats";
import { reservationManifest } from "@podible/lifecycle/store";
import { scopes } from "./engine-feed-targets";
import { consumeAssignments, publicationHandoff, type Commit } from "@podible/lifecycle/engine-journal";
import { stagedShares } from "@podible/lifecycle/shared-publications";
import { admit } from "../../db/lifecycle/admission";

export type Registry = Parameters<typeof admit>[2];

type Recipient = { item: string; owner: string; delivered: number; busy: number };

// An assignment remains pending until the owning worker has durably saved
// the exact input. A crash before committing cannot lose the observation.
function unconsumed(owner: string | ReturnType<typeof sql.ref>) {
  return sql`SELECT d.release_id AS id FROM lifecycle_engine_deliveries d
    WHERE d.acquisition_id=${owner} AND d.release_id NOT IN (
      SELECT seen.value FROM lifecycle_engine_events e
      JOIN json_each(coalesce(e.facts->'$.feed.inboxIds',e.facts->'$.inboxIds')) seen
      WHERE e.acquisition_id=${owner} AND seen.type='integer'
    )`;
}

export function pendingIds(db: Database, acquisitionId: string) {
  return typedAll(db, sql<{ id: number }>`${unconsumed(acquisitionId)}
    ORDER BY d.release_id LIMIT 100`).map(row => row.id);
}

// One indexed delivery lookup per owner. Only a delivery can require
// looking through that owner's events. A consumed page loses its boost.
export function pendingFeedOwners(db: Database, owners: string[]) {
  const rows = owners.length ? typedAll(db, sql<{ id: string }>`
    SELECT a.value AS id FROM json_each(${JSON.stringify(owners)}) a
    WHERE EXISTS (SELECT 1 FROM lifecycle_engine_deliveries d WHERE d.acquisition_id=a.value)
      AND EXISTS (${unconsumed(sql.ref("a.value"))})`) : [];
  return new Set(rows.map(row => row.id));
}

export function openOwners(db: Database, items: readonly string[], sourceJobId: number) {
  return typedAll(db, sql<Recipient>`
      SELECT m.item_id AS item, a.id AS owner,
        EXISTS(SELECT 1 FROM lifecycle_engine_deliveries d WHERE d.source_job_id=${sourceJobId}
          AND d.acquisition_id=a.id) AS delivered,
        (a.status='open' AND o.status IN ('running','ready','waiting')
          AND (o.status='running' OR last.turn IS NOT NULL)
          AND last.decision->>'$.effects[0].action.kind' IS NOT 'search'
          AND coalesce(CASE WHEN o.status IN ('waiting','ready') AND o.state_json->>'$.turn'=last.turn
            THEN o.state_json->>'$.wake' END,'')
            NOT IN ('retry','transfer-poll')) AS busy
      FROM lifecycle_acquisition_items m JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
      LEFT JOIN operations o ON o.id='acquisition:'||a.id
      LEFT JOIN lifecycle_engine_events last ON last.acquisition_id=a.id
        AND last.turn=(SELECT MAX(turn) FROM lifecycle_engine_events
          WHERE acquisition_id=a.id)
      WHERE m.item_id IN (SELECT value FROM json_each(${JSON.stringify(items)}))
        AND m.reserved=1 AND (a.status='open' OR delivered=1)`);
}

// Translate the engine's exact changes into existing storage keys. Never
// broaden a reservation by merging new work with an existing grant.
type Match = { item: string; request: number|null };
type Command = { request: number; reason: "initial" | "upgrade" | "recovery"; owner?: string; items: string[] };
export function projectAssignments(db: Database, registry: Registry, media: LibraryFormat, target: number,
  matches: readonly Match[], commit: Commit) {
  const changes = consumeAssignments(db, commit);
  if (commit.target !== String(target)) throw Error("Mismatched feed target");
  const matched = new Map(matches.map(row => [row.item, row.request]));
  if (matched.size !== matches.length) throw Error("Duplicate feed item");
  const commands = new Map<string, Command>();
  for (const change of changes) {
    const request = matched.get(change.item);
    if (!request || !matched.delete(change.item)) throw Error("Unmatched feed item");
    const owner = change.owner;
    const key = JSON.stringify([request, change.reason, owner]);
    const command = commands.get(key) ?? { request, reason: change.reason, owner, items: [] as string[] };
    command.items.push(change.item);
    commands.set(key, command);
  }
  if (matched.size) throw Error("Incomplete feed reservation");
  return reserveItems(db,registry,media,target,[...commands.values()]);
}

// The published reservation is immutable. Only the uncovered items named in
// the same committed activation can continue. Recheck current demand, without
// asking a format-specific planner to decide what else should be acquired.
export function projectContinuation(db: Database, registry: Registry, acquisitionId: string) {
  if (!db.inTransaction) throw Error("Unfenced continuation");
  const rows = typedAll(db, sql<{item: string; format: string; work: string; target: number}>`
    WITH authorized AS MATERIALIZED (
      SELECT a.id,a.reservation_manifest,g.continuation,
        CASE WHEN g.handoff IS NULL THEN json_object('items',json(a.reservation_manifest),'remainingItems',json_array())
          ELSE ${sql.raw(publicationHandoff)} END AS handoff
      FROM lifecycle_acquisitions a JOIN lifecycle_publish_grants g ON g.acquisition_id=a.id
      WHERE a.id=${acquisitionId} AND a.status='finished' AND a.authority='request'
        AND a.required_request_id IS NULL AND a.reservation_manifest=${sql.raw(reservationManifest)}
    )
    SELECT i.id AS item, i.format, i.work_id AS work, CAST(substr(i.id,instr(i.id,':')+1) AS INTEGER) AS target
    FROM authorized a JOIN json_each(a.continuation) part
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id AND m.item_id=part.value AND m.reserved=1
    JOIN lifecycle_items i ON i.id=m.item_id
    -- An earlier handoff stays immutable. A local item can lose its source
    -- while another verifies. Only a committed retirement can narrow it.
    WHERE a.handoff IS NOT NULL AND json_type(a.continuation)='array'
      AND NOT EXISTS (SELECT value FROM json_each(a.handoff,'$.remainingItems')
        EXCEPT SELECT value FROM json_each(a.continuation))
      AND NOT EXISTS (SELECT value FROM json_each(a.continuation)
        EXCEPT SELECT value FROM json_each(a.handoff,'$.remainingItems')
        EXCEPT SELECT item FROM (${stagedShares(acquisitionId,true)}))
      AND a.reservation_manifest=(SELECT json_group_array(value ORDER BY value) FROM (
        SELECT p.item_id AS value
        FROM lifecycle_publications p JOIN lifecycle_playback_records r USING(version_id,item_id,publisher_id)
        WHERE p.publisher_id=a.id AND p.status='active'
        UNION ALL SELECT value FROM json_each(a.continuation)
        UNION ALL SELECT value FROM json_each(a.handoff,'$.releasedItems')
      ))
    ORDER BY i.id`);
  const media = libraryFormats.find(format => format === rows[0]?.format);
  const target = rows[0]?.target;
  const work = rows[0]?.work;
  if (!media || !target || !work || rows.some(r => r.target !== target || r.format !== media || r.work !== work))
    throw Error("Missing or mixed continuation grant");
  const claims = scopes(db, media, [work]).get(target) ?? [];
  const batches = new Map<number, string[]>();
  for (const {item} of rows) {
    const request = claims.find(c => c.item === item)?.request;
    if (request == null) continue;
    const items = batches.get(request) ?? [];
    items.push(item);
    batches.set(request, items);
  }
  reserveItems(db, registry, media, target,
    [...batches].map(([request, items]) => ({request, items, reason:"recovery"})));
}

function reserveItems(db: Database, registry: Registry, media: LibraryFormat, target: number,
  commands: readonly Command[]) {
  if (!db.inTransaction) throw Error("Unfenced item reservation");
  return commands.flatMap(({request, reason, owner, items}) => {
    const signal = owner === undefined ? undefined : true;
    const rows = media === "tv"
      ? admit(db,{kind: "tv", requestId: request, episodes: items.map(item => Number(item.split(":")[2])),
          seasons: true, reason, signal},registry).all
      : media === "movie"
      ? admit(db,{kind: "movie", targetId: target, requestId: request, reason, signal},registry).all
      : admit(db,{kind: "book", bookId: target, formats: [media], reason, signal},registry).all;
    if (!rows.length || rows.some(row => owner === undefined
      ? row.shared : !row.shared || row.acquisition.id !== owner))
      throw Error("Changed feed owner");
    const reserved = typedAll(db, sql<{item:string}>`
      SELECT m.item_id AS item FROM lifecycle_acquisition_items m
      WHERE m.acquisition_id IN (SELECT value FROM json_each(${JSON.stringify(rows.map(r => r.acquisition.id))})) AND m.reserved=1`);
    const actual = new Set(reserved.map(r => r.item));
    if (items.some(id => !actual.has(id)) || (owner === undefined && actual.size !== items.length))
      throw Error("Changed feed coverage");
    return rows;
  });
}
