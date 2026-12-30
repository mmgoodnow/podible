import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { sql, typedAll } from "@podible/database";
import { consumerManifest, fileManifest, incompleteClaims, reservationManifest } from "@podible/lifecycle/store";
import { authorizeSweep, previewSweep, sweep } from "@podible/lifecycle/engine-decision";
import { requestGraceEnd } from "@podible/engine/retention";
import type { OwnershipGraph, ResourceRef } from "@podible/engine/values/engine";
import { fileBindings, type Binding } from "./file-locations";
import { liveAcquisitionWriter } from "./acquisition-writers";

type Observation = { id:string; presence:"present"|"missing"|"unknown"; revision:string };
export type LocationReader = (db:Database) => (binding:Binding) =>
  {observation:Observation; projection?:Observation} | undefined;
export type FileOwner = { item:string; version:string };
type Scope =
  | { files:readonly string[]; owners:readonly FileOwner[]; transfers?:never; custody?:never }
  | { transfers:readonly string[]; custody?:{transfer:string;work:string}; files?:never; owners?:never };
type Root = OwnershipGraph["roots"][number];
const limit = 5000;
const values = (ids:readonly string[]) => sql`SELECT value FROM json_each(${JSON.stringify(ids)})`;

// Read the incoming references to the nominated objects across the entire
// library. Do not page away a consumer or restrict it to the nominating work.
// Full file paths and request identities contribute to the revision only.
export function ownership(db:Database, fileLocations:LocationReader, scope:Scope):OwnershipGraph {
  if (!db.inTransaction) return db.transaction(() => ownership(db,fileLocations,scope))();
  const nodes = new Map<string,OwnershipGraph["nodes"][number]>();
  const edges = new Map<string,OwnershipGraph["edges"][number]>();
  const roots = new Map<string,Root>();
  const digest = createHash("sha256");
  const node = (kind:ResourceRef["kind"], id:string, managed?:boolean):ResourceRef => {
    const ref = {kind,id};
    const key = kind+":"+id;
    if (!nodes.has(key) || managed!==undefined) nodes.set(key,managed===undefined ? ref : {...ref,managed});
    return ref;
  };
  const link = (from:ResourceRef,to:ResourceRef) => edges.set(JSON.stringify([from,to]),{from,to});
  const pin = (resource:ResourceRef,reason:Root["reason"],until?:string) =>
    roots.set(JSON.stringify([resource,reason,until]),{resource,reason,...(until && {until})});
  const snapshot = (complete:boolean):OwnershipGraph => ({
    complete,revision:digest.digest("hex"),nodes:[...nodes.values()],edges:[...edges.values()],roots:[...roots.values()],
  });
  const files = [...new Set(scope.files)].sort(), transfers = [...new Set(scope.transfers)].sort();
  const owners = new Set(scope.owners?.map(row=>JSON.stringify([row.item,row.version])));
  const evidence = <T>(rows:T[]) => {
    digest.update(JSON.stringify(rows));
    return rows;
  };
  if ((!files.length && !transfers.length) || files.length+transfers.length>limit || owners.size>limit)
    return snapshot(false);
  const {custody} = scope;
  evidence([files,transfers,[...owners].sort(),custody?.work]);
  if (custody && (transfers.length!==1 || transfers[0]!==custody.transfer)) return snapshot(false);
  // Custody is a durable association to a work. An ordinary registration
  // with an intact reservation for that work is not an unresolved claim.
  const unaccounted = sql`NOT EXISTS (
    SELECT 1 FROM lifecycle_acquisition_transfers x JOIN lifecycle_acquisition_items m USING(acquisition_id)
      JOIN lifecycle_items i ON i.id=m.item_id JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
    WHERE x.transfer_id=c.transfer_id AND m.reserved=1 AND i.work_id=c.work_id
      AND a.reservation_manifest=${sql.raw(reservationManifest)}
  )`;
  const registrations = evidence(typedAll(db,sql<{id:string; valid:number; imported:number; conflict:number; custody:string|null; consumer_manifest:string|null}>`
    SELECT t.id,t.client_id,t.native_id,t.registration_id,t.consumer_manifest,
      t.consumer_manifest=${sql.raw(consumerManifest)} AS valid,
      (SELECT c.work_id FROM lifecycle_transfer_custody c WHERE c.transfer_id=t.id) AS custody,
      EXISTS(SELECT 1 FROM lifecycle_transfer_custody c WHERE c.transfer_id=t.id AND ${unaccounted}) AS conflict,
      EXISTS(SELECT 1 FROM lifecycle_imports WHERE transfer_id=t.id) AS imported
    FROM lifecycle_transfers t WHERE t.id IN (${values(transfers)}) ORDER BY t.id LIMIT 5001`));
  if (registrations.length!==transfers.length) return snapshot(false);
  for (const row of registrations) {
    // A nomination may instead prove the exact surviving custody tombstone
    // after the original work and all of its acquisitions have disappeared.
    if (custody && (custody.work!==row.custody || row.consumer_manifest!=="[]")) return snapshot(false);
    const transfer = node("transfer",row.id,!!row.valid && !row.imported);
    if (row.imported) pin(transfer,"foreign");
    if (!row.valid || (row.conflict && !custody)) pin(transfer,"unresolved");
  }
  const objects = evidence(typedAll(db,sql<{id:string; imported:number; alias:number}>`
    SELECT l.id,l.path,l.size_bytes,EXISTS(SELECT 1 FROM lifecycle_imports
      WHERE file_id=l.id OR matched_file=l.id) AS imported,
      EXISTS(SELECT 1 FROM lifecycle_files x WHERE x.path=l.path AND x.id<>l.id) AS alias
    FROM lifecycle_files l WHERE l.id IN (${values(files)}) ORDER BY l.id LIMIT 5001`));
  if (objects.length!==files.length) return snapshot(false);
  for (const row of objects) {
    const file = node("file",row.id,!!owners.size && !row.imported && !row.alias);
    if (row.alias) pin(file,"unresolved");
    if (row.imported) pin(file,"foreign");
  }

  // Pin actual byte dependencies. A symlink cannot outlive its object.
  // A retired registration no longer pins bytes just because it supplied them.
  const bindings=evidence(fileBindings(db,files,transfers));
  if (bindings.length>limit) return snapshot(false);
  if (bindings.length) {
    const locate=fileLocations(db);
    const location=(role:"object"|"projection",{id,...observation}:Observation)=>{
      const ref=node("location",id);
      nodes.set("location:"+id,{...ref,location:{role,...observation}});
      evidence([ref,role,observation]);
      return ref;
    };
    for (const binding of bindings) {
      const file=node("file",binding.file);
      if (binding.consumer) {
        const transfer=node("transfer",binding.transfer);
        link(transfer,file);
        if (files.length) pin(transfer,"seeding");
      }
      let found;
      try { found=locate(binding); }
      catch { pin(file,"unresolved"); continue; }
      if (!found) continue;
      const object=location("object",found.observation);
      link(object,file);
      if (found.projection) {
        const registration=node("transfer",binding.transfer);
        const projection=location("projection",found.projection);
        link(registration,projection);
        link(projection,object);
        if (files.length) pin(registration,"seeding");
      }
    }
  }

  // A registration can be removed without removing its files. Its edges
  // point to the links it needs, never the reverse. The registration itself
  // is independently checked against the client by the retirement adapter.
  const seeds = evidence(typedAll(db,sql<{transfer_id:string|null; file:string; pending_file:string|null}>`
    SELECT transfer_id,coalesce(file_id,pending_file) AS file,pending_file,registration_no,operation_id
    FROM lifecycle_seed_files s WHERE (file_id IS NULL OR transfer_id IS NULL OR NOT EXISTS (
      SELECT 1 FROM lifecycle_transfers t WHERE t.id=s.transfer_id AND t.registration_id IS NOT NULL))
      AND (file_id IN (${values(files)}) OR pending_file IN (${values(files)})
      OR transfer_id IN (${values(transfers)})) ORDER BY transfer_id,file,registration_no,operation_id LIMIT 5001`));
  if (seeds.length>limit) return snapshot(false);
  for (const seed of seeds) {
    if (!seed.file) return snapshot(false);
    const file = node("file",seed.file);
    if (!seed.transfer_id) pin(file,"unresolved");
    else {
      const transfer = node("transfer",seed.transfer_id);
      link(transfer,file);
      if (seed.pending_file) pin(transfer,"unresolved");
      if (files.length) pin(transfer,"seeding");
    }
  }

  const memberships = evidence(typedAll(db,sql<{
    version:string; item:string; file:string; active:number; pending:number; intact:number; held:number; transfer:string|null;
  }>`
    WITH refs AS (SELECT value FROM json_each(${JSON.stringify(transfers)})),
      linked AS (
        SELECT version_id,transfer_id FROM lifecycle_version_origins WHERE transfer_id IN refs
        UNION SELECT m.version_id,s.transfer_id FROM lifecycle_seed_files s JOIN lifecycle_version_files m ON m.file_id=s.file_id
          WHERE s.transfer_id IN refs
      ), selected AS (
        SELECT version_id FROM linked
        UNION SELECT version_id FROM lifecycle_version_files WHERE file_id IN (${values(files)})
      ), verified AS MATERIALIZED (
        SELECT v.id,v.file_manifest=${sql.raw(fileManifest)} AND NOT EXISTS (
            SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.id AND NOT EXISTS (
              SELECT 1 FROM lifecycle_version_files f WHERE f.version_id=p.version_id AND f.item_id=p.item_id
            )
          ) AS intact,
          EXISTS(SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id) AS held,
          EXISTS(SELECT 1 FROM lifecycle_publication_intents WHERE version_id=v.id) AS pending
        FROM lifecycle_versions v WHERE v.id IN selected
      )
    SELECT f.version_id AS version,f.item_id AS item,f.file_id AS file,f.sequence,
      v.intact,v.held,v.pending,link.transfer_id AS transfer,
      EXISTS(SELECT 1 FROM lifecycle_publications p WHERE p.version_id=f.version_id AND p.item_id=f.item_id
        AND p.status='active') AS active
    FROM lifecycle_version_files f LEFT JOIN verified v ON v.id=f.version_id LEFT JOIN linked link ON link.version_id=f.version_id
    WHERE f.version_id IN selected AND (f.file_id IN (${values(files)}) OR link.transfer_id IS NOT NULL) ORDER BY version,item,file,transfer LIMIT 5001`));
  if (memberships.length>limit || memberships.some(m=>!m.intact)) return snapshot(false);
  const covered = new Set(memberships.map(m=>m.file));
  if (files.some(id=>!covered.has(id))) return snapshot(false);

  // A reservation can precede any selection or outlive its replacement.
  // Writers and staged publications still need the registration in that
  // window. Ordinary demand reaches only the version selected for playback.
  const reservations = evidence(typedAll(db,sql<{item:string; owner:string; transfer:string}>`
    SELECT m.item_id AS item,x.acquisition_id AS owner,x.transfer_id AS transfer
    FROM lifecycle_acquisition_transfers x JOIN lifecycle_acquisition_items m USING(acquisition_id)
    WHERE x.transfer_id IN (${values(transfers)}) AND m.reserved=1 ORDER BY item,owner,transfer LIMIT 5001`));
  if (reservations.length>limit) return snapshot(false);
  const pending = (item:string) => node("publication","pending:"+item);
  for (const row of reservations) {
    const owner = node("acquisition",row.owner);
    link(pending(row.item),owner);
    link(owner,node("transfer",row.transfer));
  }

  // Each item has a separate binding. A shared version can span two
  // independently retained groups, even when both came from one transfer.
  const items = [...new Set([...memberships,...reservations].map(m=>m.item))];
  const claims = evidence(typedAll(db,sql<{
    item_id:string; id:string|null; withdrawn_at:string|null; suspended:number; incomplete:number; staged:number; custody:number;
  }>`
    WITH members(item_id) AS (${values(items)})
    SELECT m.item_id,d.id,d.created_at,d.withdrawn_at,d.source,r.revision,r.desired_presence,
      (SELECT max(sequence) FROM lifecycle_events e WHERE e.item_id=m.item_id) AS history,
      EXISTS(SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=m.item_id) AS suspended,
      i.id IS NULL OR ${sql.raw(incompleteClaims)} AS incomplete,
      EXISTS(SELECT 1 FROM lifecycle_publications p WHERE p.item_id=m.item_id AND p.status='staged') AS staged,
      EXISTS(SELECT 1 FROM lifecycle_transfer_custody c WHERE c.work_id=i.work_id AND ${unaccounted}) AS custody
    FROM members m LEFT JOIN lifecycle_items i ON i.id=m.item_id LEFT JOIN lifecycle_demands d ON d.item_id=m.item_id
    LEFT JOIN retention_resources r ON r.resource_id=m.item_id AND r.namespace='item'
    ORDER BY m.item_id,d.id LIMIT 5001`));
  if (claims.length>limit) return snapshot(false);
  const suspended = new Set<string>(), withdrawals = new Map<string,(string|null)[]>();
  for (const row of claims) {
    const item = node("item",row.item_id);
    if (row.incomplete || row.custody || row.staged) {
      const guard = pending(row.item_id);
      pin(guard,row.staged ? "publication" : "unresolved");
      link(guard,item);
    }
    if (row.suspended) suspended.add(row.item_id);
    if (row.id===null && (!row.suspended || transfers.length)) pin(item,"retained");
    else if (!row.withdrawn_at && (!row.suspended || transfers.length)) pin(item,"demand");
    if (row.id!==null && transfers.length) {
      const dates = withdrawals.get(row.item_id) ?? [];
      dates.push(row.withdrawn_at);
      withdrawals.set(row.item_id,dates);
    }
  }
  for (const [id,dates] of withdrawals) {
    const end = requestGraceEnd(dates);
    if (end===null || !Number.isFinite(new Date(end).getTime())) pin(node("item",id),"demand");
    else pin(node("item",id),"grace",new Date(end).toISOString());
  }
  for (const row of memberships) {
    const item = node("item",row.item), version = node("version",row.version);
    const binding = node("publication",JSON.stringify([row.item,row.version]));
    if (files.length && !owners.has(binding.id)) pin(binding,"independent");
    link(version,binding);
    link(binding,node("file",row.file));
    if (row.pending) pin(version,"publication");
    if (row.held) pin(version,"unresolved");
    // Historical provenance alone is not a live registration dependency.
    // An explicitly detached item, however, still blocks its own deletion
    // if another writer or publication appears while the plan is in flight.
    if (row.active || files.length) link(item,binding);
    if (files.length && (!suspended.has(row.item) || row.active)) pin(item,"retained");
    if (row.transfer) link(binding,node("transfer",row.transfer));
  }

  const writers = evidence(typedAll(db,sql<{owner:string; item:string|null; transfer:string|null}>`
    WITH owners(owner,item,transfer) AS (
      SELECT acquisition_id,item_id,NULL FROM lifecycle_acquisition_items WHERE reserved=1 AND item_id IN (${values(items)})
      UNION ALL SELECT acquisition_id,NULL,transfer_id FROM lifecycle_acquisition_transfers WHERE transfer_id IN (${values(transfers)})
    )
    SELECT o.owner,o.item,o.transfer FROM owners o LEFT JOIN lifecycle_acquisitions a ON a.id=o.owner
    WHERE a.finished_at IS NULL OR EXISTS(SELECT 1 FROM operations j WHERE ${liveAcquisitionWriter(sql`o.owner`)})
    ORDER BY o.owner,o.item,o.transfer LIMIT 5001`));
  if (writers.length>limit) return snapshot(false);
  for (const row of writers) {
    const owner = node("acquisition",row.owner);
    pin(owner,"writer");
    if (row.item) {
      link(owner,node("item",row.item));
      if (transfers.length) link(owner,pending(row.item));
    }
    if (row.transfer) link(owner,node("transfer",row.transfer));
  }
  return snapshot(true);
}

// The preview is hypothetical. Only the committed, detached snapshot may
// authorize deletion. Re-read it inside every filesystem mutation fence.
export function protectedFiles(db:Database, fileLocations:LocationReader, fileIds:readonly string[], owners:readonly FileOwner[],
  mode:"preview"|"authorize"|"recheck") {
  const ids = [...new Set(fileIds)];
  if (!ids.length) return [];
  const graph = ownership(db,fileLocations,{files:ids,owners});
  const candidates = ids.map(id=>({kind:"file" as const,id}));
  const now = new Date().toISOString();
  const released = new Set(owners.map(row=>row.item));
  const allowed = mode==="preview"
    ? previewSweep(graph,candidates,[...released].map(id=>({kind:"item",id})),now)
    : mode==="authorize" ? authorizeSweep(db,graph,candidates,now) : sweep(graph,candidates,now);
  const removable = new Set(allowed.map(row=>row.id));
  return ids.filter(id=>!removable.has(id));
}
