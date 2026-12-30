import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { Playback, Publication, PublicationChange, PublishGrant, SequenceExtent, Transfer, Version }
  from "@podible/engine/values/publication";
import { fingerprint } from "./rankings";
import { assertVersionMembership } from "./versions";

// A recording can grow in place under a new writer. The item/version key
// survives supersession and the publisher names the last verified output.
// File ownership remains in version_files -> file_sources -> version_origins.
export type InspectionRecord = Omit<Extract<PublicationChange,{kind:"record-inspection"}>,"kind">;
type Activation = Extract<PublicationChange,{kind:"activate"}>;
type Key = {active:string; item:string; publisher:string};

type Observation = {value:string;seal:string;sequence:number;position:number};
function verified(row:Observation,acquisition:string,kind:string,ref:string) {
  if (row.seal!==fingerprint([acquisition,kind,ref,row.value,row.sequence,row.position]))
    throw Error("Changed source observation");
  return JSON.parse(row.value);
}

export function previousExtents(db: Database, acquisitionId: string | null, items: string[]) {
  const extents = new Map<string,SequenceExtent>();
  // Validate before looking inside the payload. A crossed item ID or a
  // reordered historical high-water mark cannot silently remove a gap.
  const rows = typedAll(db, sql<Observation & {owner:string;ref:string}>`
    SELECT acquisition_id owner,ref,value,seal,sequence,position FROM lifecycle_source_observations
    WHERE acquisition_id IN (SELECT acquisition_id FROM lifecycle_acquisition_items
      WHERE item_id IN (SELECT value FROM json_each(${JSON.stringify(items)})))
      AND acquisition_id IS NOT ${acquisitionId} AND kind='extent' ORDER BY sequence,position`);
  for (const row of rows) {
    const extent: SequenceExtent = verified(row,row.owner,"extent",row.ref);
    if (extent.id!==row.ref) throw Error("Changed recording extent");
    if (items.includes(extent.item)) extents.set(extent.id,extent);
  }
  return [...extents.values()];
}

function observation(db: Database, acquisition:string, kind:"inspection"|"transfer", ref:string) {
  const row = typedGet(db, sql<Observation>`SELECT value,seal,sequence,position FROM lifecycle_source_observations
    WHERE acquisition_id=${acquisition} AND kind=${kind} AND ref=${ref}`);
  return row ? verified(row,acquisition,kind,ref) : undefined;
}

export function observedTransfer(db:Database, acquisition:string, transfer:string): Transfer|undefined {
  return observation(db,acquisition,"transfer",transfer);
}

export function observedInspection(db:Database, acquisition:string, inspection:string): InspectionRecord|undefined {
  return observation(db,acquisition,"inspection",inspection);
}

function sources(db: Database, key:Key) {
  assertVersionMembership(db,key.active);
  return typedAll(db,sql<{owner:string;transfer:string;offer:string;native:string}>`
    SELECT s.acquisition_id AS owner,o.transfer_id AS transfer,t.offer_key AS offer,t.native_id AS native,
      o.release_id,f.file_id,f.sequence,l.path,l.size_bytes
    FROM lifecycle_version_files f JOIN lifecycle_files l ON l.id=f.file_id
    JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
    JOIN lifecycle_transfers t ON t.id=o.transfer_id
    WHERE f.version_id=${key.active} AND f.item_id=${key.item} ORDER BY f.sequence,f.file_id`);
}

function receipt(db: Database,key:Key,version:Version,publication:Publication) {
  const rows = sources(db,key);
  if (version.item!==key.item || publication.version!==version.id || publication.result.kind!=="ready" ||
      !rows.length || rows.length!==publication.bindings.length) throw Error("Incomplete publication sources");
  const proof = JSON.parse(publication.result.proof);
  if (proof.id!==publication.id) throw Error("Publication receipt changed");
  const inspections = new Map<string,InspectionRecord>();
  const members = version.content.kind==="whole" ? version.content.content : version.content.parts.flatMap(part=>part.content);
  let index = -1;
  for (const m of members) {
    if (publication.bindings[index]?.file!==m.file) index++;
    const slot = publication.bindings[index], source = rows[index];
    if (!slot || !source || slot.index!==m.index || slot.file!==m.file || slot.revision!==m.revision ||
        m.reading.input.release!==source.offer) throw Error("Changed publication binding");
    const record = inspections.get(m.inspection) ?? observedInspection(db,source.owner,m.inspection);
    if (!record || record.inspection.id!==m.inspection || record.inspection.transfer!==source.transfer ||
        record.inspection.input.release!==source.offer ||
        !record.inspection.bindings.some(b=>b.index===m.index && b.file===m.file && b.revision===m.revision))
      throw Error("Missing publication inspection");
    inspections.set(m.inspection,record);
  }
  if (index+1!==rows.length) throw Error("Incomplete publication membership");
  const seal = fingerprint([key.active,key.item,key.publisher,version,publication,rows]);
  return {seal,proof,inspections:[...inspections.values()]};
}

export function playbackRecord(db:Database,key:Key) {
  const row=typedGet(db, sql<{version:string;publication:string;seal:string}>`
    SELECT version,publication,seal FROM lifecycle_playback_records
    WHERE version_id=${key.active} AND item_id=${key.item} AND publisher_id=${key.publisher}`);
  if (!row) throw Error("Unproven current version");
  const version: Version = JSON.parse(row.version), publication: Publication = JSON.parse(row.publication);
  const {seal,inspections,proof}=receipt(db,key,version,publication);
  if (row.seal!==seal) throw Error("Changed publication evidence");
  return {version,publication,proof,inspections};
}

// Keep the original selection and publisher when the very same stream
// gains a verified suffix. Never promote a new item using this operation.
export function refreshPlayback(db:Database,key:Key,prior:Version,version:Version,publication:Publication) {
  if (!db.inTransaction || prior.content.kind!=="parts" || version.content.kind!=="parts" ||
      prior.content.group!==version.content.group || version.content.parts.length<=prior.content.parts.length ||
      fingerprint(prior.content.parts)!==fingerprint(version.content.parts.slice(0,prior.content.parts.length)) ||
      !typedGet(db,sql`SELECT 1 FROM lifecycle_publications p JOIN lifecycle_playback_records r
        USING(version_id,item_id,publisher_id) WHERE p.version_id=${key.active} AND p.item_id=${key.item}
        AND p.publisher_id=${key.publisher} AND p.status='active' AND r.version->>'$.id'=${prior.id}`))
    throw Error("Changed shared playback");
  save(db,key,version,publication);
}

export function playbackEvidence(db:Database,key:Key,version:Version,publication:Publication) {
  const {seal}=receipt(db,key,version,publication);
  return {writer:key.publisher,recording:JSON.stringify(version),receipt:JSON.stringify(publication),receiptSeal:seal};
}

function save(db:Database,key:Key,version:Version,publication:Publication) {
  const evidence=playbackEvidence(db,key,version,publication);
  typedRun(db,sql`INSERT INTO lifecycle_playback_records(version_id,item_id,publisher_id,version,publication,seal)
    VALUES(${key.active},${key.item},${key.publisher},${evidence.recording},${evidence.receipt},${evidence.receiptSeal})
    ON CONFLICT(version_id,item_id) DO UPDATE SET publisher_id=excluded.publisher_id,
      version=excluded.version,publication=excluded.publication,seal=excluded.seal`);
}

// Retain only the latest observed facts under each writer's exact IDs.
// A missing grant on the first publish can never be filled by a retry.

export function projectObservations(db:Database, owner:string, sequence:number, changes:readonly PublicationChange[], grant?:PublishGrant) {
  if (grant!==undefined) typedRun(db,sql`INSERT INTO lifecycle_publish_grants(acquisition_id,handoff)
    VALUES(${owner},${grant ? JSON.stringify(grant) : null})
    ON CONFLICT(acquisition_id) DO NOTHING`);
  for (const [position,c] of changes.entries()) {
    if (c.kind==="set-acquisition" && c.acquisition.phase==="satisfied" && c.acquisition.remainingItems &&
        changes.some(change=>change.kind==="activate"))
      typedRun(db,sql`UPDATE lifecycle_publish_grants SET continuation=${JSON.stringify(c.acquisition.remainingItems)}
        WHERE acquisition_id=${owner} AND continuation IS NULL`);
    if (c.kind!=="record-transfer" && c.kind!=="record-inspection" && c.kind!=="set-extent") continue;
    const [kind,ref,value] = c.kind==="record-transfer" ? ["transfer",c.transfer.id,JSON.stringify(c.transfer)] as const :
      c.kind==="record-inspection" ? ["inspection",c.inspection.id,JSON.stringify({inspection:c.inspection,files:c.files})] as const :
        ["extent",c.extent.id,JSON.stringify(c.extent)] as const;
    typedRun(db,sql`INSERT INTO lifecycle_source_observations(acquisition_id,kind,ref,value,seal,sequence,position)
      VALUES(${owner},${kind},${ref},${value},${fingerprint([owner,kind,ref,value,sequence,position])},${sequence},${position})
      ON CONFLICT(acquisition_id,kind,ref) DO UPDATE SET value=excluded.value,seal=excluded.seal,
        sequence=excluded.sequence,position=excluded.position`);
  }
}

export function projectPlayback(db:Database,owner:string,state:Playback,change:Activation,converted?:string) {
  const version=state.versions.find(v=>v.id===change.version && v.item===change.item);
  const publication=state.publications.find(p=>p.version===change.version && p.result.kind==="ready" &&
    change.proofs.includes(p.result.proof));
  const active=converted ?? typedGet(db,sql<{id:string}>`SELECT version_id id FROM lifecycle_publications
    WHERE item_id=${change.item} AND publisher_id=${owner} AND status='active'`)?.id;
  if (!version || !publication || !active) throw Error("Activation without publication evidence");
  save(db,{active,item:change.item,publisher:owner},version,publication);
}
