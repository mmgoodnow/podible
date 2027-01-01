import { managedObjectRoot, readManagedObject, resolveManagedSource } from "../../media/managed-object";
import type { Database } from "bun:sqlite";
import { lstatSync, readlinkSync, realpathSync } from "node:fs";
import path from "node:path";
import { sql, typedAll, typedGet, typedIterate } from "@podible/database";
import { builtinIdentities } from "@podible/application/formats";
import { videoLink } from "../../db/lifecycle/video-links";
import { tvFileGroup } from "../../db/lifecycle/video-members";
import { verifiedSelection } from "../../db/lifecycle/availability";
import { isBookEditionBlocked } from "../../db/lifecycle/book-editions";
import { acceptedDefects } from "@podible/lifecycle/defect-facts";
import { previousExtents } from "@podible/lifecycle/publication-facts";
import { playbackRecord, type InspectionRecord } from "../../db/lifecycle/playback-record";
import { attemptDemand, blockedOffer, hasDefects, incompleteClaims, reservationManifest } from "@podible/lifecycle/store";
import { publishedVideoTerms, videoReadingProfile } from "@podible/video/quality";
import { movieQueryEvidence, movieSearchIds, tvSearchEvidence } from "../../media/indexer-coordinates";
import { tvRoster } from "./engine-tv-catalog";
import type { Catalog, Some, Term } from "@podible/engine/values/evidence";
import type { Defect, Demand, File, ImportGrant, Inspection, LocalVersion, Restoration, Version } from "@podible/engine/values/engine";
import { titleTerms } from "../../lifecycle-matching";
import { MovieRepo } from "../../movies/repo";
import { TvRepo } from "../../tv/repo";
import { fingerprint, RankingStore } from "@podible/lifecycle/rankings";
import { bookPerformance } from "../../db/lifecycle/book-performance";
import { bookManualSelectionKey } from "../../library/quality-intent";
import { readBookSelection } from "../../media/book-selection";
import { releaseOfferFromResult, releaseOfferSchema, type ReleaseOffer } from "../../media/release-offer";

type Row = {
  acquisition: string; item: string; work: string; format: string; request: string | null;
  user: number | null; source: string | null; created: string | null;
  active: string | null; publisher: string | null;
};
export type Origin = { acquisition: string; transfer: string; release: string; offer: string; native: string };
export type Retained = { file: File; offer: string; path: string; origin: Origin };

function required<T>(rows: readonly T[]): Some<T> {
  if (!rows.length) throw Error("Empty catalog scope");
  return rows as Some<T>;
}

// Never infer consent from the catalog. Only the acquisition reservation
// and current claimants authorize work, even if other episodes are visible.
export function reservations(db: Database, acquisitionId: string) {
  return typedAll(db, sql<Row>`
    SELECT a.id AS acquisition, i.id AS item, i.work_id AS work, i.format,
      m.request_id AS request, d.user_id AS user, d.source, d.created_at AS created,
      p.version_id AS active, p.publisher_id AS publisher
    FROM lifecycle_acquisitions a
    JOIN (${sql.raw(attemptDemand)}) m ON m.acquisition_id=a.id
    JOIN lifecycle_items i ON i.id=m.item_id
    LEFT JOIN lifecycle_requests d ON d.id=m.request_id
    LEFT JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
    WHERE a.id=${acquisitionId} AND a.status='open' AND a.reservation_manifest=${sql.raw(reservationManifest)}
    ORDER BY i.id,m.request_id`);
}

// The managed object may outlive the transfer path. Both must still
// describe the exact inode and revision observed during inspection.
export function fileIdentity(file: File, at = file.pathRef) {
  let object = at;
  if (lstatSync(at).isSymbolicLink()) {
    if (at!==file.pathRef) throw Error("Changed or unsafe publication source");
    try { object = resolveManagedSource(managedObjectRoot(readlinkSync(at)),at,true); }
    catch (cause) { throw Error("Changed or unsafe publication source", { cause }); }
  }
  const stat = lstatSync(object, { bigint: true });
  let inspected = file.pathRef;
  if (object===at && at===file.pathRef && fingerprint([String(stat.dev),String(stat.ino),at])!==file.id) {
    // A second seed can cite a sealed recording after the first torrent
    // has retired. Its original inspected path lives in the receipt.
    const record=readManagedObject(managedObjectRoot(object),object,{sizeBytes:file.bytes});
    if (record?.presence!=="present") throw Error("Changed or unsafe publication source");
    inspected=record.source;
  }
  const id = fingerprint([String(stat.dev), String(stat.ino), inspected]);
  const revision = fingerprint([id, String(stat.mtimeNs), file.bytes]);
  if (!stat.isFile() || stat.size !== BigInt(file.bytes) || file.bytes <= 0 ||
      realpathSync(path.dirname(object)) !== path.dirname(object) || file.id !== id || file.revision !== revision)
    throw Error("Changed or unsafe publication source");
  if (at !== file.pathRef && readManagedObject(managedObjectRoot(at),at,
      {source:file.pathRef,sizeBytes:file.bytes})?.presence!=="present")
    throw Error("Unverified managed publication");
  return [file.id, file.revision, file.pathRef, stat.dev, stat.ino, stat.size, stat.mtimeNs].map(String);
}

// Feed evaluation needs the incumbent before an acquisition exists. Read
// the same proof that gates publication. An old or damaged publication is
// explicitly unknown, never evidence that the item has no current copy.
type ActiveMedia = { files: File[]; inspections: Inspection[]; retained?:Retained[] };
export function readActive(db: Database, item: string, media?: ActiveMedia): Version | undefined | "unverified" {
  return inspectActive(db, item, undefined, media);
}

// A missing projection cannot prove availability. For an additive repair,
// verify the selected object against the same publication proof, requiring
// the exact original destination and the absence of a competing link.
type MissingView = { object: string; link: string };
export function readViewSource(db: Database, item: string, expected: MissingView) {
  return inspectActive(db, item, expected);
}

function inspectActive(db: Database, item: string, expected?: MissingView, media?: ActiveMedia): Version | undefined | "unverified" {
  const row = typedGet(db, sql<Pick<Row, "active" | "publisher" | "item" | "format">>`
    SELECT p.version_id AS active, p.publisher_id AS publisher, i.id AS item, i.format
    FROM lifecycle_items i JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
    WHERE i.id=${item}`);
  if (!row) return;
  try {
    return activeVersion(db, row, media?.retained ?? [], expected, media);
  } catch (error) {
    // SQL failures must abort the transaction, not turn a failed read into
    // an ignored release. Unavailable files and invalid proof are inconclusive.
    if (!(error instanceof Error) || error.name === "SQLiteError") throw error;
    return "unverified";
  }
}

// An append can reuse files inspected in an earlier acquisition. Recover
// those exact receipts by origin, never by counting files or positions.
export function retainedMedia(version: Version, observations: readonly InspectionRecord[],
  retained: readonly Retained[], media: ActiveMedia) {
  const members = version.content.kind === "whole" ? version.content.content :
    version.content.parts.flatMap(part => part.content);
  const inspections = new Map<string, Inspection>();
  const files = new Map<string, File>();
  for (const {file,path,origin} of retained) {
    const claims = members.filter(m => m.file === file.id && m.revision === file.revision);
    if (!claims.length || files.has(file.id)) throw Error("Ambiguous recording file");
    for (const member of claims) {
      const receipt = observations.find(c => c.inspection.id===member.inspection);
      if (!receipt || receipt.inspection.transfer!==origin.transfer ||
          receipt.inspection.expected?.revision!==origin.native || receipt.inspection.input.release!==origin.offer ||
          fingerprint(receipt.inspection.input)!==fingerprint(member.reading.input) ||
          !receipt.inspection.bindings.some(b => b.index===member.index && b.file===file.id && b.revision===file.revision) ||
          !receipt.files.some(f => f.id===file.id && f.revision===file.revision && f.pathRef===file.pathRef &&
            f.device===file.device && f.bytes===file.bytes)) throw Error("Changed recording inspection");
      inspections.set(member.inspection,receipt.inspection);
    }
    files.set(file.id,{...file,pathRef:path});
  }
  if (members.some(m => files.get(m.file)?.revision!==m.revision)) throw Error("Missing recording source");
  for (const [id,file] of files) if (!media.files.some(f => f.id===id)) media.files.push(file);
  for (const [id,receipt] of inspections) if (!media.inspections.some(i => i.id===id)) media.inspections.push(receipt);
}

// An existing selection needs its original staged reading, the activation
// that used it and the matching, still present destination. A legacy row
// alone cannot supply an engine version, its quality or a replacement grant.
function activeVersion(db: Database, row: Pick<Row, "active" | "publisher" | "item" | "format">,
  retained: Retained[], expected?: MissingView, media?: ActiveMedia): Version {
  if (!row.active || !row.publisher) throw Error("Unsupported existing publication");
  const { version, inspections, publication, proof } = playbackRecord(db, {
    active: row.active, publisher: row.publisher, item: row.item,
  });
  const active: Version = { ...version, status: "active" };
  if (row.format === "audio" || row.format === "ebook") {
    if (expected) throw Error("Expected a video publication");
    const files = typedAll(db, sql<Origin & { path: string; source: string; size: number; offer: string }>`
      SELECT c.path, k.source_path AS source, c.size_bytes AS size, t.offer_key AS offer, t.native_id AS native,
        s.acquisition_id AS acquisition, o.transfer_id AS transfer, o.release_id AS release
      FROM lifecycle_version_files f JOIN lifecycle_files c ON c.id=f.file_id
      JOIN asset_file_keys k ON k.inventory_id=f.file_id JOIN assets a ON a.id=k.asset_id
      JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
      JOIN lifecycle_transfers t ON t.id=o.transfer_id AND t.client_id<>'' AND t.native_id<>''
        AND t.id='torrent:' || t.client_id || ':' || t.native_id
      WHERE f.version_id=${row.active} AND f.item_id=${row.item} AND f.version_id='book:' || a.manifestation_id
        AND o.release_id='book:' || a.source_release_id ORDER BY f.sequence`);
    const bindings = publication.bindings;
    if (files.length !== bindings.length || proof.output.objects.length !== files.length)
      throw Error("Incomplete recording");
    const recording: Retained[] = [];
    const identities = files.map(({ path, source, size, offer, ...origin }, i) => {
      const binding = bindings[i]!;
      if (!source || proof.output.objects[i].path !== path) throw Error("Recording destination changed");
      const file: File = { id: binding.file, revision: binding.revision, bytes: size,
        pathRef: source, device: String(lstatSync(path, { bigint: true }).dev) };
      recording.push({ file, offer, path, origin: { ...origin, offer } });
      return fileIdentity(file, path);
    });
    if (proof.evidence !== fingerprint([active.id, row.item, bindings, identities]))
      throw Error("Recording identity changed");
    if (media) retainedMedia(active,inspections,recording,media);
    retained.push(...recording);
    return active;
  }
  if ((row.format !== "movie" && row.format !== "tv") || version.content.kind !== "whole" ||
      version.content.content.length !== 1) throw Error("Unsupported existing version");
  const files = typedAll(db, sql<Origin & { path: string; file: string; size: number }>`
    SELECT c.path, c.id AS file, c.size_bytes AS size, s.acquisition_id AS acquisition,
      o.transfer_id AS transfer, o.release_id AS release, t.offer_key AS offer, t.native_id AS native
    FROM lifecycle_versions v JOIN lifecycle_version_files f ON f.version_id=v.id
    JOIN lifecycle_files c ON c.id=f.file_id
    JOIN lifecycle_file_sources s ON s.version_id=v.id AND s.item_id=f.item_id AND s.file_id=f.file_id
    JOIN lifecycle_version_origins o ON o.version_id=v.id AND o.acquisition_id=s.acquisition_id AND o.part=s.part
    JOIN lifecycle_transfers t ON t.id=o.transfer_id
    WHERE v.id=${row.active} AND v.acquisition_id=s.acquisition_id AND f.item_id=${row.item}`);
  const member = version.content.content[0];
  const inspection = inspections.find(c => c.inspection.id === member.inspection);
  const file = inspection?.files.find(f => f.id === member.file && f.revision === member.revision);
  const { object, link, id } = proof.output;
  const assignment=videoLink(db,row.active,row.item);
  if (files.length !== 1 || !file || !inspection || !assignment || assignment.file!==files[0]!.file ||
      path.join(path.dirname(path.dirname(object)),"views","plex",row.format==="tv" ? "tv" : "movies",assignment.relativePath)!==link ||
      !inspection.inspection.bindings.some(b => b.index === member.index && b.file === file.id && b.revision === file.revision) ||
      row.active !== row.format + ":" + id ||
      files[0]!.file !== "managed:" + fingerprint([file.id, file.revision]) ||
      files[0]!.size !== file.bytes || files[0]!.path !== path.basename(object) ||
      (expected ? expected.link !== link || expected.object !== object || !!lstatSync(link, { throwIfNoEntry: false })
        : realpathSync(link) !== object) ||
      proof.evidence !== fingerprint([active.id, row.item, publication.bindings, [fileIdentity(file, object)]]))
    throw Error("Existing video destination changed");
  // Retain observed identities and provenance. Access the bytes through the
  // verified managed object, even if the original transfer was retired.
  if (media) {
    const {acquisition,transfer,release,offer,native}=files[0]!;
    media.retained?.push({file,offer,path:object,origin:{acquisition,transfer,release,offer,native}});
    if (!media.inspections.some(i => i.id === inspection.inspection.id)) media.inspections.push(inspection.inspection);
    if (!media.files.some(f => f.id === file.id)) media.files.push({ ...file, pathRef: object });
  }
  return { ...active, ...publishedVideoTerms(active) };
}

// A sibling publication must match the same catalog subject. For a series,
// that means the exact episode, even when a single version holds a season.
export function localVersions(db: Database, request: LibraryRequest, source?: string) {
  if (request.selected || request.restored) return [];
  const {work,items}=request.catalog;
  const group=source && (request.tv ? tvFileGroup(db,source) : [source]);
  const binding=request.movie ? builtinIdentities[1] : request.tv ? builtinIdentities[2] : builtinIdentities[0];
  const rows=typedAll(db,sql<Pick<Row,"active"|"publisher"|"item"|"format"> & {subject:string}>`
    SELECT p.version_id AS active,p.publisher_id AS publisher,i.id AS item,i.format,
      ${request.tv ? sql`ep.episode_key` : sql`i.work_id`} AS subject
    FROM lifecycle_items i JOIN lifecycle_publications p ON i.id=p.item_id
    JOIN ${verifiedSelection(db,binding)} v ON v.item_id=i.id AND v.version_id=p.version_id
    ${request.tv ? sql`JOIN tv_episodes ep ON ep.id=v.episode_id` : sql``}
    WHERE i.work_id=${work} AND i.format=${request.stored}
      AND p.status='active' AND p.publisher_id IS NOT NULL
      ${group ? sql`AND i.id IN (SELECT value FROM json_each(${JSON.stringify(group)}))` : sql``}
      AND EXISTS(SELECT 1 FROM lifecycle_demands d WHERE d.item_id=i.id AND d.withdrawn_at IS NULL)
      AND NOT EXISTS(SELECT 1 FROM lifecycle_suspensions WHERE item_id=i.id)
    ORDER BY i.id`);
  const subjects=new Map(items.map(i=>[i.subject,i.id]));
  const verified=rows.flatMap(row=>{
    if (!subjects.has(row.subject) || subjects.get(row.subject)===row.item) return [];
    const retained:Retained[]=[];
    const media:ActiveMedia={files:[],inspections:[],retained};
    const version=readActive(db,row.item,media);
    if (!version || version==="unverified") return [];
    const blocked=reportedDefects(db,[row.item]).some(d=>d.version===version.id) ||
      (!!request.book && isBookEditionBlocked(db,Number(row.active!.split(":")[1]))) ||
      media.inspections.some(i=>blockedOffer(db,{key:i.input.release,infoHash:i.expected?.revision ?? null}));
    const extents=version.content.kind==="parts" ? previousExtents(db,request.acquisition,[row.item]) : undefined;
    const revision=fingerprint([row,version,retained,blocked,extents]);
    const facts:LocalVersion={subject:row.subject,publication:row.active!,version,revision,blocked,
      files:media.files,inspections:media.inspections,...(extents && {extents})};
    return [{facts,retained,storage:row.active!}];
  });
  const byItem=new Map(verified.map(v=>[v.facts.version.item,v]));
  return verified.filter(({facts,storage})=>{
    const item=facts.version.item;
    if (source && source!==item) return false;
    if (!request.tv) return true;
    const required=group || tvFileGroup(db,item);
    return required.includes(item) && required.every(id=>{
      const member=byItem.get(id);
      return member?.storage===storage && (id===item || !member.facts.blocked);
    });
  });
}

export { previousExtents };

// The current reservation can carry a choice even before a first publication.
// Only its owner receives the private transport details. All other observers
// see the same release identities, including the order of an explicit group.
function selection(db: Database, item: string): Pick<Demand, "pin"> & {owner?:string; offers?:ReleaseOffer[]; importGrant?:ImportGrant} {
  const [format, id, policy] = item.split(":");
  const [pending, conflict] = typedAll(db, sql<{owner:string; fixed:string|null; offer:string|null; independent:number}>`
    SELECT a.id AS owner,a.decision_json->>'$.fixedSelection' AS fixed,a.decision_json->'$.manualOffer' AS offer,
      (a.authority='independent' AND a.required_request_id IS NULL AND a.reservation_manifest=json_array(m.item_id)
        AND NOT ${sql.raw(incompleteClaims)}
        AND NOT EXISTS(SELECT 1 FROM lifecycle_suspensions WHERE item_id=m.item_id)) AS independent
    FROM lifecycle_acquisition_items m JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
    WHERE m.item_id=${item} AND m.reserved=1 AND a.status='open'
      AND (a.decision_json->>'$.fixedSelection' IS NOT NULL OR a.decision_json->>'$.manualOffer' IS NOT NULL)
    LIMIT 2`);
  if (conflict) throw Error("Competing manual selections");
  if (pending) {
    const {owner, fixed, offer} = pending;
    if (fixed !== null && offer !== null) throw Error("Ambiguous manual selection");
    if (fixed !== null) {
      if (policy !== undefined || (format !== "audio" && format !== "ebook")) throw Error("Invalid selection scope");
      const plan = readBookSelection({rankings:new RankingStore(db)}, fixed, Number(id), format);
      const offers = plan.selection.parts.map(releaseOfferFromResult);
      const releases = required(offers.map(o => o.key));
      if (new Set(releases).size !== releases.length) throw Error("Duplicate selected release");
      if (!pending.independent) throw Error("Missing independent import authority");
      return {owner, offers, importGrant:{owner,item,selection:fixed,releases}, pin:releases.length === 1 ? {kind:"release",id:releases[0],revision:fixed} :
        {kind:"ordered", id:fixed, releases}};
    }
    const selected = releaseOfferSchema.parse(JSON.parse(offer!));
    const {key,provider,title,sizeBytes,infoHash} = selected;
    return {owner, offers:[selected], pin:{kind:"release", id:key, revision:fingerprint([provider,title,sizeBytes,infoHash])}};
  }
  // A saved book edition hold continues after its original acquisition closes.
  if (policy !== undefined || (format !== "audio" && format !== "ebook")) return {};
  const key = bookManualSelectionKey(Number(id), format);
  const choice = typedGet(db, sql<{id:string; selection:string|null; hold:string|null; held:number|null}>`
    SELECT coalesce(r.version->>'$.id',p.version_id) AS id,s.value_json AS hold,
      r.version->>'$.held' AS held,a.decision_json->>'$.fixedSelection' AS selection
    FROM lifecycle_publications p LEFT JOIN app_state s ON s.key=${key}
    LEFT JOIN lifecycle_acquisitions a ON a.id=p.publisher_id
    LEFT JOIN lifecycle_playback_records r USING(item_id,version_id,publisher_id)
    WHERE p.item_id=${item} AND p.status='active'`);
  if (!choice || (!choice.selection && !choice.held && (!choice.hold || choice.hold==="null"))) return {};
  if (choice.selection) readBookSelection({rankings:new RankingStore(db)}, choice.selection, Number(id), format);
  return {pin:{kind:"hold",id:choice.id,revision:fingerprint([choice.selection,choice.hold])}};
}

export function selectionPin(db: Database, item: string): Pick<Demand, "pin"> {
  const {pin} = selection(db,item);
  return pin ? {pin} : {};
}

// Reports are scoped to the requested item. Preserve the source rejection
// after repair so a later feed announcement cannot reinstall the same copy.
export function reportedDefects(db: Database, items: readonly string[],
  active: readonly Version[] = [], inspections: readonly Inspection[] = []): Defect[] {
  const defects = acceptedDefects(db, items);
  // A confirmed source failure only invalidates a current version when
  // its committed bindings prove that the source actually supplied it.
  if (hasDefects(db)) for (const version of active) {
    const body = version.content;
    const members = body.kind==="whole" ? body.content : body.parts.flatMap(p=>p.content);
    for (const m of members) {
      const proof=inspections.find(i=>i.id===m.inspection);
      if (!proof?.expected || proof.input.release!==m.reading.input.release ||
          !proof.bindings.some(b=>b.file===m.file && b.revision===m.revision && b.index===m.index)) continue;
      const source={release:proof.input.release,identity:proof.expected.revision};
      if (!blockedOffer(db,{key:source.release,infoHash:source.identity},proof.transfer)) continue;
      defects.push({id:fingerprint([version.id,proof.id,m.file]),item:version.item,version:version.id,file:m.file,
        source,problem:"withdrawn-release",evidence:{kind:"check",inspection:proof.id}});
    }
  }
  return defects;
}

// A successful eviction rollback records the waiting writer, exact version
// and original publisher. This proves restored playback only, never a grant
// to upgrade an unsupported publication or to replace a different selection.
export function restoredSelections(db: Database, acquisition: string, ids: string[]) {
  const rows = typedAll(db,sql<Restoration>`
    WITH restored AS MATERIALIZED (
      SELECT h.item_id, h.reference AS proof FROM lifecycle_acquisition_items m
      JOIN lifecycle_events h ON h.item_id=m.item_id
      WHERE m.acquisition_id=${acquisition} AND m.reserved=1 AND h.event='restored'
    )
    SELECT p.item_id AS item,p.version_id AS version,p.publisher_id AS publisher,e.id AS eviction
    FROM restored h JOIN lifecycle_publications p ON p.item_id=h.item_id AND p.status='active'
    JOIN lifecycle_evictions e ON e.id=(h.proof ->> '$.eviction')
    JOIN lifecycle_acquisitions a ON a.id=(h.proof ->> '$.writer')
    WHERE a.id=${acquisition} AND a.reason='initial' AND a.authority='request'
      AND (h.proof ->> '$.version')=p.version_id AND (h.proof ->> '$.publisher') IS p.publisher_id
      AND e.finished_at IS NOT NULL AND (e.result_json ->> '$.outcome')='superseded'
      AND (a.decision_json ->> '$.fixedSelection') IS NULL
      AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=a.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_engine_work w
        LEFT JOIN lifecycle_engine_checkpoints c USING(acquisition_id)
        LEFT JOIN lifecycle_engine_pending e ON w.decided=0 AND e.acquisition_id=w.acquisition_id AND e.turn=0
        WHERE w.acquisition_id=a.id AND (w.turn<>0 OR CASE WHEN w.decided
          THEN json_type(c.input,'$.event.restored') ELSE json_type(e.event,'$.restored') END IS NOT 'array'))
    ORDER BY p.item_id`);
  return rows.length === ids.length && rows.every((r,i) => r.item === ids[i]) ? rows : undefined;
}

// Missing claims, suspensions and expired authority are not a withdrawal.
// Establish positive history for every reserved item. The host must still
// match the exact previous claimants and a committed registration intent.
function withdrawnClaims(db: Database, acquisition: string, items: string[], requireUser: boolean): Demand[] | undefined {
  const history = typedAll(db,sql<{ request:string; item:string; user:number|null; source:string; created:string;
    withdrawn:string|null; incomplete:number }>`
    SELECT d.id AS request,m.item_id AS item,d.user_id AS user,d.source,d.created_at AS created,
      d.withdrawn_at AS withdrawn,${sql.raw(incompleteClaims)} AS incomplete
    FROM lifecycle_acquisitions a JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id AND m.reserved=1
    LEFT JOIN lifecycle_demands d ON d.item_id=m.item_id AND (a.required_request_id IS NULL OR d.id=a.required_request_id)
    WHERE a.id=${acquisition} AND a.status='open' AND a.authority='request'
      AND a.reservation_manifest=${sql.raw(reservationManifest)}
      AND m.item_id IN (SELECT value FROM json_each(${JSON.stringify(items)}))
    ORDER BY m.item_id,d.id`);
  if (!items.every(id => history.some(d => d.item===id)) || history.some(d => !d.withdrawn || d.incomplete || (requireUser && d.user === null)))
    return;
  return history.map(row => ({ id:JSON.stringify([row.request,row.item]), item:row.item,
    actor:row.user === null ? row.request : String(row.user), source:row.source, generation:Date.parse(row.created),
    purpose:"library", state:"withdrawn" }));
}

export function reservationAudience(db: Database, claims: Row[], options: {
  recovery: boolean; requireUser?: boolean; pin?: typeof selectionPin; importGrant?: ImportGrant;
}) {
  const { acquisition } = required(claims)[0];
  if (options.requireUser && claims.some(row => row.request !== null &&
      (!row.request || !row.created || !row.source || row.user === null)))
    throw Error("Missing ordered demand");
  const demands: Demand[] = claims.flatMap(row => row.request && row.created && row.source ? [{
    id: JSON.stringify([row.request, row.item]), actor: row.user === null ? row.request : String(row.user),
    source: row.source, generation: Date.parse(row.created), item: row.item,
    purpose: "library", state: "wanted", ...options.pin?.(db, row.item),
  }] : []);
  const ids = [...new Set(claims.map(row => row.item))];
  // Keep the sealed scope for origin and transfer checks. A fully withdrawn
  // member grants no work, even while other members are still requested.
  const absent = ids.filter(id => id !== options.importGrant?.item && !demands.some(d => d.item === id));
  const proof = absent.length && (demands.length || options.recovery)
    ? withdrawnClaims(db, acquisition, absent, !!options.requireUser) : undefined;
  if (absent.length && !proof) throw Error("Missing live demand for a reserved item");
  return { demands, ids, released: demands.length ? proof : undefined, withdrawn: demands.length ? undefined : proof };
}

export function readRequest(db: Database, acquisitionId: string, recovery = false) {
  const claims = reservations(db, acquisitionId);
  const { acquisition, work, format: stored } = required(claims)[0];
  if (claims.some(row => row.work !== work || row.format !== stored)) throw Error("Mismatched acquisition scope");
  const selections = new Map([...new Set(claims.map(c => c.item))].map(item => [item, selection(db,item)]));
  const chosen = [...selections.values()].find(s => s.owner === acquisition);
  if (chosen && selections.size !== 1) throw Error("Ambiguous selection scope");
  const importGrant = chosen?.importGrant;
  const { demands, withdrawn, released, ids } = reservationAudience(db, claims, { recovery, importGrant, pin: (_,item) => {
    const pin = selections.get(item)?.pin;
    return pin ? {pin} : {};
  } });
  const selected = chosen?.offers;
  const performance = bookPerformance(db, acquisitionId, work, stored, ids);
  const retained: Retained[] = [];
  const media: ActiveMedia = { files: [], inspections: [] };
  const restored = claims.every(c => c.active) ? restoredSelections(db, acquisition, ids) : undefined;
  const active = restored ? [] : ids.flatMap(item => {
    const row = claims.find(c => c.item === item)!;
    return row.active && row.publisher !== acquisition ? [activeVersion(db, row, retained, undefined, media)] : [];
  });
  const files = media.files;
  const extents = previousExtents(db, acquisitionId, ids);
  const manifestation = retained.length ? Number(claims[0]!.active!.split(":")[1]) : null;
  return { acquisition, demands, selected, importGrant, withdrawn, released, active, restored, files, inspections: media.inspections, extents, retained, manifestation,
    defects: reportedDefects(db, ids, active, media.inspections),
    publisher: claims[0]!.publisher, performance: performance?.request,
    ...projectCatalog(db, work, stored, ids, performance?.identity) };
}

// A matching alias is still a possible reference. Tell the reader which
// names are shared without loading other films, their requests or versions.
function ambiguousMovieNames(db:Database, movie:{id:number;year:number|null}, names:readonly string[]) {
  const normalize=(name:string)=>titleTerms(name).join(" ");
  const keys=names.map(normalize);
  const pending=new Set(keys);
  const others=typedIterate(db,sql<{title:string;original:string|null}>`
    SELECT metadata_json->>'$.title' AS title,metadata_json->>'$.originalTitle' AS original
    FROM movies WHERE id<>${movie.id}
      AND (${movie.year} IS NULL OR metadata_json->>'$.year' IS NULL OR metadata_json->>'$.year'=${movie.year})`);
  for (const {title,original} of others) {
    pending.delete(normalize(title));
    if (original) pending.delete(normalize(original));
    if (!pending.size) break;
  }
  return names.filter((_,index)=>!pending.has(keys[index]!));
}

// Feed discovery and acquisitions interpret the same names, item numbers and
// eligibility dates. Only readRequest above can confer authority to act.
export function projectCatalog(db: Database, work: string, stored: string, ids: string[],
  requiredIdentity?: Term[]) {
  const format = stored === "audio" ? "audiobook" : stored;
  const workId = Number(work.split(":")[1]);
  const target = Number(ids[0]!.split(":")[1]);
  const readOnly = () => { throw Error("Attempted a catalog write"); };
  const movie = stored === "movie" ? new MovieRepo(db, readOnly).movie(workId) : null;
  const tv = stored === "tv" ? new TvRepo(db, readOnly).entry(workId) : null;
  const book = stored === "audio" || stored === "ebook"
    ? typedGet(db, sql<{ title: string; author: string }>`SELECT title,author FROM books WHERE id=${workId}`) : null;
  const title = movie?.title ?? tv?.title ?? book?.title;
  if (!title) throw Error("Missing acquisition catalog entry");
  const names = required([...new Set([title, ...(tv?.aliases ?? []), ...(movie ? [movie.originalTitle] : [])].filter(Boolean))]);
  const properties: Term[] = [];
  if (book) properties.push(["author", book.author]);
  const year = movie?.year ?? tv?.year;
  if (year) properties.push(["year", String(year)]);
  const subjects = required(tv ? tv.episodes.map(ep => ({
    id: ep.key, titles: [ep.title], properties: [] as Term[],
  })) : [{ id: work, titles: [title], properties }]);
  const items = ids.map(id => {
    const episode = tv?.episodes.find(ep => id === "tv:" + target + ":" + ep.id);
    if (tv && !episode) throw Error("Episode missing from catalog");
    // A separately requested performance needs evidence for its own
    // identity. Its title alone cannot authorize the default book grant.
    const unknown = (book && id !== stored + ":" + workId && !requiredIdentity) || (episode && !episode.airDate);
    const identity: Term[] = requiredIdentity ?? [];
    return { id, format, identity, subject: episode?.key ?? work,
      ...(unknown && { unknownEligibility: true as const }),
      ...(episode?.airDate && { eligibleAt: new Date(episode.airDate).toISOString() }) };
  });
  // Include future and unrequested members in the roster, never in the
  // set of authorized items. Season membership follows public aired numbers.
  const roster = tv && tvRoster(db,work,tv,target);
  const { seasons, tables, groups } = roster ?? {seasons: new Map<number,string[]>(),tables:[],groups:[]};
  const policy = (movie || tv) && typedGet(db, sql<{ policy_json: string }>`
    SELECT policy_json FROM ${sql.table(movie ? "movie_target_keys" : "tv_target_keys")} WHERE id=${target}`);
  const profile = policy ? videoReadingProfile(JSON.parse(policy.policy_json)) : undefined;
  // A reading can leave a required edition unresolved until the file list.
  // Use the target profile for both the catalog identity and the final gate.
  const identity = profile?.require?.flat().filter(([key]) => key === "cut");
  if (identity?.length) for (const item of items) item.identity = identity;
  const ambiguousNames = movie ? ambiguousMovieNames(db,movie,names) : [];
  const itemSets = [...seasons].map(([season, members]) => ({ id: work + ":season:" + season, items: required(members) }));
  const requested = items.map(i=>i.subject);
  const selected = new Set(requested);
  const series = tv && tvSearchEvidence(tv,tv.episodes.filter(ep=>selected.has(ep.key)));
  const run = groups.find(group=>requested.every(id=>group.subjects.includes(id)));
  // One provider operation. Try one narrower text form first, then fall
  // back only when the provider returned no results. IDs never come from a model.
  const primary = series?.evidence.query ?? (movie ? movieQueryEvidence(movie).query :
    book?.author.trim() ? title + " " + book.author.trim() : title);
  const alternate = [run?.names[0], ...names.slice(1),title].find(name=>name && name!==primary);
  const searchOptions = movie ? {ids:movieSearchIds(movie)} : series?.options;
  const searches = [primary,...(alternate ? [alternate] : [])].map((text,i)=>({
    id:work+":"+format+(i ? ":alternate" : ""), group:i && run?.names.includes(text) ? run.id : work,
    subjects:requested, text,
  }));
  // A different query can find the same evidence. Keep provider and text
  // search tactics out of the revision that authorizes pending effects.
  const revision = fingerprint([work, names, properties, subjects, items, tables,
    ...itemSets, ...ambiguousNames, ...(profile ? [profile] : []), ...groups]);
  const source = { provider: "catalog", revision };
  const catalog: Catalog = {
    work, revision, subjects, items, ...(itemSets.length && { itemSets }),
    groups: [{ id: work, source, names, ...(ambiguousNames.length && { ambiguousNames }), subjects: required(subjects.map(s => s.id)), scope: "work", properties },
      ...groups.map(g=>({...g, source}))],
    numbers: tables.map(t=>({...t, source})), searches,
  };
  return { catalog, format, stored, target, workId, book, movie, tv, title, profile, searchOptions };
}

export type LibraryRequest = ReturnType<typeof readRequest>;
