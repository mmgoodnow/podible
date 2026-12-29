import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
import { z } from "zod";
import { journalDigest, RegistrationJournal, removalIntent, removalProofSchema, type IntentContract, type RegistrationRef } from "./registration";
import { consumerManifest, versionsWithOrigins } from "./inventory";
import { incompleteClaims, reservationManifest } from "./attempts";
import { registrationGraceEnd } from "@podible/engine/demand";
import { claimHistory } from "./claims";

type Registration = { id: string; clientId: string; nativeId: string };
type Proof = z.infer<typeof removalProofSchema>;
const commandSchema = z.strictObject({workId:z.string(),transferId:z.string(),operationId:z.string()});
type Command = z.infer<typeof commandSchema>;
const identity = (command: Command) => "item:" + journalDigest([command.workId,command.transferId,command.operationId]);
const reference = (t: Registration) => ({clientId:t.clientId,infoHash:t.nativeId});

const itemOperation = z.string().regex(/^item:[a-f0-9]{64}$/);
const itemIntent = removalIntent.extend({
  operationId:itemOperation, command:commandSchema, itemIds:z.array(z.string()).min(1),
  daemonIdentityDigest:z.string().regex(/^[a-f0-9]{64}$/),
  removalProof:removalProofSchema.nullable(),
}).refine(row => identity(row.command) === row.operationId,"Retirement command changed identity");
type ItemIntent = z.infer<typeof itemIntent>;
function revisions({clientId,infoHash,command,itemIds,daemonIdentityDigest}: Pick<ItemIntent,"clientId"|"infoHash"|"command"|"itemIds"|"daemonIdentityDigest">) {
  return {bindingDigest:journalDigest({clientId,infoHash,daemonIdentityDigest}),
    configurationDigest:journalDigest(command.workId), consumerRevision:journalDigest(itemIds)};
}
const itemContract: IntentContract<ItemIntent> = {schema:itemIntent,operation:itemOperation,revisions};

function pendingItems(db: Database) {
  return new RegistrationJournal(db).pendingIntents(itemContract);
}

// Call inside the request transaction, including existing members on renewal.
export function assertNoRetirement(db: Database, itemIds: readonly string[]): void {
  const items = new Set(itemIds);
  if (pendingItems(db).some(intent => intent.itemIds.some(id => items.has(id))))
    throw new Error("Item retirement in progress");
}

// A catalog page, a work or a prior attempt nominates IDs. None of them
// establishes registration ownership. A conflicting hold protects both
// the recorded client identity and the transfer the importer expected.
const knownRegistration = sql`t.client_id<>'' AND t.native_id<>''
  AND t.consumer_manifest=${sql.raw(consumerManifest)}
  AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h
    WHERE h.client_id IS NULL OR h.native_id IS NULL OR h.expected_transfer=t.id
      OR (h.client_id=t.client_id AND h.native_id=t.native_id))`;
const inventory = sql`registrations AS (
  SELECT t.id,t.client_id AS clientId,t.native_id AS nativeId,
    (SELECT count(*) FROM lifecycle_acquisition_transfers a WHERE a.transfer_id=t.id) AS attempts,
    (SELECT count(*) FROM lifecycle_version_origins v WHERE v.transfer_id=t.id) AS origins,
    EXISTS(SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id=t.id) AS seeded,
    (${knownRegistration}) AS proven
  FROM nominated n JOIN lifecycle_transfers t ON t.id=n.id
), candidates AS (
  SELECT id,clientId,nativeId,attempts,origins,seeded FROM registrations WHERE proven
)`;
type Candidate = Registration & { attempts:number; origins:number; seeded:number };
const oneRegistration = (id: string) => sql`WITH nominated(id) AS (SELECT ${id}), ${inventory}`;

// Maintenance can nominate an orphan or a particular historical download.
// Neither exception grants permission to release a seed registration.
export function maintenanceCandidate(db: Database, ref: RegistrationRef) {
  return typedGet(db, sql<Candidate>`
    WITH nominated AS (SELECT id FROM lifecycle_transfers WHERE client_id=${ref.clientId} AND native_id=${ref.infoHash}), ${inventory}
    SELECT * FROM candidates WHERE NOT seeded`);
}

// A sweep visits one historical origin per maintenance turn, independently
// of the daemon observation page. The cursor is a hint, never a grant.
export function nextDisplaced(db: Database, clientId: string, after: number) {
  return typedGet(db, sql<{ cursor:number; clientId:string; infoHash:string; replacement:string; root:string|null }>`
    SELECT t.registration_id AS cursor, t.client_id AS clientId, t.native_id AS infoHash, p.version_id AS replacement,
      CASE WHEN json_valid(t.location_json) THEN t.location_json->>'$.rootId' END AS root
    FROM lifecycle_transfers t JOIN lifecycle_version_origins o ON o.transfer_id=t.id
    JOIN lifecycle_version_items m ON m.version_id=o.version_id
    JOIN lifecycle_publications p ON p.item_id=m.item_id AND p.status='active' AND p.version_id<>o.version_id
    WHERE t.client_id=${clientId} AND t.registration_id>${after}
      AND NOT EXISTS (SELECT 1 FROM lifecycle_publications live WHERE live.version_id=o.version_id)
    ORDER BY t.registration_id,p.version_id LIMIT 1`);
}

// The ordered sources describe the entire published version. A registration
// being retired must be one exact member, never just the first sibling.
function verifiedOrigin(db:Database,version:string,clientId:string,candidate?:string) {
  const sources = typedAll(db,sql<{ acquisitionId:string; transferId:string; clientId:string; infoHash:string;
    part:number; releaseId:string; verified:number }>`
    SELECT o.acquisition_id acquisitionId,o.transfer_id transferId,t.client_id clientId,t.native_id infoHash,
      o.part,o.release_id releaseId,
      (a.status='finished' AND t.registration_id IS NOT NULL AND ${knownRegistration}
       AND NOT EXISTS (SELECT 1 FROM lifecycle_seed_files x WHERE x.transfer_id=t.id)) AS verified
    FROM lifecycle_version_origins o LEFT JOIN lifecycle_acquisitions a ON a.id=o.acquisition_id
    LEFT JOIN lifecycle_transfers t ON t.id=o.transfer_id
    WHERE o.version_id=${version}
      AND EXISTS (SELECT 1 FROM (${sql.raw(versionsWithOrigins)}) v WHERE v.version_id=o.version_id)
    ORDER BY (SELECT min(f.sequence) FROM lifecycle_file_sources s
      JOIN lifecycle_version_files f USING(version_id,item_id,file_id)
      WHERE s.version_id=o.version_id AND s.acquisition_id=o.acquisition_id AND s.part=o.part),o.transfer_id LIMIT 257`);
  const selected = candidate ? sources.find(s=>s.transferId===candidate) : sources[0];
  if (!selected || sources.length>256 || new Set(sources.map(s=>s.transferId)).size!==sources.length ||
      sources.some(s=>!s.verified || s.clientId!==clientId)) return null;
  const items = typedAll(db,sql<{item:string; active:string|null; publisher:string|null; writer:string|null}>`
    SELECT m.item_id item,p.version_id active,p.publisher_id publisher,r.publisher_id writer
    FROM lifecycle_version_items m LEFT JOIN lifecycle_publications p ON p.item_id=m.item_id AND p.status='active'
    LEFT JOIN lifecycle_playback_records r ON r.version_id=m.version_id AND r.item_id=m.item_id
    WHERE m.version_id=${version} ORDER BY m.item_id LIMIT 257`);
  const publisher = items[0]?.writer ?? null;
  if (!items.length || items.length>256 || items.some(m=>m.writer!==publisher)) return null;
  return {versionId:version,...selected,items,publisher,sources};
}

// Every former item must still be covered. A registration shared with the
// current version is a live source, even if other members were replaced.
export function displacement(db: Database, ref: RegistrationRef, replacement: string) {
  const candidate = maintenanceCandidate(db,ref);
  if (!candidate || candidate.origins !== 1) return null;
  const origin = typedGet(db, dbSql.selectFrom("lifecycle_version_origins")
    .select("version_id").where("transfer_id","=",candidate.id))!;
  if (origin.version_id === replacement) return null;
  const previous = verifiedOrigin(db,origin.version_id,ref.clientId,candidate.id), current = verifiedOrigin(db,replacement,ref.clientId);
  if (!previous || !current || current.sources.some(s=>s.transferId===candidate.id) ||
      current.items.some(m=>m.active!==replacement) ||
      previous.items.some(m=>m.active!==replacement || !current.items.some(selected=>selected.item===m.item))) return null;
  return {previous,current};
}

// Attachment is not ownership. Prove each attempted item from that exact
// registration, then expand to consumers of its files (including other
// policies and seed registrations). Never filter away a foreign sibling.
const qualification = sql`sources AS (
    SELECT c.id, o.acquisition_id, o.version_id, s.item_id, s.file_id FROM candidates c
    JOIN lifecycle_version_origins o ON o.transfer_id=c.id
    LEFT JOIN lifecycle_file_sources s USING(version_id,acquisition_id,part)
  ), files AS (
    SELECT id,file_id FROM sources
    UNION SELECT c.id,s.file_id FROM candidates c JOIN lifecycle_seed_files s ON s.transfer_id=c.id
  ), versions AS (
    SELECT id,version_id FROM sources
    UNION SELECT f.id,v.version_id FROM files f JOIN lifecycle_version_files v USING(file_id)
  ), seeds AS (
    SELECT f.id,s.transfer_id,s.acquisition_id,s.file_id FROM files f JOIN lifecycle_seed_files s USING(file_id)
  ), bindings AS (
    -- Check both sides of a shared file, not just the candidate's attempt.
    SELECT c.id,a.transfer_id,a.acquisition_id FROM candidates c JOIN lifecycle_acquisition_transfers a ON a.transfer_id=c.id
    UNION SELECT id,transfer_id,acquisition_id FROM seeds WHERE acquisition_id IS NOT NULL
    UNION SELECT v.id,o.transfer_id,o.acquisition_id FROM versions v JOIN lifecycle_version_origins o USING(version_id)
  ), members AS (
    SELECT b.id,i.item_id FROM bindings b JOIN lifecycle_acquisition_items i USING(acquisition_id)
    UNION SELECT v.id,i.item_id FROM versions v JOIN lifecycle_version_items i USING(version_id)
  ), unsafe AS (
    -- A displacement or withdrawal can exempt historical links, never
    -- unfinished writers, missing attribution or pending publication.
    SELECT b.id FROM bindings b LEFT JOIN lifecycle_acquisitions a ON a.id=b.acquisition_id
      WHERE a.status IS NOT 'finished' OR NOT EXISTS (
        SELECT 1 FROM lifecycle_acquisition_items i WHERE i.acquisition_id=b.acquisition_id)
    UNION ALL SELECT id FROM sources WHERE file_id IS NULL
    UNION ALL
    SELECT b.id FROM bindings b WHERE NOT EXISTS (
      SELECT 1 FROM lifecycle_transfers t WHERE t.id=b.transfer_id AND ${knownRegistration})
    UNION ALL
    SELECT b.id FROM bindings b JOIN lifecycle_acquisitions a ON a.id=b.acquisition_id
      WHERE a.reservation_manifest IS NOT ${sql.raw(reservationManifest)}
    UNION ALL
    SELECT m.id FROM members m WHERE ${sql.raw(incompleteClaims)}
    UNION ALL
    SELECT b.id FROM bindings b JOIN lifecycle_seed_files s USING(transfer_id) WHERE s.file_id IS NULL
    UNION ALL
    SELECT x.id FROM versions x WHERE NOT EXISTS (
      SELECT 1 FROM (${sql.raw(versionsWithOrigins)}) intact WHERE intact.version_id=x.version_id)
    UNION ALL
    -- An attempt with a version but no exact origin is not versionless.
    SELECT b.id FROM bindings b JOIN lifecycle_versions v ON v.acquisition_id=b.acquisition_id
      WHERE NOT EXISTS (SELECT 1 FROM lifecycle_version_origins o
        WHERE o.version_id=v.id AND o.acquisition_id=b.acquisition_id)
    UNION ALL
    SELECT b.id FROM bindings b JOIN lifecycle_file_sources s USING(acquisition_id)
      LEFT JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
      WHERE o.transfer_id IS NULL
    UNION ALL
    SELECT b.id FROM bindings b JOIN lifecycle_acquisition_items i USING(acquisition_id)
    WHERE i.item_id IS NULL OR NOT (
      EXISTS (SELECT 1 FROM lifecycle_version_origins o JOIN lifecycle_file_sources s USING(version_id,acquisition_id,part)
        WHERE o.transfer_id=b.transfer_id AND o.acquisition_id=b.acquisition_id AND s.item_id=i.item_id)
      -- A finished attempt can have no files at all. It cannot excuse a
      -- missing source for a version that actually exists.
      OR (NOT EXISTS (SELECT 1 FROM lifecycle_versions v WHERE v.acquisition_id=b.acquisition_id)
        AND EXISTS (SELECT 1 FROM exemptions e WHERE e.acquisition_id=b.acquisition_id AND e.request IS NOT NULL))
      -- The parent reserves the union of the parts. Its transfer must
      -- actually contribute to the same version as the reserved item.
      OR EXISTS (SELECT 1 FROM versions x JOIN lifecycle_versions v ON v.id=x.version_id
        JOIN lifecycle_choices c ON c.version_id=v.id
        JOIN lifecycle_choice_parts p ON p.choice_id=c.id AND p.writer_job_id=c.owner_job_id
        JOIN lifecycle_version_items m ON m.version_id=v.id
        WHERE x.id=b.id AND v.acquisition_id=b.acquisition_id AND p.transfer_id=b.transfer_id AND m.item_id=i.item_id)
      OR EXISTS (SELECT 1 FROM lifecycle_seed_files s JOIN lifecycle_version_files f USING(file_id)
        WHERE s.transfer_id=b.transfer_id AND s.acquisition_id=b.acquisition_id AND f.item_id=i.item_id)
    )
    UNION ALL
    -- A standalone seed has no acquisition. Require the confirmed plan,
    -- current registration and exact file on its granted version instead.
    SELECT s.id FROM seeds s WHERE s.acquisition_id IS NULL AND NOT EXISTS (
      SELECT 1 FROM lifecycle_seed_files x JOIN lifecycle_reuse_operations o USING(operation_id)
      JOIN lifecycle_reuse_plans p USING(operation_id) JOIN lifecycle_transfers t ON t.id=x.transfer_id
      JOIN lifecycle_version_files v ON v.version_id=o.value_json->>'$.command.grant.version' AND v.file_id=x.file_id
      WHERE x.transfer_id=s.transfer_id AND x.file_id=s.file_id AND x.seeded_at IS NOT NULL AND o.outcome_kind='seeding'
        AND t.id=o.value_json->>'$.command.offer.transfer.id' AND t.client_id=o.value_json->>'$.command.offer.transfer.clientId'
        AND t.native_id=o.advertised_hash AND t.offer_key=o.offer_key AND ${knownRegistration}
        AND x.registration_no=t.registration_id AND t.registration_id=o.value_json->>'$.outcome.torrentId'
        AND p.value_json->>'$.status'='monitoring' AND p.value_json->>'$.torrentId'=t.registration_id
        AND p.value_json->>'$.planId'=o.value_json->>'$.outcome.planId'
        AND EXISTS (SELECT 1 FROM json_each(p.value_json,'$.plan.files') f WHERE f.value->>'$.source.id'=x.file_id)
        AND NOT EXISTS (SELECT f.value->>'$.source.id' FROM json_each(p.value_json,'$.plan.files') f
          WHERE f.value->>'$.role'='content' EXCEPT SELECT file_id FROM lifecycle_seed_files
          WHERE operation_id=x.operation_id AND transfer_id=x.transfer_id AND registration_no=x.registration_no AND seeded_at IS NOT NULL)
    )
    UNION ALL
    SELECT s.id FROM seeds s WHERE s.acquisition_id IS NOT NULL AND NOT EXISTS (
      SELECT 1 FROM lifecycle_acquisition_items i JOIN lifecycle_version_files f USING(item_id)
      WHERE i.acquisition_id=s.acquisition_id AND f.file_id=s.file_id
    )
    UNION ALL
    SELECT m.id FROM members m LEFT JOIN lifecycle_items i ON i.id=m.item_id WHERE i.id IS NULL
  ), qualified AS (
    SELECT * FROM candidates WHERE id NOT IN (SELECT id FROM unsafe)
  )`;

// Check the whole withdrawal footprint, including versions unreachable
// from any known registration. Catalog deletion can cascade to those too.
export function exclusiveRequestInventory(db: Database, request: string, transfers: string[]) {
  return !typedGet(db, sql<{1:number}>`WITH members AS (SELECT item_id FROM lifecycle_request_items WHERE id=${request}),
    affected AS (SELECT version_id FROM lifecycle_version_items WHERE item_id IN members),
    admitted AS (SELECT value FROM json_each(${JSON.stringify(transfers)}))
    SELECT 1 FROM lifecycle_version_items i LEFT JOIN lifecycle_version_origins t USING(version_id)
      WHERE i.version_id IN affected AND (i.item_id NOT IN members OR t.transfer_id IS NULL OR t.transfer_id NOT IN admitted)
    UNION ALL SELECT 1 FROM lifecycle_acquisition_items i JOIN lifecycle_acquisition_transfers x USING(acquisition_id)
      WHERE i.item_id IN members AND x.transfer_id NOT IN admitted
    UNION ALL SELECT 1 FROM lifecycle_acquisition_items i JOIN lifecycle_acquisitions a ON a.id=i.acquisition_id
      WHERE i.item_id IN members AND a.status='open'
    LIMIT 1`);
}

export type WithdrawalHistory = { acquisitionIds: string[]; requestId: string; withdrawn: boolean };
type History =
  | { acquisitionId: string; versionId: string; withdrawnWork?:string }
  | WithdrawalHistory;

// Displacement can leave one historical version. Withdrawal can leave all
// of a request's attempts, including ones that never produced a version.
// In both cases follow the files, not just the catalog's transfer links.
export function retainedHistory(db: Database, transfer: string, history: History) {
  const displaced = "versionId" in history;
  const attempts = displaced ? [history.acquisitionId] : history.acquisitionIds;
  const version = displaced ? history.versionId : null;
  const request = displaced ? null : history.requestId;
  return typedGet(db, sql<{attempts: string; versions: string}>`
    ${oneRegistration(transfer)}, exemptions AS (
      SELECT value acquisition_id,${request} request FROM json_each(${JSON.stringify(attempts)})
    ), ${qualification},
    conflicts AS (
      SELECT 1 FROM bindings b WHERE
        CASE WHEN ${version} IS NULL THEN b.transfer_id<>${transfer} OR b.acquisition_id NOT IN (SELECT acquisition_id FROM exemptions)
        ELSE NOT EXISTS (SELECT 1 FROM lifecycle_version_origins o WHERE o.version_id=${version}
          AND o.transfer_id=b.transfer_id AND o.acquisition_id=b.acquisition_id) END
      UNION ALL SELECT 1 FROM seeds
      UNION ALL SELECT 1 FROM versions v
        WHERE (${version} IS NOT NULL AND v.version_id<>${version})
          OR NOT EXISTS (SELECT 1 FROM sources s WHERE s.version_id=v.version_id)
          OR EXISTS (SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.version_id
            AND (${Number(displaced ? !history.withdrawnWork : history.withdrawn)} OR p.status='staged'))
      UNION ALL SELECT 1 FROM versions v JOIN lifecycle_version_items i USING(version_id)
        LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
        LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
        WHERE s.acquisition_id IS NULL OR NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items a
          WHERE a.acquisition_id=s.acquisition_id AND a.item_id=i.item_id)
      UNION ALL SELECT 1 FROM members m WHERE ${request} IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM lifecycle_request_items r WHERE r.item_id=m.item_id AND r.id=${request})
    )
    SELECT (SELECT json_group_array(acquisition_id ORDER BY acquisition_id) FROM bindings) attempts,
      (SELECT json_group_array(version_id ORDER BY version_id) FROM versions) versions
    FROM qualified WHERE NOT seeded AND NOT EXISTS (SELECT 1 FROM conflicts)
      AND NOT EXISTS (SELECT 1 FROM exemptions WHERE acquisition_id NOT IN (SELECT acquisition_id FROM bindings))
      AND (${version} IS NULL OR EXISTS (SELECT 1 FROM sources WHERE version_id=${version}
        AND acquisition_id IN (SELECT acquisition_id FROM exemptions)))`);
}

const eligible = (workId: string, transferId: string | null) => sql<Registration & { item_id: string }>`
  WITH nominated AS (
    SELECT DISTINCT a.transfer_id AS id
    FROM lifecycle_items i JOIN lifecycle_acquisition_items ai ON ai.item_id=i.id
    JOIN lifecycle_acquisition_transfers a USING(acquisition_id)
    WHERE i.work_id=${workId} AND (${transferId} IS NULL OR a.transfer_id=${transferId})
    UNION SELECT s.transfer_id FROM lifecycle_items i JOIN lifecycle_version_files v ON v.item_id=i.id
    JOIN lifecycle_seed_files s USING(file_id)
    WHERE i.work_id=${workId} AND (${transferId} IS NULL OR s.transfer_id=${transferId})
  ), ${inventory}, exemptions(acquisition_id,request) AS (
    SELECT NULL,NULL WHERE 0
  ), ${qualification}
  SELECT c.id,c.clientId,c.nativeId,m.item_id FROM qualified c JOIN members m USING(id)
  WHERE (c.origins>0)<>c.seeded AND NOT EXISTS (SELECT 1 FROM members x JOIN lifecycle_items i ON i.id=x.item_id
    WHERE x.id=c.id AND i.work_id<>${workId}) ORDER BY c.id,m.item_id`;

/** Retire the client registration only. Preserve files, publications and
 * provenance even after the caller has verified external removal. */
export class RetirementStore {
  constructor(private readonly db: Database, private readonly released: (transfer: string, claim: boolean) => boolean,
    private readonly beforeWrite: () => void = () => {}) {}

  private coverage(workId: string, transferId: string | null) {
    const rows = typedAll(this.db, eligible(workId, transferId));
    const histories = new Map(claimHistory(this.db,rows.map(row => row.item_id)).map(item => [item.itemId,item]));
    const registrations = new Map<string, { transfer: Registration; items: string[] }>();
    for (const { id,clientId,nativeId,item_id } of rows) {
      const group = registrations.get(id) ?? { transfer:{ id,clientId,nativeId }, items:[] };
      group.items.push(item_id);
      registrations.set(id,group);
    }
    return [...registrations.values()].flatMap(({ transfer,items }) => {
      const due = registrationGraceEnd(items.map(id => histories.get(id)!));
      return due === null ? [] : [{transfer,items,due}];
    });
  }

  withdrawnOrigin(workId:string, ref:RegistrationRef) {
    const transfer = maintenanceCandidate(this.db,ref);
    if (!transfer || transfer.origins!==1) return null;
    const [current] = this.coverage(workId,transfer.id);
    if (!current || current.due>Date.now()) return null;
    const row = typedGet(this.db,dbSql.selectFrom("lifecycle_version_origins")
      .select("version_id").where("transfer_id","=",transfer.id));
    return row && verifiedOrigin(this.db,row.version_id,ref.clientId,transfer.id);
  }

  // Periodic maintenance repairs missed wakes, not just jobs with a live
  // command. A work only nominates transfers; coverage proves all owners.
  page(after:string) {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_works as w").select("w.id as workId")
      .where("w.id", ">", after).where(eb => eb.exists(eb.selectFrom("lifecycle_items as i")
        .innerJoin("lifecycle_request_items as m", "m.item_id", "i.id")
        .innerJoin("lifecycle_requests as r", "r.id", "m.id").select("i.id")
        .whereRef("i.work_id", "=", "w.id").where("r.withdrawn_at", "is not", null)))
      .orderBy("w.id").limit(20));
  }

  workFamily(workId:string) {
    return typedGet(this.db, dbSql.selectFrom("lifecycle_works").select("family").where("id", "=", workId))?.family;
  }

  unfinished() {
    return pendingItems(this.db).map(({command,clientId,infoHash})=>({
      ...command, transfer:{id:command.transferId,clientId,nativeId:infoHash},
    }));
  }

  reviews(workId: string) {
    const journal = new RegistrationJournal(this.db);
    // A producer or a different pending removal defers the job, not
    // completes it. Only confirmed retirement is a terminal exclusion.
    return this.coverage(workId,null).filter(({transfer,due}) => journal.review(reference(transfer)).status !== "retired"
      && (due>Date.now() || this.released(transfer.id,false)))
      .map(({transfer,due}) => ({transfer,due}));
  }

  candidates(workId: string): Registration[] {
    return this.reviews(workId).map(review => review.transfer);
  }

  // A hold can block a retry without changing how the original registration
  // was created. Only claim() may authorize a send, using current candidates.
  seedOnly(transferId: string): boolean {
    const row = typedGet(this.db, sql<{seeded:number}>`
      ${oneRegistration(transferId)} SELECT seeded FROM registrations WHERE (origins>0)<>seeded`);
    if (!row) throw new Error("Ambiguous registration mode");
    return Boolean(row.seeded);
  }

  // Lost removal acknowledgements must be reconciled even if the original
  // evidence has since changed. Do not rediscover eligibility here.
  pending(workId: string, operationId: string): Registration[] {
    return this.unfinished().filter(row => row.workId===workId && row.operationId===operationId)
      .map(row=>row.transfer).sort((a,b) => a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  }

  private record(items: string[], event: "removal-planned" | "retiring" | "retired", command: Command, at: string) {
    for (const item of items) typedRun(this.db, dbSql.insertInto("lifecycle_events")
      .values({ item_id: item, event, reference: JSON.stringify(command), occurred_at: at }));
  }

  removal(workId:string, transfer:Registration, operationId:string, now = () => new Date().toISOString()) {
    const command = {workId,transferId:transfer.id,operationId}, id = identity(command);
    const ref = reference(transfer);
    const journal = new RegistrationJournal(this.db,this.beforeWrite);
    const prior = journal.intent(id,itemContract);
    if (prior && (prior.clientId !== ref.clientId || prior.infoHash !== ref.infoHash))
      throw new Error("Retirement registration changed");
    const eligibleItems = (claim = false) => {
      const [current] = this.coverage(workId,transfer.id);
      if (!current || current.transfer.clientId !== ref.clientId || current.transfer.nativeId !== ref.infoHash) return null;
      return current.due <= Date.now() && this.released(transfer.id,claim) ? current.items : null;
    };
    const eligible = (intent:ItemIntent) => journalDigest(eligibleItems()) === journalDigest(intent.itemIds);
    return {
      prior,eligible,
      plan:(proof:Proof,daemonIdentityDigest:string) => journal.plan(itemContract,proof,() => {
        this.beforeWrite();
        if (journal.review(ref).status !== "idle") return null;
        const itemIds = eligibleItems(true);
        if (!itemIds) return null;
        const binding = {...ref,command,itemIds,daemonIdentityDigest};
        const claim = journal.claim(ref,{operationId:id,...revisions(binding)});
        const at = now();
        this.record(itemIds,"removal-planned",command,at);
        return {operationId:id,...binding,createdAt:at,updatedAt:at,
          fenceId:claim.id,fenceGeneration:claim.generation};
      }),
      advance:(intent:ItemIntent,phase:Exclude<ItemIntent["phase"],"planned">,reason:string,proof?:Proof,firstSend = false) =>
        journal.advance(itemContract,intent,phase,now(),reason,proof,() => {
          this.beforeWrite();
          if (intent.operationId !== id) throw new Error("Retirement command changed identity");
          if (phase === "dispatching" && !eligible(intent))
            throw new Error("Retirement consumer inventory changed");
          if (firstSend) this.record(intent.itemIds,"retiring",command,now());
        },next => {
          if (next.phase === "retired") this.record(next.itemIds,"retired",command,next.updatedAt);
        }),
    };
  }
}
