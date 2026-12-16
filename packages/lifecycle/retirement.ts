import type { Database } from "bun:sqlite";
import { z } from "zod";
import { journalDigest, RegistrationJournal, removalIntent, removalProofSchema, type IntentContract, type RegistrationRef } from "./registration";
import { fileManifest } from "./versions";
import { consumerManifest, sourcePairs, versionContributions } from "./inventory";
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
  phase:z.enum(["dispatching","retired"]), removalProof:removalProofSchema.nullable(),
}).refine(row => identity(row.command) === row.operationId,"Retirement command changed identity");
type ItemIntent = z.infer<typeof itemIntent>;
function revisions({clientId,infoHash,command,itemIds}: RegistrationRef & {command:Command;itemIds:string[]}) {
  return {bindingDigest:journalDigest({clientId,infoHash}),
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
const knownRegistration = `t.client_id<>'' AND t.native_id<>''
  AND t.consumer_manifest=${consumerManifest}
  AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h
    WHERE h.client_id IS NULL OR h.native_id IS NULL OR h.expected_transfer=t.id
      OR (h.client_id=t.client_id AND h.native_id=t.native_id))`;
const inventory = `registrations AS (
  SELECT t.id,t.client_id AS clientId,t.native_id AS nativeId,
    (SELECT count(*) FROM lifecycle_acquisition_transfers a WHERE a.transfer_id=t.id) AS attempts,
    (SELECT count(*) FROM lifecycle_version_transfers v WHERE v.transfer_id=t.id) AS origins,
    EXISTS(SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id=t.id) AS seeded,
    (${knownRegistration}) AS proven
  FROM nominated n JOIN lifecycle_transfers t ON t.id=n.id
), candidates AS (
  SELECT id,clientId,nativeId,attempts,origins,seeded FROM registrations WHERE proven
)`;
type Candidate = Registration & { attempts:number; origins:number; seeded:number };
const oneRegistration = `WITH nominated(id) AS (SELECT ?1), ${inventory}`;

// Maintenance can nominate an orphan or a particular historical download.
// Neither exception grants permission to release a seed registration.
export function maintenanceCandidate(db: Database, ref: RegistrationRef) {
  return db.query<Candidate,[string,string]>(`
    WITH nominated AS (SELECT id FROM lifecycle_transfers WHERE client_id=? AND native_id=?), ${inventory}
    SELECT * FROM candidates WHERE NOT seeded`).get(ref.clientId,ref.infoHash);
}

// Attachment is not ownership. Prove each attempted item from that exact
// registration, then expand to consumers of its files (including other
// policies and seed registrations). Never filter away a foreign sibling.
const consumers = `sources AS (
    SELECT c.id, o.acquisition_id, o.version_id, s.item_id, s.file_id FROM candidates c
    JOIN lifecycle_version_transfers o ON o.transfer_id=c.id
    LEFT JOIN lifecycle_file_sources s USING(version_id,acquisition_id)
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
    UNION SELECT id,transfer_id,acquisition_id FROM seeds
    UNION SELECT v.id,o.transfer_id,o.acquisition_id FROM versions v JOIN lifecycle_version_transfers o USING(version_id)
  ), members AS (
    SELECT b.id,i.item_id FROM bindings b JOIN lifecycle_acquisition_items i USING(acquisition_id)
    UNION SELECT v.id,i.item_id FROM versions v JOIN lifecycle_version_items i USING(version_id)
  ), incomplete AS (
    SELECT b.id FROM bindings b WHERE NOT EXISTS (
      SELECT 1 FROM lifecycle_transfers t WHERE t.id=b.transfer_id AND ${knownRegistration})
    UNION ALL
    SELECT b.id FROM bindings b JOIN lifecycle_acquisitions a ON a.id=b.acquisition_id
      WHERE a.reservation_manifest IS NOT ${reservationManifest}
    UNION ALL
    SELECT m.id FROM members m WHERE ${incompleteClaims}
    UNION ALL
    SELECT b.id FROM bindings b JOIN lifecycle_seed_files s USING(transfer_id) WHERE s.file_id IS NULL
    UNION ALL
    SELECT x.id FROM versions x JOIN lifecycle_versions v ON v.id=x.version_id
      WHERE v.file_manifest IS NOT ${fileManifest}
    UNION ALL
    -- An attempt with a version but no exact origin is not versionless.
    SELECT b.id FROM bindings b JOIN lifecycle_versions v ON v.acquisition_id=b.acquisition_id
      WHERE NOT EXISTS (SELECT 1 FROM lifecycle_version_transfers o
        WHERE o.version_id=v.id AND o.acquisition_id=b.acquisition_id)
    UNION ALL
    SELECT b.id FROM bindings b JOIN lifecycle_file_sources s USING(acquisition_id)
      LEFT JOIN lifecycle_version_transfers o USING(version_id,acquisition_id)
      WHERE o.transfer_id IS NULL
  )`;

// Check the whole withdrawal footprint, including versions unreachable
// from any known registration. Catalog deletion can cascade to those too.
export function exclusiveRequestInventory(db: Database, request: string, transfers: string[]) {
  return !db.query(`WITH members AS (SELECT item_id FROM lifecycle_request_items WHERE id=?1),
    affected AS (SELECT version_id FROM lifecycle_version_items WHERE item_id IN members),
    admitted AS (SELECT value FROM json_each(?2))
    SELECT 1 FROM lifecycle_version_items i LEFT JOIN lifecycle_version_transfers t USING(version_id)
      WHERE i.version_id IN affected AND (i.item_id NOT IN members OR t.transfer_id IS NULL OR t.transfer_id NOT IN admitted)
    UNION ALL SELECT 1 FROM lifecycle_acquisition_items i JOIN lifecycle_acquisition_transfers x USING(acquisition_id)
      WHERE i.item_id IN members AND x.transfer_id NOT IN admitted
    UNION ALL SELECT 1 FROM lifecycle_acquisition_items i JOIN lifecycle_acquisitions a ON a.id=i.acquisition_id
      WHERE i.item_id IN members AND a.status='open'
    LIMIT 1`).get(request,JSON.stringify(transfers));
}

export type WithdrawalHistory = { acquisitionIds: string[]; requestId: string; withdrawn: boolean };
type History =
  | { acquisitionId: string; versionId: string }
  | WithdrawalHistory;

// Displacement can leave one historical version. Withdrawal can leave all
// of a request's attempts, including ones that never produced a version.
// In both cases follow the files, not just the catalog's transfer links.
export function retainedHistory(db: Database, transfer: string, history: History) {
  const displaced = "versionId" in history;
  const attempts = displaced ? [history.acquisitionId] : history.acquisitionIds;
  const version = displaced ? history.versionId : null;
  const request = displaced ? null : history.requestId;
  return db.query<{attempts: string; versions: string},[string,string,string|null,string|null,number]>(`
    ${oneRegistration}, ${consumers}, approved AS (SELECT value FROM json_each(?2)),
    conflicts AS (
      SELECT 1 FROM incomplete
      UNION ALL
      SELECT 1 FROM bindings b LEFT JOIN lifecycle_acquisitions a ON a.id=b.acquisition_id
        WHERE b.transfer_id<>?1 OR a.status IS NOT 'finished' OR b.acquisition_id NOT IN approved
          OR NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items i WHERE i.acquisition_id=b.acquisition_id)
      UNION ALL SELECT 1 FROM seeds
      UNION ALL SELECT 1 FROM sources WHERE file_id IS NULL
      UNION ALL SELECT 1 FROM versions v
        WHERE (?3 IS NOT NULL AND v.version_id<>?3)
          OR NOT EXISTS (SELECT 1 FROM sources s WHERE s.version_id=v.version_id)
          OR EXISTS (SELECT 1 FROM lifecycle_origin_holds h WHERE h.version_id=v.version_id)
          OR EXISTS (SELECT 1 FROM lifecycle_publication_intents p WHERE p.version_id=v.version_id)
          OR EXISTS (SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.version_id
            AND (?5 OR p.status='staged'))
      UNION ALL SELECT 1 FROM versions v JOIN lifecycle_version_items i USING(version_id)
        LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
        LEFT JOIN sources s USING(version_id,item_id,file_id)
        WHERE s.acquisition_id IS NULL OR NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items a
          WHERE a.acquisition_id=s.acquisition_id AND a.item_id=i.item_id)
      UNION ALL SELECT 1 FROM members m WHERE ?4 IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM lifecycle_request_items r WHERE r.item_id=m.item_id AND r.id=?4)
    )
    SELECT (SELECT json_group_array(acquisition_id ORDER BY acquisition_id) FROM bindings) attempts,
      (SELECT json_group_array(version_id ORDER BY version_id) FROM versions) versions
    FROM candidates WHERE NOT seeded AND NOT EXISTS (SELECT 1 FROM conflicts)
      AND NOT EXISTS (SELECT 1 FROM approved WHERE value NOT IN (SELECT acquisition_id FROM bindings))
      AND (?3 IS NULL OR EXISTS (SELECT 1 FROM versions WHERE version_id=?3))`)
    .get(transfer,JSON.stringify(attempts),version,request,Number(displaced || history.withdrawn));
}

const eligible = `
  WITH nominated AS (
    SELECT DISTINCT a.transfer_id AS id
    FROM lifecycle_items i JOIN lifecycle_acquisition_items ai ON ai.item_id=i.id
    JOIN lifecycle_acquisition_transfers a USING(acquisition_id)
    WHERE i.work_id=?1 AND (?2 IS NULL OR a.transfer_id=?2)
  ), ${inventory}, ${consumers}, contributions AS (
    SELECT v.id,p.* FROM versions v JOIN (${versionContributions}) p ON p.versionId=v.version_id
  ), grouped AS (
    SELECT DISTINCT versionId FROM contributions WHERE isPart
  ), blocked AS (
    SELECT id FROM incomplete
    UNION ALL
    SELECT id FROM contributions p JOIN grouped USING(versionId)
      WHERE valid IS NOT 1 OR NOT EXISTS (SELECT 1 FROM (${sourcePairs})
        WHERE acquisition_id=p.parent AND transfer_id=p.transferId AND release_id=p.key)
    UNION ALL
    SELECT b.id FROM bindings b LEFT JOIN lifecycle_acquisitions a ON a.id=b.acquisition_id
    LEFT JOIN lifecycle_acquisition_items i ON i.acquisition_id=b.acquisition_id
    WHERE a.status IS NOT 'finished' OR i.item_id IS NULL OR NOT (
      EXISTS (SELECT 1 FROM lifecycle_version_transfers o JOIN lifecycle_file_sources s USING(version_id,acquisition_id)
        WHERE o.transfer_id=b.transfer_id AND o.acquisition_id=b.acquisition_id AND s.item_id=i.item_id)
      -- The parent reserves the union of the parts. Its transfer must
      -- actually contribute to the same version as the reserved item.
      OR EXISTS (SELECT 1 FROM contributions p JOIN grouped USING(versionId)
        JOIN contributions sibling USING(id,versionId)
        WHERE p.id=b.id AND p.parent=b.acquisition_id AND p.transferId=b.transfer_id AND sibling.itemId=i.item_id)
      OR EXISTS (SELECT 1 FROM lifecycle_seed_files s JOIN lifecycle_version_files f USING(file_id)
        WHERE s.transfer_id=b.transfer_id AND s.acquisition_id=b.acquisition_id AND f.item_id=i.item_id)
    )
    UNION ALL
    SELECT id FROM sources WHERE file_id IS NULL
    UNION ALL
    SELECT v.id FROM versions v JOIN lifecycle_publication_intents p USING(version_id)
    UNION ALL
    SELECT s.id FROM seeds s WHERE NOT EXISTS (
      SELECT 1 FROM lifecycle_acquisition_items i JOIN lifecycle_version_files f USING(item_id)
      WHERE i.acquisition_id=s.acquisition_id AND f.file_id=s.file_id
    )
    UNION ALL
    -- A single known file cannot authorize a pack with missing origins.
    SELECT v.id FROM versions v JOIN lifecycle_version_items i USING(version_id)
    LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
    LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    LEFT JOIN lifecycle_version_transfers o USING(version_id,acquisition_id)
    LEFT JOIN lifecycle_origin_holds h USING(version_id)
    WHERE o.transfer_id IS NULL OR h.version_id IS NOT NULL
    UNION ALL
    SELECT m.id FROM members m JOIN lifecycle_items i ON i.id=m.item_id
    WHERE i.work_id<>?1
      OR EXISTS (SELECT 1 FROM lifecycle_demands WHERE item_id=i.id AND withdrawn_at IS NULL)
      OR EXISTS (SELECT 1 FROM lifecycle_publications WHERE item_id=i.id AND status='staged')
      OR EXISTS (SELECT 1 FROM lifecycle_acquisition_items ai JOIN lifecycle_acquisitions a ON a.id=ai.acquisition_id
        WHERE ai.item_id=i.id AND a.status='open')
  )
  SELECT c.id,c.clientId,c.nativeId,m.item_id FROM candidates c JOIN members m USING(id)
  WHERE (c.origins>0)<>c.seeded AND c.id NOT IN (SELECT id FROM blocked) ORDER BY c.id,m.item_id`;

/** Retire the client registration only. Preserve files, publications and
 * provenance even after the caller has verified external removal. */
export class RetirementStore {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void = () => {}) {}

  private coverage(workId: string, transferId: string | null) {
    return this.db.query<Registration & { item_id: string }, [string,string | null]>(eligible).all(workId,transferId);
  }

  reviews(workId: string) {
    const rows = this.coverage(workId,null);
    const histories = new Map(claimHistory(this.db,rows.map(row => row.item_id)).map(item => [item.itemId,item]));
    const registrations = new Map<string, { transfer: Registration; items: string[] }>();
    for (const { id,clientId,nativeId,item_id } of rows) {
      const group = registrations.get(id) ?? { transfer:{ id,clientId,nativeId }, items:[] };
      group.items.push(item_id);
      registrations.set(id,group);
    }
    const journal = new RegistrationJournal(this.db);
    // A producer or a different pending removal defers the job, not
    // completes it. Only confirmed retirement is a terminal exclusion.
    return [...registrations.values()].flatMap(({ transfer,items }) => {
      const due = registrationGraceEnd(items.map(id => histories.get(id)!));
      return due === null || journal.review(reference(transfer)).status==="retired" ? [] : [{transfer,due}];
    });
  }

  candidates(workId: string): Registration[] {
    return this.reviews(workId).map(review => review.transfer);
  }

  busy(row: Registration) {
    return new RegistrationJournal(this.db).review(reference(row)).status !== "idle";
  }

  // A hold can block a retry without changing how the original registration
  // was created. Only claim() may authorize a send, using current candidates.
  seedOnly(transferId: string): boolean {
    const row = this.db.query<{seeded:number},[string]>(`
      ${oneRegistration} SELECT seeded FROM registrations WHERE (origins>0)<>seeded`).get(transferId);
    if (!row) throw new Error("Ambiguous registration mode");
    return Boolean(row.seeded);
  }

  // Lost removal acknowledgements must be reconciled even if the original
  // evidence has since changed. Do not rediscover eligibility here.
  pending(workId: string, operationId: string): Registration[] {
    return pendingItems(this.db).filter(intent => intent.command.workId===workId && intent.command.operationId===operationId)
      .map(intent => ({id:intent.command.transferId,clientId:intent.clientId,nativeId:intent.infoHash}))
      .sort((a,b) => a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  }

  private record(items: string[], event: "retiring" | "retired", command: Command, at: string) {
    for (const item of items) this.db.run(
      "INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,?,?,?)",[item,event,JSON.stringify(command),at]);
  }

  claim(workId: string, transferId: string, operationId: string, at: string,
    authorize: (prior: Proof | null) => Proof | null): boolean {
    return this.db.transaction(() => {
      this.beforeWrite();
      const rows = this.coverage(workId,transferId);
      if (!rows.length) return false;
      const command = {workId,transferId,operationId}, id = identity(command);
      const ref = reference(rows[0]!), items = rows.map(row => row.item_id);
      // A request may have returned and been withdrawn again during the
      // client read. The new grace period also fences retries of a removal.
      const due = registrationGraceEnd(claimHistory(this.db,items));
      if (due === null || due > Date.now()) return false;
      const journal = new RegistrationJournal(this.db);
      const current = journal.state(ref);
      if (current.retired || current.users.length || (current.claim && current.claim.operationId!==id)) return false;
      const prior = journal.intent(id,itemContract);
      if (current.claim && (!prior?.removalProof || current.claim.consumerRevision!==journalDigest(items))) return false;
      const proof = authorize(prior?.removalProof ?? null);
      if (!proof) return false;
      claimItems(journal,ref,command,items,proof,at,prior);
      if (!prior) this.record(items,"retiring",command,at);
      return true;
    }).immediate();
  }

  finish(workId: string, transferId: string, operationId: string, at: string): void {
    this.db.transaction(() => {
      this.beforeWrite();
      const command = {workId,transferId,operationId}, id = identity(command);
      const journal = new RegistrationJournal(this.db);
      const prior = journal.intent(id,itemContract);
      if (!prior) throw new Error("No matching retirement claim");
      if (prior.phase==="retired") return;
      finishItems(journal,prior,at);
      this.record(prior.itemIds,"retired",command,at);
    }).immediate();
  }
}

function claimItems(journal: RegistrationJournal, ref: RegistrationRef, command: Command, itemIds: string[],
  removalProof: Proof | null, updatedAt: string, prior: ItemIntent | null) {
  const operationId = identity(command);
  const claim = journal.claim(ref,{operationId,...revisions({...ref,command,itemIds})});
  return journal.saveIntent(itemContract,{operationId,command,...ref,itemIds,removalProof,
    createdAt:prior?.createdAt ?? updatedAt,updatedAt,phase:"dispatching",fenceId:claim.id,fenceGeneration:claim.generation},prior);
}

function finishItems(journal: RegistrationJournal, intent: ItemIntent, updatedAt: string) {
  journal.saveIntent(itemContract,{...intent,phase:"retired",updatedAt},intent);
  journal.finish(intent,intent.operationId,{id:intent.fenceId,generation:intent.fenceGeneration},true);
}

// Revision 15 duplicated the intent and proof on every covered item. A
// missing or conflicting proof permits absence reconciliation, not replay.
export function importItemRetirements(db: Database) {
  if (!db.inTransaction) throw new Error("Retirement conversion requires a transaction");
  const journal = new RegistrationJournal(db);
  const operations = db.query<{reference:string; at:string},[]>(`
    SELECT reference,min(occurred_at) AS at FROM lifecycle_events
    WHERE event='retiring' GROUP BY reference ORDER BY min(sequence)`).all();
  for (const {reference,at} of operations) {
    const command = commandSchema.parse(JSON.parse(reference));
    const ref = db.query<RegistrationRef,[string]>(`
      SELECT client_id AS clientId,native_id AS infoHash FROM lifecycle_transfers WHERE id=?`).get(command.transferId);
    if (!ref) throw new Error("Retirement transfer missing during upgrade");
    const rows = db.query<{id:string;proof:string|null;finished:string|null},[string]>(`
      SELECT e.item_id AS id,
        (SELECT p.reference FROM lifecycle_events p WHERE p.item_id=e.item_id AND p.event='removal-proof'
          AND p.reference ->> '$.intent'=e.reference ORDER BY p.sequence DESC LIMIT 1) AS proof,
        (SELECT d.occurred_at FROM lifecycle_events d WHERE d.item_id=e.item_id AND d.event='retired'
          AND d.reference=e.reference AND d.sequence>e.sequence) AS finished
      FROM lifecycle_events e WHERE e.event='retiring' AND e.reference=? ORDER BY e.item_id`).all(reference);
    const first = rows[0]!;
    if (rows.some(row => row.finished!==first.finished) || new Set(rows.map(row => row.id)).size!==rows.length)
      throw new Error("Inconsistent retirement history");
    const proof = first.proof && rows.every(row => row.proof===first.proof)
      ? removalProofSchema.strip().safeParse(JSON.parse(first.proof)).data ?? null : null;
    const intent = claimItems(journal,ref,command,rows.map(row => row.id),proof,at,null);
    if (first.finished) finishItems(journal,intent,first.finished);
  }
}
