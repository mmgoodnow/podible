import type { Database } from "bun:sqlite";
import { fileManifest } from "./versions";

type Registration = { id: string; clientId: string; nativeId: string };
type Proof = { registration: string; trackers: string; seedSeconds: number; announcedAt: number[] };

const pendingIntent = `e.event='retiring' AND NOT EXISTS (
  SELECT 1 FROM lifecycle_events done WHERE done.item_id=e.item_id
    AND done.event='retired' AND done.reference=e.reference AND done.sequence>e.sequence
)`;

// Call inside the request transaction, including existing members on renewal.
export function assertNoRetirement(db: Database, itemIds: readonly string[]): void {
  if (db.query(`
    SELECT 1 FROM json_each(?) items JOIN lifecycle_events e ON e.item_id=items.value
    WHERE ${pendingIntent} LIMIT 1`).get(JSON.stringify(itemIds))) throw new Error("Item retirement in progress");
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
    WITH candidates AS (
      SELECT id FROM lifecycle_transfers t WHERE t.id=?1 AND NOT EXISTS (
        SELECT 1 FROM lifecycle_origin_holds h WHERE h.client_id IS NULL OR h.native_id IS NULL
          OR (h.client_id=t.client_id AND h.native_id=t.native_id))
    ), ${consumers}, approved AS (SELECT value FROM json_each(?2)),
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
    FROM candidates WHERE NOT EXISTS (SELECT 1 FROM conflicts)
      AND NOT EXISTS (SELECT 1 FROM approved WHERE value NOT IN (SELECT acquisition_id FROM bindings))
      AND (?3 IS NULL OR EXISTS (SELECT 1 FROM versions WHERE version_id=?3))`)
    .get(transfer,JSON.stringify(attempts),version,request,Number(displaced || history.withdrawn));
}

const eligible = `
  WITH candidates AS (
    SELECT DISTINCT t.id, t.client_id AS clientId, t.native_id AS nativeId
    FROM lifecycle_items i JOIN lifecycle_acquisition_items ai ON ai.item_id=i.id
    JOIN lifecycle_acquisition_transfers a USING(acquisition_id)
    JOIN lifecycle_transfers t ON t.id=a.transfer_id
    WHERE i.work_id=?1 AND (?2 IS NULL OR t.id=?2) AND t.client_id<>'' AND t.native_id<>''
      AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h
        WHERE h.client_id IS NULL OR h.native_id IS NULL OR (h.client_id=t.client_id AND h.native_id=t.native_id))
      AND NOT EXISTS (SELECT 1 FROM lifecycle_events e
        WHERE e.event='retired' AND e.reference ->> '$.transferId'=t.id)
  ), ${consumers}, blocked AS (
    SELECT id FROM incomplete
    UNION ALL
    SELECT b.id FROM bindings b LEFT JOIN lifecycle_acquisitions a ON a.id=b.acquisition_id
    LEFT JOIN lifecycle_acquisition_items i ON i.acquisition_id=b.acquisition_id
    WHERE a.status IS NOT 'finished' OR i.item_id IS NULL OR NOT (
      EXISTS (SELECT 1 FROM lifecycle_version_transfers o JOIN lifecycle_file_sources s USING(version_id,acquisition_id)
        WHERE o.transfer_id=b.transfer_id AND o.acquisition_id=b.acquisition_id AND s.item_id=i.item_id)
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
  SELECT c.*,m.item_id FROM candidates c JOIN members m USING(id)
  WHERE c.id NOT IN (SELECT id FROM blocked) ORDER BY c.id,m.item_id`;

/** Retire the client registration only. Preserve files, publications and
 * provenance even after the caller has verified external removal. */
export class RetirementStore {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void = () => {}) {}

  private coverage(workId: string, transferId: string | null) {
    return this.db.query<Registration & { item_id: string }, [string,string | null]>(eligible).all(workId,transferId);
  }

  candidates(workId: string): Registration[] {
    const registrations = new Map<string, Registration>();
    for (const { id,clientId,nativeId } of this.coverage(workId,null))
      registrations.set(id,{ id,clientId,nativeId });
    return [...registrations.values()];
  }

  // A live client mode is not evidence of which operation created the record.
  seedOnly(transferId: string): boolean {
    const row = this.db.query<{ origin: number; seed: number },[string]>(`
      SELECT EXISTS(SELECT 1 FROM lifecycle_version_transfers WHERE transfer_id=?1) origin,
        EXISTS(SELECT 1 FROM lifecycle_seed_files WHERE transfer_id=?1) seed`).get(transferId);
    if (!row || row.origin === row.seed) throw new Error("Ambiguous registration mode");
    return Boolean(row.seed);
  }

  // Lost removal acknowledgements must be reconciled even if the original
  // evidence has since changed. Do not rediscover eligibility here.
  pending(workId: string, operationId: string): Registration[] {
    return this.db.query<Registration,[string,string]>(`
      SELECT DISTINCT t.id,t.client_id AS clientId,t.native_id AS nativeId
      FROM lifecycle_events e JOIN lifecycle_transfers t ON t.id=e.reference ->> '$.transferId'
      WHERE ${pendingIntent} AND e.reference ->> '$.workId'=? AND e.reference ->> '$.operationId'=?
      ORDER BY t.id`).all(workId,operationId);
  }

  private intents(transferId: string) {
    return this.db.query<{ item_id: string; reference: string },[string]>(`
      SELECT item_id,reference FROM lifecycle_events
      WHERE event='retiring' AND reference ->> '$.transferId'=? ORDER BY item_id`).all(transferId);
  }

  private record(items: readonly { item_id: string }[], event: "retiring" | "retired" | "removal-proof", reference: string, at: string) {
    for (const { item_id } of items) this.db.run(
      "INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,?,?,?)",[item_id,event,reference,at]);
  }

  claim(workId: string, transferId: string, operationId: string, at: string,
    authorize: (prior: Proof | null) => Proof | null): boolean {
    return this.db.transaction(() => {
      this.beforeWrite();
      const items = this.coverage(workId,transferId);
      if (!items.length) return false;
      const reference = JSON.stringify({ workId,transferId,operationId });
      const prior = this.intents(transferId);
      if (prior.length && (prior.length !== items.length ||
          prior.some((row,i) => row.reference !== reference || row.item_id !== items[i].item_id))) return false;
      // Pin evidence to the same ordered coverage and operation. The original
      // intent remains immutable even if a retry observes more seed time.
      const proofs = this.db.query<{proof: string; count:number},[string,string]>(`
        WITH latest AS (
          SELECT (SELECT reference FROM lifecycle_events
            WHERE item_id=i.value AND event='removal-proof' AND reference ->> '$.intent'=?
            ORDER BY sequence DESC LIMIT 1) AS proof
          FROM json_each(?) i
        )
        SELECT proof, count(*) AS count
        FROM latest WHERE proof IS NOT NULL GROUP BY proof`).all(reference,JSON.stringify(items.map(i => i.item_id)));
      if (prior.length ? proofs.length !== 1 || proofs[0]!.count !== items.length : proofs.length !== 0) return false;
      const last: Proof | null = proofs[0] ? JSON.parse(proofs[0].proof) : null;
      const proof = authorize(last);
      if (!proof) return false;
      if (!prior.length) this.record(items,"retiring",reference,at);
      const next = JSON.stringify({intent:reference,registration:proof.registration,
        trackers:proof.trackers,seedSeconds:proof.seedSeconds,announcedAt:proof.announcedAt});
      if (proofs[0]?.proof !== next) this.record(items,"removal-proof",next,at);
      return true;
    }).immediate();
  }

  finish(workId: string, transferId: string, operationId: string, at: string): void {
    this.db.transaction(() => {
      this.beforeWrite();
      const reference = JSON.stringify({ workId,transferId,operationId });
      const prior = this.intents(transferId);
      if (!prior.length || prior.some(row => row.reference !== reference))
        throw new Error("No matching retirement claim");
      if (this.db.query("SELECT 1 FROM lifecycle_events WHERE event='retired' AND reference=?").get(reference)) return;
      this.record(prior,"retired",reference,at);
    }).immediate();
  }
}
