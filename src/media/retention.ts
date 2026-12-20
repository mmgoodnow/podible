import { auditDeletion, auditProposal, type DeletionAuditInput } from "@podible/engine/retention";
import type { ObservedFile } from "./retention-policy-types";
import { z } from "zod";

type Origin = { id:number; client_id:string; native_id:string; location_json:string; file_id:string };

// fileOrigins orders by registration and file. One registration must identify
// exactly one client torrent and location across the entire removal set.
export function groupSeedOrigins<T extends Origin>(rows: readonly T[]) {
  const bindings = new Map<number, T & { fileIds:string[] }>();
  for (const row of rows) {
    const binding = bindings.get(row.id);
    if (!binding) bindings.set(row.id, {...row, fileIds:[row.file_id]});
    else if (binding.client_id !== row.client_id || binding.native_id !== row.native_id ||
        binding.location_json !== row.location_json) throw Error("Conflicting seed registration");
    else if (!binding.fileIds.includes(row.file_id)) binding.fileIds.push(row.file_id);
  }
  return [...bindings.values()];
}

export function seedDownload(row: Origin & {fileIds:string[]}) {
  return {id:row.id, clientId:row.client_id, nativeId:row.native_id, locationJson:row.location_json, fileIds:row.fileIds};
}

export type ResourceKey = { namespace: string; id: string };
export const desiredPresence = z.enum(["present", "evicted"]);
export const actualPresence = z.enum(["present", "missing", "unknown"]);
export const retentionAction = z.enum(["requested", "evicted", "observed", "withdrawn"]);
export type DesiredPresence = z.infer<typeof desiredPresence>;
export type ActualPresence = z.infer<typeof actualPresence>;
export type RetentionAction = z.infer<typeof retentionAction>;

export type RetentionResource = {
  key: ResourceKey;
  desiredPresence: DesiredPresence;
  actualPresence: ActualPresence;
  revision: number;
  updatedAt: string;
};
export type RetentionEvent = {
  key: ResourceKey;
  revision: number;
  action: RetentionAction;
  reason: string;
  desiredPresence: DesiredPresence;
  actualPresence: ActualPresence;
  createdAt: string;
};

export function validateResourceKey(key: ResourceKey): void {
  if (
    !key || typeof key.namespace !== "string" ||
    key.namespace.length > 64 || !/^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/.test(key.namespace) ||
    typeof key.id !== "string" || !key.id.length || key.id.length > 256 ||
    key.id.trim() !== key.id || /[\x00-\x1f\x7f]/.test(key.id)
  ) throw new TypeError("Invalid retention resource key");
}

// Report measured allocation even for protected groups. Only the engine's
// all-or-nothing reclaimableBytes may be used to authorize a removal.
export function assessRemoval(files: readonly ObservedFile[], facts: Omit<DeletionAuditInput,"files">,
  usage?: Parameters<typeof auditProposal>[1]) {
  const input = { ...facts, files: files.map(file => ({
    fileId: file.physicalId ?? "unverified:" + file.id, ownership: file.ownership,
    references: file.references, verifiedReclaimableBytes: file.verifiedReclaimableBytes,
  })) };
  const audit = usage ? auditProposal(input, usage) : auditDeletion(input);
  const measured = files.length > 0 && files.every(file => file.verifiedReclaimableBytes !== null);
  const bytes = measured ? files.reduce((sum,file) => sum + file.verifiedReclaimableBytes!, 0) : null;
  return { audit, verifiedReclaimableBytes: Number.isSafeInteger(bytes) ? bytes : null };
}

export { MINIMUM_SEED_SECONDS as MIN_SEED_SECONDS } from "@podible/engine/retirement";
export {
  recoveryDecision, auditDeletion, type RecoveryDecision, type DeletionFileEvidence, type SeedObligation,
  type DeletionAuditInput, type DeletionBlockerCode, type DeletionBlocker, type DeletionAudit,
} from "@podible/engine/retention";
