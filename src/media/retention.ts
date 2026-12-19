import { z } from "zod";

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

export { MINIMUM_SEED_SECONDS as MIN_SEED_SECONDS } from "@podible/engine/retirement";
export {
  recoveryDecision, auditDeletion, type RecoveryDecision, type DeletionFileEvidence, type SeedObligation,
  type DeletionAuditInput, type DeletionBlockerCode, type DeletionBlocker, type DeletionAudit,
} from "@podible/engine/retention";
