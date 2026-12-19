import { randomUUID } from "node:crypto";
import { z } from "zod";
import type { Claim, OperationStore } from "../db/operations";
import { retentionDiskSchema } from "../media/retention-policy-types";
import type { MaintenanceReceipts } from "../runtime/capabilities";

const proof = z.object({ sha256: z.string().regex(/^[a-f0-9]{64}$/) }).strict();
const receipts = z.object({
  v: z.literal(1),
  ids: z.record(z.string(), z.string().uuid()),
  disks: z.record(z.string(), retentionDiskSchema),
  proofs: z.record(z.string(), proof),
}).strict();

// Save only original observations that become impossible after moving files.
// Mount, demand, client ownership and playback must be read fresh on each try.
export function maintenanceReceipts(store: Pick<OperationStore, "checkpoint">, claim: Claim, active: () => void): MaintenanceReceipts {
  const state = receipts.parse(claim.state_json ? JSON.parse(claim.state_json) : { v: 1, ids: {}, disks: {}, proofs: {} });
  function id(name: string) {
    if (!Object.hasOwn(state.ids, name)) {
      state.ids[name] = randomUUID();
      store.checkpoint(claim, state);
    }
    return state.ids[name]!;
  }
  function observation<T>(rows: Record<string, T>, schema: z.ZodType<T>) {
    return async (name: string, read: () => Promise<T>) => {
      active();
      if (!Object.hasOwn(rows, name)) {
        const value = schema.parse(await read());
        active();
        rows[name] = value;
        store.checkpoint(claim, state);
      }
      return rows[name]!;
    };
  }
  return {
    key: claim.id,
    id(name) { active(); return id(name); },
    reserve(name, limit) {
      active();
      const key = "retire:" + name;
      if (!state.ids[key]) {
        const used = Object.keys(state.ids).filter(k => k.startsWith("retire:"));
        if (used.length >= limit || name.startsWith("pack:") && used.some(k => k.startsWith("retire:pack:"))) return null;
      }
      return id(key);
    },
    disk: observation(state.disks, retentionDiskSchema),
    proof: observation(state.proofs, proof),
  };
}
