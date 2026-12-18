import { randomUUID } from "node:crypto";
import { z } from "zod";
import type { Claim, OperationStore } from "../db/operations";
import { retentionDiskSchema } from "../media/retention-policy-types";
import { durableStep, type WorkerContext } from "./context";

const proof = z.object({ sha256: z.string().regex(/^[a-f0-9]{64}$/) }).strict();
const receipts = z.object({
  v: z.literal(1),
  ids: z.record(z.string(), z.string().uuid()),
  disks: z.record(z.string(), retentionDiskSchema),
  proofs: z.record(z.string(), proof),
}).strict();

type Read<T> = () => Promise<T>;
type Disk = z.infer<typeof retentionDiskSchema>;
type Proof = z.infer<typeof proof>;

// Save only original observations that become impossible after moving files.
// Mount, demand, client ownership and playback must be read fresh on each try.
export function maintenanceReceipts(store: OperationStore, claim: Claim, active: () => void) {
  const state = receipts.parse(claim.state_json ? JSON.parse(claim.state_json) : { v: 1, ids: {}, disks: {}, proofs: {} });
  function save() {
    active();
    store.checkpoint(claim, state);
  }
  return {
    key: claim.id,
    savedId(name: string) {
      return Object.hasOwn(state.ids,name) ? state.ids[name] : undefined;
    },
    id(name: string) {
      active();
      if (!Object.hasOwn(state.ids, name)) {
        state.ids[name] = randomUUID();
        save();
      }
      return state.ids[name]!;
    },
    reserve(name: string, limit: number) {
      active();
      const key = "retire:" + name;
      if (name.startsWith("pack:") && !state.ids[key] && Object.keys(state.ids).some(k => k.startsWith("retire:pack:"))) return null;
      if (!state.ids[key] && Object.keys(state.ids).filter(k => k.startsWith("retire:")).length >= limit) return null;
      return this.id(key);
    },
    async disk(name: string, read: Read<Disk>) {
      active();
      if (!state.disks[name]) {
        state.disks[name] = retentionDiskSchema.parse(await read());
        save();
      }
      return state.disks[name]!;
    },
    async proof(name: string, read: Read<Proof>) {
      active();
      if (!state.proofs[name]) {
        state.proofs[name] = proof.parse(await read());
        save();
      }
      return state.proofs[name]!;
    },
  };
}

export function ownsMaintenance(ctx: WorkerContext) {
  return !!ctx.execution || !!(ctx.maintenance && ctx.assertOperationActive && ctx.activeLocks?.has("*"));
}

export function retentionDisk(ctx: WorkerContext, name: string, read: Read<Disk>) {
  return ctx.maintenance ? ctx.maintenance.disk(name, read) : durableStep(ctx, name, read);
}

export function retentionProof(ctx: WorkerContext, name: string, read: Read<Proof>) {
  return ctx.maintenance ? ctx.maintenance.proof(name, read) : durableStep(ctx, name, read);
}
