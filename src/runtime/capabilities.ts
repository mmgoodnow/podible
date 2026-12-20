import type { Lease } from "@podible/application/capabilities";
import type { AppSettings } from "@podible/application/settings-schema";
import type { BooksRepo } from "../repo";
import type { RetentionDisk } from "../media/retention-policy-types";

export type Repository = { repo: BooksRepo };
export type Stores<K extends keyof BooksRepo> = { readonly repo: Pick<BooksRepo, K> };
export type Settings<K extends keyof AppSettings = keyof AppSettings> = { getSettings(): Pick<AppSettings, K> };
type Observe<T> = (name: string, read: () => Promise<T>) => Promise<T>;
export type MaintenanceReceipts = {
  readonly key: string;
  id(name: string): string;
  reserve(name: string, limit: number): string | null;
  disk: Observe<RetentionDisk>;
  proof: Observe<{ sha256: string }>;
};

// Only the scheduler can change lanes. A receipt is not itself a live lease.
export type Maintenance<K extends keyof MaintenanceReceipts = never> = Lease & {
  readonly activeLocks?: Pick<ReadonlySet<string>, "has">;
  readonly maintenance?: Pick<MaintenanceReceipts, K>;
};

export function globalMaintenanceHeld(ctx: Maintenance) {
  return ctx.activeLocks?.has("*") === true;
}

export function ownsMaintenance<K extends keyof MaintenanceReceipts>(
  ctx: Maintenance<K>,
): ctx is Required<Maintenance<K>> {
  if (!ctx.maintenance || !ctx.assertOperationActive || !globalMaintenanceHeld(ctx)) return false;
  ctx.assertOperationActive();
  return true;
}
