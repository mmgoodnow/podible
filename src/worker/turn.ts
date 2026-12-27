import type { Transition } from "@podible/operations/store";
import type { SyncTransactionCallback } from "../db-transaction";
import type { ServiceKind, MachineKind, servicePolicy } from "../service-operations";
import type { FeedDecisions } from "../media/feed-decisions";
import type { maintenanceReceipts } from "./maintenance-operation";

export type MaintenanceKind = { [K in ServiceKind]: typeof servicePolicy[K]["mode"] extends "maintenance" ? K : never }[ServiceKind];
export type HandlerKind = Exclude<ServiceKind, MachineKind | MaintenanceKind>;
type FeedResult = "committed" | { status: number | null; retryAt: number | null; previous: string | null };
type State = Parameters<import("@podible/operations/store").Operations["checkpoint"]>[1];
export type Receipts = {
  feed(key: string): FeedResult | undefined;
  recordFeed(key: string, result: FeedResult): void;
  research(key: string): unknown;
  recordResearch(key: string, value: State): void;
};

export type ExecutionTurn = {
  active(): void;
  check(): void;
  transaction<T>(action: SyncTransactionCallback<T>): T;
};

export type BaseTurn = ExecutionTurn & {
  receipt: number;
  book_id: number | null;
  release_id: number | null;
  input_json: string | null;
  dedupe_key: string | null;
  attempt_count: number;
  stage: string;
  state_json: string | null;
  generation: number;
  checkpoint(state: State): void;
};

// Only a selector sees the turn. The operation specifies its own two arguments.
export type Turn<K extends ServiceKind = ServiceKind> = BaseTurn & (
  K extends HandlerKind ? { feedDecisions: FeedDecisions; syncReceipts: Receipts; deferProvider(ms: number): never }
  : K extends MaintenanceKind ? { maintenance: ReturnType<typeof maintenanceReceipts> }
  : {}
);

export type ServiceResult = "done" | Transition | (() => Transition);
