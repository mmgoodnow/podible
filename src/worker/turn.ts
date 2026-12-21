import type { Transition } from "@podible/operations/store";
import type { JobRow } from "../app-types";
import type { SyncTransactionCallback } from "../db-transaction";
import type { JobName, MachineJob, jobPolicy } from "../job-types";
import type { FeedDecisions } from "../media/feed-decisions";
import type { AcquisitionProgress } from "./acquisition-types";
import type { maintenanceReceipts } from "./maintenance-operation";

export type AcquisitionKind = Exclude<MachineJob, "chapter_analysis" | "torrent_reuse_backfill">;
export type MaintenanceKind = { [K in JobName]: typeof jobPolicy[K]["mode"] extends "maintenance" ? K : never }[JobName];
export type HandlerKind = Exclude<JobName, MachineJob | MaintenanceKind>;
type FeedResult = "committed" | { status: number | null; retryAt: number | null; previous: string | null };
type State = Parameters<import("@podible/operations/store").Operations["checkpoint"]>[1];
export type Receipts = {
  feed(key: string): FeedResult | undefined;
  recordFeed(key: string, result: FeedResult): void;
  research(key: string): unknown;
  recordResearch(key: string, value: State): void;
};

export type BaseTurn = {
  job: JobRow;
  stage: string;
  state_json: string | null;
  generation: number;
  active(): void;
  check(): void;
  checkpoint(state: State, stage?: string): void;
  transaction<T>(action: SyncTransactionCallback<T>): T;
};

// Only a selector sees the turn. The operation specifies its own two arguments.
export type Turn<K extends JobName = JobName> = BaseTurn & (
  K extends HandlerKind ? { feedDecisions: FeedDecisions; syncReceipts: Receipts; deferProvider(ms: number): never }
  : K extends MaintenanceKind ? { maintenance: ReturnType<typeof maintenanceReceipts> }
  : K extends AcquisitionKind ? AcquisitionProgress & { copyReady(id: string): void } : {}
);

export type JobResult = "done" | Transition | (() => Transition);
