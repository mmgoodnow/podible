import { randomUUID } from "node:crypto";

type Refresh = { jobId: number; shared: boolean };
type Observation = { id: number; status: string };
type RefreshAccess = {
  transaction(work: () => Refresh): Refresh;
  history(): Observation[];
  enqueue(key: string, maxAttempts: number): number;
};

export function refreshLibrary(access: RefreshAccess): Refresh {
  return access.transaction(() => {
    const active = access.history().find(job => job.status === "queued" || job.status === "running");
    if (active) return { jobId: active.id, shared: true };
    return { jobId: access.enqueue("admin-refresh:" + randomUUID(), 2), shared: false };
  });
}

const type = "full_library_refresh";
export type LibraryRefreshStore = {
  transaction(work: () => Refresh): Refresh;
  listJobsByType(kind: typeof type): Observation[];
  createJob(input: { type: typeof type; idempotencyKey: string; maxAttempts: number }): { id: number };
};

export function bindLibraryRefresh(store: LibraryRefreshStore): RefreshAccess {
  return {
    transaction: work => store.transaction(work),
    history: () => store.listJobsByType(type).map(({ id, status }) => ({ id, status })),
    enqueue: (idempotencyKey, maxAttempts) => store.createJob({ type, idempotencyKey, maxAttempts }).id,
  };
}
