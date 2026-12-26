import type { Database } from "bun:sqlite";

// Local wake-ups are hints only. The committed delivery row is the sole
// authority, including on restart or after a transaction has rolled back.
const listeners = new WeakMap<Database, Map<number, () => void>>();

export function watchFeed(db: Database, jobId: number, ready: () => boolean) {
  let jobs = listeners.get(db);
  if (!jobs) listeners.set(db, jobs = new Map());
  let signal!: () => void;
  const arrival = new Promise<void>((resolve,reject) => {
    signal = () => {
      if (jobs.get(jobId) !== signal) return;
      try { if (ready()) resolve(); }
      catch (error) { reject(error); }
    };
  });
  jobs.set(jobId, signal);
  return {
    arrival,
    close() {
      if (jobs.get(jobId) === signal) jobs.delete(jobId);
    },
  };
}

export function signalFeed(db: Database, jobId: number) {
  // The feed handler owns a synchronous transaction. Never let a rollback
  // interrupt a search or allow a stale wake to reach a later job generation.
  const signal = listeners.get(db)?.get(jobId);
  if (signal) queueMicrotask(signal);
}
