import type { Database } from "bun:sqlite";

// Local wake-ups are hints only. The committed delivery row is the sole
// authority, including on restart or after a transaction has rolled back.
const listeners = new WeakMap<Database, Map<string, () => void>>();

export function watchFeed(db: Database, acquisitionId: string, ready: () => boolean) {
  let listenersByAcquisition = listeners.get(db);
  if (!listenersByAcquisition) listeners.set(db, listenersByAcquisition = new Map());
  let signal!: () => void;
  const arrival = new Promise<void>((resolve,reject) => {
    signal = () => {
      if (listenersByAcquisition.get(acquisitionId) !== signal) return;
      try { if (ready()) resolve(); }
      catch (error) { reject(error); }
    };
  });
  listenersByAcquisition.set(acquisitionId, signal);
  return {
    arrival,
    close() {
      if (listenersByAcquisition.get(acquisitionId) === signal) listenersByAcquisition.delete(acquisitionId);
    },
  };
}

export function signalFeed(db: Database, acquisitionId: string) {
  // The feed handler owns a synchronous transaction. Never let a rollback
  // interrupt a search or allow a stale wake to reach a replacement listener.
  const signal = listeners.get(db)?.get(acquisitionId);
  if (signal) queueMicrotask(signal);
}
