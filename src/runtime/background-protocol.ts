export type BackgroundWorkerInput = { databasePath: string };
export type BackgroundWorkerReady = {
  type: "ready";
  pid: number;
  threadId: number;
  busyTimeoutMs: number;
};
export type BackgroundWorkerMessage = BackgroundWorkerReady | { type: "stopped" } | { type: "failed" }
  | { type: "acquisition-change" }
  | { type: "heartbeat"; draining?: boolean; stalledEffects: number; activeEffects: number; reservations: number };
export type BackgroundWorkerCommand = { type: "stop" };
