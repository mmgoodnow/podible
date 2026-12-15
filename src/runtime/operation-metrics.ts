import { BroadcastChannel, isMainThread } from "node:worker_threads";

// Like publication timings, these are process metrics. The one background
// worker sends counts only, including heartbeats to refresh the current gauge.
const channel = new BroadcastChannel("podible:operation-stalls:v1");
channel.unref();
let stalled = 0;
let stalls = 0;

function collect(sample: { count: number; expired: boolean }) {
  if (!Number.isSafeInteger(sample?.count) || sample.count < 0) return;
  stalled = sample.count;
  if (sample.expired === true) stalls++;
}

if (isMainThread) channel.onmessage = event => collect(event.data);

export function reportStalledOperations(effects: readonly { stalled: boolean }[], expired = false) {
  const sample = { count: effects.filter(effect => effect.stalled).length, expired };
  if (isMainThread) collect(sample);
  else {
    try { channel.postMessage(sample); }
    catch { /* Telemetry must never interrupt lease handling. */ }
  }
}

export function operationMetricsPrometheus(queueAgeSeconds: number) {
  return [
    "# HELP podible_operations_stalled Active effects past their progress deadline awaiting settlement.",
    "# TYPE podible_operations_stalled gauge",
    `podible_operations_stalled ${stalled}`,
    "# HELP podible_operation_stalls_total Effect inactivity deadlines reached since process start.",
    "# TYPE podible_operation_stalls_total counter",
    `podible_operation_stalls_total ${stalls}`,
    "# HELP podible_operation_queue_age_seconds Seconds since the oldest due application job became runnable, or zero.",
    "# TYPE podible_operation_queue_age_seconds gauge",
    `podible_operation_queue_age_seconds ${queueAgeSeconds}`,
  ].join("\n") + "\n";
}
