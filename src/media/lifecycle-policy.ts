import type { Policy } from "@podible/engine/values/engine";
import type { Catalog } from "@podible/engine/values/evidence";
import type { Registration } from "@podible/engine/values/family";

// The observation and the acquisition must compare copies under one policy.
export function defaultPolicy(catalog: Catalog, registration: Registration): Policy {
  const { format, schema, defaults, playback } = registration;
  return {
    revision: "default:" + schema,
    profiles: catalog.items.map(item => ({ item: item.id, profile: defaults.default })),
    sequenceRules: [{ format, playback: playback ?? "require-end" }],
    assistance: { mode: "off" }, maxAttempts: 8, maxInspections: 8,
    maxPlans: 8, maxBatch: 100, maxWaitMs: 5000, retryIntervalMs: 30 * 60_000,
  };
}
