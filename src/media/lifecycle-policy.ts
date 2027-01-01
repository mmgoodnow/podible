import { validateProfile } from "@podible/engine/values/preference";
import type { Policy } from "@podible/engine/values/engine";
import type { Catalog, ModelRevision, Profile } from "@podible/engine/values/evidence";
import type { Registration } from "@podible/engine/values/family";

// The observation and the acquisition must compare copies under one policy.
export function defaultPolicy(catalog: Catalog, registration: Registration, selected?: Profile, model?: ModelRevision): Policy {
  const { format, schema, defaults, playback } = registration;
  const profile = validateProfile(selected ?? defaults.default);
  return {
    revision: selected ? "target:" + catalog.revision : "default:" + schema,
    profiles: catalog.items.map(item => ({ item: item.id, profile })),
    sequenceRules: [{ format, playback: playback ?? "require-end" }],
    assistance: model ? { mode: "unresolved", model, limit: 1 } : { mode: "off" }, maxAttempts: 8, maxInspections: 8, maxRejected: 3,
    maxPlans: 8, maxBatch: 100, maxWaitMs: 5000, retryIntervalMs: 30 * 60_000,
  };
}
