import type { ReusePolicy } from "./values/engine";

// Index once, even when a release has many identically sized members.
// Equal names break a size tie only if exactly one source has that name.
// This is evidence for optimistic reuse. It does not verify any bytes.
export function reuseMatcher<T>(sources: readonly T[], size: (row: T) => number, name: (row: T) => string) {
  const bySize = new Map<number, T[]>();
  const byName = new Map<number, Map<string, T | null>>();
  for (const source of sources) {
    const bytes = size(source), label = name(source);
    const rows = bySize.get(bytes) ?? [];
    rows.push(source);
    bySize.set(bytes, rows);
    const names = byName.get(bytes) ?? new Map<string, T | null>();
    names.set(label, names.has(label) ? null : source);
    byName.set(bytes, names);
  }
  return (bytes: number, label: string, role?: "content" | "sidecar") => {
    const candidates = bySize.get(bytes) ?? [];
    const source = role === "sidecar" ? undefined :
      byName.get(bytes)?.get(label) ?? (candidates.length === 1 ? candidates[0] : undefined);
    return { source, candidates };
  };
}

export function validReusePolicy(policy: ReusePolicy) {
  return Number.isFinite(policy.minReuseRatio) && policy.minReuseRatio >= 0 && policy.minReuseRatio <= 1 &&
    Number.isSafeInteger(policy.maxExtraDownloadBytes) && policy.maxExtraDownloadBytes >= 0;
}

export function reuseBudget(policy: ReusePolicy,
  total: number, likely: number, exposure: number) {
  return {
    enough: (total ? likely / total : 1) >= policy.minReuseRatio,
    withinBudget: exposure <= policy.maxExtraDownloadBytes,
  };
}
