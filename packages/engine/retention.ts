/** A request survives deliberate eviction. Only new demand clears that decision. */
export function desiredAvailability(input: { requested: boolean; evicted?: boolean }) {
  return !input.requested ? "unrequested" : input.evicted ? "evicted" : "present";
}

export function underPressure(available: number | null, reserve: number) {
  return available === null || !Number.isSafeInteger(available) || available < 0 ? null : available < reserve;
}

const requestGrace = 30 * 86_400_000;

export function pastRequestGrace(requests: readonly (string | null)[], now: number) {
  return requests.length > 0 && requests.every(request => {
    const at = Date.parse(request ?? "");
    return Number.isFinite(at) && now - at >= requestGrace;
  });
}

export type RemovalOption = {
  key: string;
  device: string;
  eligible: boolean;
  requests: number;
  reclaimableBytes: number | null;
  history: readonly { playCount: number | null; lastViewedAt: string | null }[];
};

// Compare complete removal sets, never individual links. Eligibility comes
// from the format audit; ranking must not turn missing evidence into permission.
export function removalPriority(option: RemovalOption) {
  if (!option.eligible || !option.device || !option.history.length ||
      !Number.isSafeInteger(option.requests) || option.requests < 0 ||
      !Number.isSafeInteger(option.reclaimableBytes) || !option.reclaimableBytes || option.reclaimableBytes < 0)
    return null;
  let total = 0, latest = -Infinity;
  for (const entry of option.history) {
    const time = Date.parse(entry.lastViewedAt ?? "");
    if (!Number.isFinite(time) || !entry.playCount || entry.playCount < 0 || !Number.isSafeInteger(entry.playCount)) return null;
    total += entry.playCount;
    latest = Math.max(latest, time);
  }
  // A season watched once is not ten times as popular as a movie watched once.
  return { requests: option.requests, plays: total / option.history.length, latest, bytes: option.reclaimableBytes };
}

export function rankForRemoval<T extends RemovalOption>(options: readonly T[]) {
  return options.map(option => ({ option, rank: removalPriority(option) })).sort((a, b) => {
    if (!a.rank || !b.rank) return Number(!!b.rank) - Number(!!a.rank);
    return a.rank.requests - b.rank.requests || a.rank.plays - b.rank.plays ||
      a.rank.latest - b.rank.latest || b.rank.bytes - a.rank.bytes || a.option.key.localeCompare(b.option.key);
  });
}

export function chooseRemoval<T extends RemovalOption>(device: string, options: readonly T[]): T | undefined {
  const first = rankForRemoval(options.filter(option => option.device === device))[0];
  return first?.rank ? first.option : undefined;
}
