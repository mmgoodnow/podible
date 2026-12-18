export function underPressure(available: number | null, reserve: number) {
  return available === null || !Number.isSafeInteger(available) || available < 0 ? null : available < reserve;
}

export const requestGrace = 30 * 86_400_000;

export type RetentionClaims = { activeAcquisitions: number; publishing: boolean; libraryWriter: boolean };
type Conflict = "acquisitions-unknown" | "active-acquisitions" | "active-publication" | "active-library-work";

export function retentionBlockers(claims: RetentionClaims | null) {
  const blockers: { code: Conflict; message: string }[] = [];
  if (!claims || !Number.isSafeInteger(claims.activeAcquisitions) || claims.activeAcquisitions < 0 ||
      typeof claims.publishing !== "boolean" || typeof claims.libraryWriter !== "boolean")
    blockers.push({ code: "acquisitions-unknown", message: "Could not verify which jobs are using these files." });
  else {
    if (claims.activeAcquisitions)
      blockers.push({ code: "active-acquisitions", message: claims.activeAcquisitions === 1
        ? "An acquisition may still use these files." : `${claims.activeAcquisitions} active acquisitions may use these files.` });
    if (claims.publishing) blockers.push({ code: "active-publication", message: "Publication is still pending." });
    if (claims.libraryWriter) blockers.push({ code: "active-library-work", message: "Another job may be updating the library." });
  }
  return blockers;
}

export function assertRetentionIdle(claims: RetentionClaims) {
  const [conflict] = retentionBlockers(claims);
  if (conflict) throw new Error(conflict.message);
}

export function pastRequestGrace(requests: readonly (string | null)[], now: number) {
  const end = requestGraceEnd(requests);
  return end !== null && now >= end;
}

export function requestGraceEnd(dates: readonly (string | null)[]) {
  if (!dates.length) return null;
  let latest = -Infinity;
  for (const date of dates) {
    const at = Date.parse(date ?? "");
    if (!Number.isFinite(at)) return null;
    latest = Math.max(latest,at);
  }
  return latest + requestGrace;
}

export type RemovalOption = {
  key: string;
  items?: readonly string[];
  supply?: number;
  opportunity?: number;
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
      (b.option.supply ?? 0) - (a.option.supply ?? 0) ||
      (b.option.opportunity ?? 0) - (a.option.opportunity ?? 0) ||
      a.rank.latest - b.rank.latest || b.rank.bytes - a.rank.bytes || a.option.key.localeCompare(b.option.key);
  });
}

export function chooseRemoval<T extends RemovalOption>(device: string, options: readonly T[]): T | undefined {
  const first = rankForRemoval(options.filter(option => option.device === device))[0];
  return first?.rank ? first.option : undefined;
}

export type PressureGuard = (actualDevice: string) => Promise<boolean>;
type AuditedRemoval = Omit<RemovalOption, "device"> & {
  // Revalidate the evidence and call the guard with the actual file device
  // immediately before committing the plan. Never credit estimated savings.
  commit(stillNeeded: PressureGuard): Promise<void>;
};

export type PressureSource = {
  observe(): Promise<{ state: "known" | "unknown"; device: string | null; availableBytes: number | null } | null>;
  audit(device: string): Promise<AuditedRemoval[]>;
};

/** A source opts into removal only when it can audit and retire a complete
 * set. All sources sharing a volume share one budget, including pending work. */
export async function relievePressure(sources: readonly PressureSource[], reserve: number, current: () => boolean,
  pending:(device:string)=>boolean, evidence?: () => {
    copies: ReadonlyMap<string,number>;
    downloads: readonly {device:string; remaining:number; waiting:number}[];
  }) {
  if (!Number.isSafeInteger(reserve) || reserve <= 0) return;
  const options: (AuditedRemoval & { device: string; source: PressureSource })[] = [];
  const available = new Map<string, number>();
  async function pressuredDevice(source: PressureSource) {
    if (!current()) return null;
    const disk = await source.observe();
    if (!current() || disk?.state !== "known" || !disk.device || disk.availableBytes === null ||
        !underPressure(disk.availableBytes, reserve)) return null;
    const { device } = disk;
    available.set(device, disk.availableBytes);
    return pending(device) ? null : device;
  }
  for (const source of sources) {
    const device = await pressuredDevice(source);
    if (!device) continue;
    for (const plan of await source.audit(device)) options.push({ ...plan, device, source });
  }
  // A maintenance turn owns one removal, even when several volumes are
  // low. Re-audit after its effects instead of spending a stale estimate.
  if (options.length && evidence) {
    const {copies, downloads} = evidence();
    for (const option of options) {
      const items = option.items?.length ? option.items : [option.key];
      // Protect the hardest member to replace. No scrape is not proof of supply.
      option.supply = items.reduce((min,item)=>Math.min(min,copies.get(item) ?? 0),Infinity);
      const budget = available.get(option.device)! + (option.reclaimableBytes ?? 0) - reserve;
      // Count the best single swarm we could join, not many downloads
      // each spending the same bytes. This never authorizes a download.
      option.opportunity = downloads.reduce((best,d)=>d.device === option.device && d.remaining <= budget
        ? Math.max(best,d.waiting) : best,0);
    }
  }
  for (const [device] of [...available].sort((a,b) => a[1]-b[1] || a[0].localeCompare(b[0]))) {
    const winner = chooseRemoval(device, options);
    if (!winner) continue;
    const stillNeeded: PressureGuard = async actual =>
      actual === device && await pressuredDevice(winner.source) === device;
    if (await stillNeeded(device)) return winner.commit(stillNeeded);
  }
}
