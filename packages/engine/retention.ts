import { MINIMUM_SEED_SECONDS as MIN_SEED_SECONDS } from "./retirement";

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

// One version can satisfy several items through the same physical object.
// Every member needs its own evidence; usage cannot be borrowed from a sibling.
export function holdingUsage(created:string, claims:readonly {createdAt:string;userId:number|null}[],
  members:readonly {item:string;days:number;latest:string|null}[], now:number) {
  const items = members.map(m=>m.item);
  if (!items.length || new Set(items).size!==items.length || !Number.isFinite(now) ||
      !pastRequestGrace([created,...claims.map(c=>c.createdAt),...members.map(m=>m.latest)],now)) return;
  const history = members.map(m=>({playCount:m.days,lastViewedAt:m.latest}));
  const lastDownload = members.reduce((a,b)=>Date.parse(a.latest!)>Date.parse(b.latest!)?a:b).latest!;
  if (!verifiedUsage({history,lastDownload,now})) return;
  return {items,history,lastDownload,requests:new Set(claims.map(c=>c.userId)).size};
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

// Keep observation bounded by the supplied inventory page. A lost lease
// cannot advance the cursor past a partially inspected page.
export async function auditPressurePage<T>(rows: readonly T[], active: () => void,
  inspect: (row: T) => Promise<AuditedRemoval | undefined>, advance: () => void) {
  const options: AuditedRemoval[] = [];
  for (const row of rows) {
    active();
    const option = await inspect(row);
    if (option) options.push(option);
  }
  active();
  advance();
  return options;
}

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

type RetentionResource = {
  desiredPresence: "present" | "evicted";
  actualPresence: "present" | "missing" | "unknown";
};

export type RecoveryDecision = {
  action: "recover" | "none" | "inspect";
  reason: string;
};

/** A recommendation about intent, not permission to enqueue or acquire anything. */
export function recoveryDecision(resource: RetentionResource | null): RecoveryDecision {
  if (!resource) return { action: "inspect", reason: "No retained intent; do not infer demand from missing files." };
  if (resource.desiredPresence === "evicted")
    return { action: "none", reason: "Deliberately evicted; only an explicit re-request restores desired presence." };
  if (resource.actualPresence === "missing")
    return { action: "recover", reason: "Desired present but verified missing; accidental loss needs recovery." };
  if (resource.actualPresence === "unknown")
    return { action: "inspect", reason: "Desired present but actual presence is unknown; verify before recovery." };
  return { action: "none", reason: "Desired present and observed present; no recovery needed." };
}

export type DeletionFileEvidence = {
  /** Stable physical allocation identity, not a pathname or a content hash. */
  fileId: string;
  ownership: "verified-owned" | "foreign" | "unknown";
  references: "verified-unshared" | "shared" | "unknown";
  verifiedReclaimableBytes: number | null;
};
export type SeedObligation = {
  id: string;
  /** Verified surviving copies for this exact obligation, not remote swarm seeders. */
  remainingSeedableCopies: number | null;
  verifiedSecondsSeeded: number | null;
  /** Verified tracker time requirement; zero means explicitly none, null means unknown. */
  requiredSecondsSeeded: number | null;
  otherRequirements: "verified-satisfied" | "unmet" | "unknown";
};
type Usage = {
  history: readonly { playCount?: number | null; lastViewedAt?: string | null }[];
  now: number;
} & ({ coverage: string; activePlayback?: string } | { lastDownload: string });

export function verifiedUsage(usage: Usage) {
  const {history,now} = usage;
  const covered = "lastDownload" in usage ? pastRequestGrace([usage.lastDownload],now) : usage.coverage === "global-all-users";
  return covered && history.length > 0 && history.every(entry =>
    Number.isSafeInteger(entry.playCount) && (entry.playCount ?? 0) > 0 &&
    Date.parse(entry.lastViewedAt ?? "") <= now + 300_000);
}

export type DeletionAuditInput = {
  resource: RetentionResource | null;
  files: readonly DeletionFileEvidence[];
  claims: RetentionClaims | null;
  watchState: "watched" | "unwatched" | "unknown";
  seeding:
    | { kind: "verified-not-applicable" }
    | { kind: "unknown" }
    | { kind: "obligations"; obligations: readonly SeedObligation[] };
};
export type DeletionBlockerCode =
  | "intent-unknown" | "desired-present" | "presence-unverified"
  | ReturnType<typeof retentionBlockers>[number]["code"]
  | "watch-history-unknown-or-unwatched" | "playback-active-or-unknown"
  | "watch-unknown" | "unwatched" | "no-files" | "file-identity-invalid"
  | "ownership-unverified" | "shared-references" | "references-unverified"
  | "bytes-unverified" | "no-reclaimable-bytes"
  | "seed-obligations-unknown" | "seed-copies-unknown" | "seed-history-unknown"
  | "seed-requirements-unknown" | "seed-minimum" | "seed-requirements-unmet";
export type DeletionBlocker = { code: DeletionBlockerCode; message: string };
export type DeletionAudit = {
  eligible: boolean;
  summary: string;
  blockers: DeletionBlocker[];
  /** Zero for any blocked plan; this is not logical file length or partial-plan savings. */
  reclaimableBytes: number;
  desiredRecovery: RecoveryDecision;
};

const knownCount = (value: number | null): value is number =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 0;

/** Pure, all-or-nothing evidence audit. It never observes, changes intent, or deletes. */
export function auditDeletion(input: DeletionAuditInput): DeletionAudit {
  return assess(input);
}

// Project a possible intent for ranking only. Only a committed reservation
// and a fresh writer fence can grant removal authority.
export function auditProposal(input: DeletionAuditInput, usage: Usage): DeletionAudit {
  return assess(input, usage);
}

function assess(input: DeletionAuditInput, proposal?: Usage): DeletionAudit {
  const blockers: DeletionBlocker[] = [];
  const block = (code: DeletionBlockerCode, message: string) => blockers.push({ code, message });
  if (!input.resource) block("intent-unknown", "No retained resource intent.");
  else {
    if (!proposal && input.resource.desiredPresence !== "evicted")
      block("desired-present", "Resource is still desired present; no deliberate eviction intent.");
    if (input.resource.actualPresence !== "present")
      block("presence-unverified", "Files are not verified present; inspect rather than infer reclaimable storage.");
  }
  blockers.push(...retentionBlockers(input.claims));
  if (input.watchState === "unwatched") block("unwatched", "Resource has not been watched/read/listened to.");
  else if (input.watchState !== "watched") block("watch-unknown", "Watch/consumption data is unknown.");

  if (proposal) {
    if (!verifiedUsage(proposal) || input.watchState !== "watched")
      block("watch-history-unknown-or-unwatched", "Complete verified consumption history is required.");
    if (!("lastDownload" in proposal) && proposal.activePlayback !== "none")
      block("playback-active-or-unknown", "Current use must be verified inactive.");
  }

  if (!input.files.length) block("no-files", "No known-owned physical files were supplied.");
  const identities = new Set<string>();
  let bytes = 0;
  for (const file of input.files) {
    if (!file.fileId?.trim() || identities.has(file.fileId))
      block("file-identity-invalid", `Missing or duplicate physical file identity: ${file.fileId}.`);
    identities.add(file.fileId);
    if (file.ownership !== "verified-owned")
      block("ownership-unverified", `${file.fileId}: ownership is ${file.ownership}; never claim foreign or unknown files.`);
    if (file.references === "shared") block("shared-references", `${file.fileId}: references outside the removal set still exist.`);
    else if (file.references !== "verified-unshared")
      block("references-unverified", `${file.fileId}: complete reference/link inventory is unverified.`);
    if (!knownCount(file.verifiedReclaimableBytes) || !Number.isSafeInteger(bytes + file.verifiedReclaimableBytes))
      block("bytes-unverified", `${file.fileId}: actual reclaimable allocation is unknown or unsafe to count.`);
    else bytes += file.verifiedReclaimableBytes;
  }
  if (bytes === 0) block("no-reclaimable-bytes", "No positive verified reclaimable bytes; file length is not disk savings.");

  if (input.seeding.kind === "obligations") {
    if (!input.seeding.obligations.length)
      block("seed-obligations-unknown", "Empty obligation inventory is not proof that seeding is inapplicable.");
    const obligations = new Set<string>();
    for (const obligation of input.seeding.obligations) {
      if (!obligation.id?.trim() || obligations.has(obligation.id))
        block("seed-obligations-unknown", "Seed obligation identity is missing or duplicated.");
      obligations.add(obligation.id);
      if (!knownCount(obligation.remainingSeedableCopies)) {
        block("seed-copies-unknown", `${obligation.id}: surviving seedable copies are unknown.`);
        continue;
      }
      if (obligation.remainingSeedableCopies > 0) continue;
      // Only a verified surviving seed copy can bypass checks on losing the last copy.
      if (!knownCount(obligation.verifiedSecondsSeeded))
        block("seed-history-unknown", `${obligation.id}: verified seconds seeded are unknown; retain the last seed copy.`);
      if (!knownCount(obligation.requiredSecondsSeeded))
        block("seed-requirements-unknown", `${obligation.id}: tracker time requirement is unknown.`);
      if (knownCount(obligation.verifiedSecondsSeeded) &&
          obligation.verifiedSecondsSeeded < Math.max(MIN_SEED_SECONDS, obligation.requiredSecondsSeeded ?? 0))
        block("seed-minimum", `${obligation.id}: last seed copy needs at least ${Math.max(MIN_SEED_SECONDS, obligation.requiredSecondsSeeded ?? 0)} verified seconds seeded (30-day floor).`);
      if (obligation.otherRequirements === "unmet")
        block("seed-requirements-unmet", `${obligation.id}: additional seed requirements are unmet.`);
      else if (obligation.otherRequirements !== "verified-satisfied")
        block("seed-requirements-unknown", `${obligation.id}: additional seed requirements are unknown.`);
    }
  } else if (input.seeding.kind !== "verified-not-applicable") {
    block("seed-obligations-unknown", "Seed obligation inventory is unknown; do not infer it from file paths or age.");
  }
  const eligible = blockers.length === 0;
  return {
    eligible,
    summary: eligible
      ? `Eligible on supplied evidence: ${bytes} verified reclaimable bytes; no deletion performed.`
      : `Blocked: ${blockers.map((entry) => entry.message).join(" ")}`,
    blockers,
    reclaimableBytes: eligible ? bytes : 0,
    desiredRecovery: recoveryDecision(input.resource),
  };
}
