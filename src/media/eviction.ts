import type { Access } from "../runtime/store-ports";
import { assertActive, type Lease } from "@podible/application/capabilities";
import { ownsMaintenance, type Maintenance, type Stores } from "../runtime/capabilities";
import { relievePressure, type PressureSource } from "@podible/engine/retention";
import { lstatSync, readFileSync, unlinkSync, readlinkSync as readFileLink, openSync, fsyncSync, closeSync } from "node:fs";
import path from "node:path";
import type { RemovalResult } from "@podible/lifecycle/evictions";
import type { ResourceKey } from "./retention";
import { z } from "zod";
import { evict, type RemovalSafety } from "@podible/engine/eviction";
import type { JobRow } from "../app-types";
import type { PhysicalFile } from "./retention-service";
import { evictionFiles, originalProof } from "./eviction-files";
import { observeRecoveryMount, observeRecoveryView, repairRecoveryView, recoveryContained, recoveryDirectory, type RecoveryMount } from "./recovery-filesystem";
import { withPublicationLock } from "./publication";
import type { LibraryViewEntry } from "./library-view";
import { observeRetentionDisk, retentionDigest } from "./retention-filesystem";
import type { RetentionDisk, RetentionFilePlan as File } from "./retention-policy-types";

function measurement(disk:RetentionDisk, device:string) {
  if (disk.state!=="known" || disk.device!==device || disk.availableBytes===null ||
      !Number.isSafeInteger(disk.availableBytes) || disk.availableBytes<0)
    throw new Error("Cannot measure free space on the planned device");
  return {...disk,availableBytes:disk.availableBytes};
}

function removalReceipt(before: ReturnType<typeof measurement>, after: ReturnType<typeof measurement>) {
  return {
    outcome:"evicted" as const, diskBefore:before, diskAfter:after,
    observedAvailableDeltaBytes:after.availableBytes-before.availableBytes,
    attributedFreedBytes:null,
    reason:"Measured filesystem availability; concurrent volume activity prevents attributing the delta to this eviction alone.",
  };
}

type Reservation = {
  jobId: number;
  plan: { id: string; contentId: string; device: string; files: File[] };
  finishedAt: string | null;
  result: RemovalResult | null;
};
type Fence = (effect: () => void) => void;
export type EvictionPolicy = Pick<Parameters<typeof evictionFiles>[0], "directory" | "reclaimableAllocation" | "afterCheckpoint"> & {
  reservation: Reservation;
  safety: RemovalSafety<PhysicalFile & {id:string}>;
  mount(): RecoveryMount;
  checkpoint: string;
  observeDisk?: typeof observeRetentionDisk;
  digest?: (name: string) => Promise<string>;
  checkProof?(file: File, sha256: string): void;
  assertCurrent(): void;
  removalFence: Fence;
  intentRevision: number;
  intent(): {desiredPresence:string; revision:number} | null | undefined;
  demandChanged?(): boolean;
  retireView(fence: Fence, active: () => void): void | Promise<void>;
  resource: ResourceKey;
  siblings?: {resource:ResourceKey;intentRevision:number}[];
  reconcilePublisher?():Promise<void>;
  restore(present: string[]): Record<string,unknown>;
  selectedEntries(): LibraryViewEntry[];
};

export function retireLinks(plan:{contentId:string;views:{relativePath:string;contentRelativePath:string}[]},
  contentRoot:string,viewRoot:string,fence:Fence) {
  const manifestPath = path.join(viewRoot, ".podible-view.json");
  if (!recoveryDirectory(viewRoot)) return;
  const stat = lstatSync(manifestPath);
  if (!stat.isFile() || stat.isSymbolicLink() || stat.size > 1024 ** 2) throw new Error("Library view manifest is unverified");
  const manifest = z.object({ contentId: z.string().uuid(), files: z.record(z.string(), z.array(z.string())) }).strict().parse(JSON.parse(readFileSync(manifestPath, "utf8")));
  if (manifest.contentId !== plan.contentId) throw new Error("Library view mount changed");
  try { lstatSync(path.join(viewRoot, ".podible-view-pending.json")); throw new Error("Library view publication is pending"); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  for (const view of plan.views) {
    const destination = recoveryContained(viewRoot, view.relativePath), content = recoveryContained(contentRoot, view.contentRelativePath);
    if (!recoveryDirectory(path.dirname(destination))) continue;
    let found;
    try { found = lstatSync(destination); } catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") continue; throw error; }
    if (!found.isSymbolicLink() || path.resolve(path.dirname(destination), readFileLink(destination)) !== content ||
        !manifest.files[view.relativePath]?.includes(view.contentRelativePath)) throw new Error("Library view path is foreign or changed");
    fence(() => {
      if (!recoveryDirectory(path.dirname(destination)) || !lstatSync(destination).isSymbolicLink() ||
          path.resolve(path.dirname(destination), readFileLink(destination)) !== content) throw new Error("Library view changed at retirement fence");
      unlinkSync(destination);
    });
    const directory = openSync(path.dirname(destination), "r");
    try { fsyncSync(directory); } finally { closeSync(directory); }
  }
  // Retain ownership entries during eviction. Missing links are replayable and can be restored
  // after newer demand; unrelated manifest entries are never rewritten or retired here.
}

export function videoMount(repo: Access<"readSettings" | "getJsonState">, root:string, view:"movies"|"tv") {
  return () => {
    if (repo.readSettings()?.[view].managedRoot!==root) throw new Error("Retention mount changed");
    return observeRecoveryMount(repo,root,view);
  };
}

type Allocation = {
  sources: readonly {
    namespaces: readonly [string,...string[]];
    pressure(): PressureSource | PressureSource[];
    load(id:string): EvictionPolicy;
  }[];
  afterCheckpoint?: EvictionPolicy["afterCheckpoint"];
};

type EvictionStore = Stores<"readSettings" | "retention" | "transferMetrics" | "transaction">;
async function reserve(ctx: EvictionStore & Lease, allocation: Allocation) {
  const settings = ctx.repo.readSettings();
  if (!settings) return;
  const snapshot = JSON.stringify(settings);
  await relievePressure(allocation.sources.flatMap(source => source.pressure()), settings.retention.minimumFreeBytes, () => {
    assertActive(ctx);
    return JSON.stringify(ctx.repo.readSettings()) === snapshot;
  },device => ctx.repo.retention.unfinishedOn(device), () => ctx.repo.transferMetrics.pressureEvidence());
}

// An explicit removal must match its reservation. A pressure job can choose
// only once, even after losing acknowledgement of a completed removal.
export async function executeFileEviction(ctx: EvictionStore & Maintenance<"disk" | "proof">, job: JobRow, allocation: Allocation): Promise<"done"> {
  if (!ownsMaintenance(ctx)) throw new Error("Retention cleanup requires durable execution");
  const {evictionId} = z.object({evictionId:z.string().uuid().optional()}).strict().parse(JSON.parse(job.payload_json ?? "{}"));
  const namespaces = allocation.sources.flatMap(source => source.namespaces);
  if (new Set(namespaces).size !== namespaces.length) throw Error("Ambiguous eviction policy");
  const reservations = () => ctx.repo.retention.removals.forJob(job.id);
  let rows = reservations();
  if (!evictionId && !rows.length) {
    await reserve(ctx,allocation);
    rows = reservations();
    if (!rows.length) return "done";
    await allocation.afterCheckpoint?.("intent-committed");
  }
  const [row] = rows;
  if (!row || rows.length !== 1 || (evictionId && row.id !== evictionId))
    throw new Error("Missing or ambiguous retention execution intent");
  const policy = allocation.sources.find(source => source.namespaces.includes(row.namespace))?.load(row.id);
  if (!policy || policy.reservation.jobId !== job.id || policy.reservation.plan.id !== row.id)
    throw new Error("Unknown retention execution intent");
  await executeReservation(ctx, policy);
  return "done";
}

async function executeReservation(ctx: EvictionStore & Maintenance<"disk" | "proof">, policy: EvictionPolicy) {
  const {reservation, safety} = policy;
  if (!ownsMaintenance(ctx)) throw new Error("Retention deletion requires durable execution");
  const { plan } = reservation;
  const { directory, afterCheckpoint, digest = retentionDigest } = policy;
  const {contentRoot,viewRoot} = policy.mount();
  const key = policy.checkpoint + ":" + plan.id;
  const observe = async () => measurement(await (policy.observeDisk ?? observeRetentionDisk)(contentRoot),plan.device);

  // Removal also checks the entire policy snapshot in the repository.
  // Restoration needs the same pinned storage, not unchanged unrelated settings.
  const mount = () => {
    assertActive(ctx);
    const current = policy.mount();
    if (current.state !== "verified" || current.contentId !== plan.contentId ||
        current.contentRoot!==contentRoot || current.viewRoot!==viewRoot ||
        String(lstatSync(contentRoot, { bigint: true }).dev) !== plan.device)
      throw new Error("Retention mount changed");
    return current;
  };
  const active = () => { mount(); policy.assertCurrent(); };
  const revision = () => {
    mount();
    const intent = policy.intent();
    if (intent?.desiredPresence === "present" && intent.revision > policy.intentRevision) return intent.revision;
    return policy.demandChanged?.() ? policy.intentRevision : null;
  };
  const removeFence: Fence = effect => policy.removalFence(() => { mount(); effect(); });
  const restoreFence = (expected: number, effect: () => void) => ctx.repo.transaction(() => {
    if (revision() !== expected) throw new Error("Recovery demand changed");
    effect();
  });
  const proofs = new Map<string, string>();
  const storage = evictionFiles({
    root: contentRoot, directory, id: plan.id, contentId: plan.contentId, proofs, digest,
    reclaimableAllocation: policy.reclaimableAllocation, afterCheckpoint, removeFence, restoreFence,
  });
  const readProof = async (file: File) => {
    const proof = await ctx.maintenance.proof(key + ":proof:" + file.id, async () => {
      if (reservation.finishedAt) throw new Error("Missing original proof for restored file");
      if (revision() === null) policy.assertCurrent();
      return { sha256: await originalProof(contentRoot, file, digest) };
    });
    const sha256 = z.string().regex(/^[a-f0-9]{64}$/).parse(proof.sha256);
    policy.checkProof?.(file, sha256);
    proofs.set(file.id, sha256);
  };
  const reconcile = async () => {
    if (policy.reconcilePublisher) {
      mount();
      storage.assertRestored();
      return policy.reconcilePublisher();
    }
    // Only repair links for these proven files that are still selected.
    // Another season or a replacement version needs its own evidence.
    await withPublicationLock(mount().viewRoot, async () => ctx.repo.transaction(() => {
      const current = mount();
      const present = storage.assertRestored();
      if (!present.size) return;
      const entries = policy.selectedEntries().filter(entry => present.has(entry.contentPath));
      if (entries.length) repairRecoveryView(current, entries, observeRecoveryView(current, entries));
    }));
  };
  mount();
  let before: ReturnType<typeof measurement>;
  await evict({
    journal: {
      finished: reservation.finishedAt !== null, result: reservation.result,
      async measureBefore() {
        before = measurement(await ctx.maintenance.disk(key + ":disk-before", async () => {
          if (revision() === null) policy.assertCurrent();
          return observe();
        }),plan.device);
      },
      loadProof: readProof, verifyRestored: file => storage.verifyRestored(file), reconcile,
      async restored() { await afterCheckpoint?.("demand-superseded"); },
    },
    files: plan.files, storage, assertCurrent: active, supersedingRevision: revision,
    async retireView() {
      await policy.retireView(removeFence, active);
      await afterCheckpoint?.("view-retired");
    },
    safety: safety.kind === "exclusive" ? safety : {
      ...safety,
      seeds(members, file) {
        const object = (member: File) => ({ ...member, linkCount: 1,
          canonicalPath: path.join(contentRoot, member.relativePath), sha256: proofs.get(member.id)! });
        return safety.seeds(members.map(object), object(file));
      },
    },
    async revalidate() { await observe(); },
    async finish(absent) {
      active();
      const after = await observe();
      removeFence(() => {
        storage.assertAbsent(plan.files);
        for (const {resource,intentRevision} of [policy,...policy.siblings ?? []])
          ctx.repo.retention.observe(resource,{expectedRevision:intentRevision,actualPresence:"missing",
            reason:"Verified planned files absent; independent seeds retained"});
        ctx.repo.retention.removals.finish(plan.id,{...removalReceipt(before,after),present:[],absent});
      });
    },
    supersede(evidence, expected) {
      restoreFence(expected, () => {
        storage.assertRestored();
        ctx.repo.retention.removals.finish(plan.id,{outcome:"superseded",...evidence,restore:policy.restore});
      });
    },
  });
}
