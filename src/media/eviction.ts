import { lstatSync, readFileSync, unlinkSync, readlinkSync as readFileLink, openSync, fsyncSync, closeSync } from "node:fs";
import path from "node:path";
import { z } from "zod";
import { evict, type EvictionOutcome, type Restoration } from "@podible/engine/eviction";
import { assertWorkerActive, durableStep, type WorkerContext } from "../worker/context";
import { ownsMaintenance, retentionDisk, retentionProof } from "../worker/maintenance-operation";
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
  plan: { id: string; contentId: string; device: string; files: File[] };
  finishedAt: string | null;
  result: unknown;
};
type Fence = (effect: () => void) => void;
type Policy = Pick<Parameters<typeof evictionFiles>[0], "directory" | "reclaimableAllocation" | "afterCheckpoint"> & {
  mount(): RecoveryMount;
  checkpoint: string;
  observeDisk?: typeof observeRetentionDisk;
  digest?: (name: string) => Promise<string>;
  checkProof?(file: File, sha256: string): void;
  assertCurrent(): void;
  removalFence: Fence;
  supersedingRevision(): number | null;
  retireView(fence: Fence, active: () => void): void | Promise<void>;
  revalidate(file: File, proofs: ReadonlyMap<string, string>): Promise<void>;
  finish(absent: string[], receipt: ReturnType<typeof removalReceipt>): void;
  supersede(evidence: Restoration): void;
  restoredIds(result: unknown): string[];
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

export function videoMount(ctx: WorkerContext, root:string, view:"movies"|"tv") {
  return () => {
    if (ctx.repo.readSettings()?.[view].managedRoot!==root) throw new Error("Retention mount changed");
    return observeRecoveryMount(ctx.repo,root,view);
  };
}

export async function executeFileEviction(ctx: WorkerContext, reservation: Reservation, policy: Policy) {
  if (!ownsMaintenance(ctx)) throw new Error("Retention deletion requires durable execution");
  const { plan } = reservation;
  const { directory, afterCheckpoint, digest = retentionDigest } = policy;
  const {contentRoot,viewRoot} = policy.mount();
  const key = policy.checkpoint + ":" + plan.id;
  const observe = async () => measurement(await (policy.observeDisk ?? observeRetentionDisk)(contentRoot),plan.device);

  // Removal also checks the entire policy snapshot in the repository.
  // Restoration needs the same pinned storage, not unchanged unrelated settings.
  const mount = () => {
    assertWorkerActive(ctx);
    const current = policy.mount();
    if (current.state !== "verified" || current.contentId !== plan.contentId ||
        current.contentRoot!==contentRoot || current.viewRoot!==viewRoot ||
        String(lstatSync(contentRoot, { bigint: true }).dev) !== plan.device)
      throw new Error("Retention mount changed");
    return current;
  };
  const active = () => { mount(); policy.assertCurrent(); };
  const revision = () => { mount(); return policy.supersedingRevision(); };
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
    const proof = await retentionProof(ctx, key + ":proof:" + file.id, async () => {
      if (reservation.finishedAt) throw new Error("Missing original proof for restored file");
      if (revision() === null) policy.assertCurrent();
      return { sha256: await originalProof(contentRoot, file, digest) };
    });
    const sha256 = z.string().regex(/^[a-f0-9]{64}$/).parse(proof.sha256);
    policy.checkProof?.(file, sha256);
    proofs.set(file.id, sha256);
  };
  const reconcile = async (outcome: EvictionOutcome) => {
    if (outcome === "evicted") return;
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
  if (reservation.finishedAt) {
    const { result } = reservation;
    if (!result || typeof result !== "object" || !("outcome" in result) || result.outcome !== "superseded")
      return reconcile("evicted");
    const present = policy.restoredIds(result);
    const files = plan.files.filter(file => present.includes(file.id));
    if (files.length !== present.length) throw new Error("Invalid restoration membership");
    for (const file of files) {
      await readProof(file);
      await storage.verifyRestored(file);
    }
    return reconcile("superseded");
  }

  // Save all original proofs before the first rename. These checkpoint names
  // and the staging directory must survive upgrades with work in flight.
  const before = measurement(await retentionDisk(ctx, key + ":disk-before", async () => {
    if (revision() === null) policy.assertCurrent();
    return observe();
  }),plan.device);
  for (const file of plan.files) await readProof(file);
  const outcome = await durableStep(ctx, key + ":execute", () => evict({
    files: plan.files, storage, assertCurrent: active, supersedingRevision: revision,
    async retireView() {
      await policy.retireView(removeFence, active);
      await afterCheckpoint?.("view-retired");
    },
    async revalidate(file) {
      active();
      await policy.revalidate(file, proofs);
      await observe();
      active();
    },
    async finish(absent) {
      active();
      const after = await observe();
      removeFence(() => {
        storage.assertAbsent(plan.files);
        policy.finish(absent, removalReceipt(before,after));
      });
    },
    supersede(evidence, expected) {
      restoreFence(expected, () => {
        storage.assertRestored();
        policy.supersede(evidence);
      });
    },
  }));
  if (outcome === "superseded") await afterCheckpoint?.("demand-superseded");
  await reconcile(outcome);
}
