export type EvictionOutcome = "evicted" | "superseded";
export type Restoration = { present: string[]; absent: string[] };

// The staging name is the recovery journal. A missing source alone never
// proves removal, and a registration in the download client is not a file.
export interface EvictionStorage<File, Witness> {
  prepare(): Promise<void>;
  location(file: File): Promise<"original" | "staged" | "absent">;
  stage(file: File): Promise<void>;
  verifyStaged(file: File): Promise<Witness>;
  remove(file: File, witness: Witness): Promise<void>;
  restore(file: File, revision: number): Promise<"present" | "absent">;
}

export type RemovalSafety<File> = { kind: "exclusive" } | {
  kind: "independent";
  scope: "set" | "member";
  inventory(): Promise<void>;
  seeds(members: readonly File[], current: File): Promise<{ state: "verified-independent-seed-store" | "last-copy-or-unknown" }>;
  playback(): Promise<boolean>;
};

export interface Eviction<File, Witness> {
  journal?: {
    finished: boolean;
    result: (Restoration & { outcome: EvictionOutcome }) | null;
    measureBefore(): Promise<void>;
    loadProof(file: File): Promise<void>;
    verifyRestored(file: File): Promise<void>;
    reconcile(): Promise<void>;
    restored(): Promise<void>;
  };
  safety: RemovalSafety<File>;
  files: readonly File[];
  storage: EvictionStorage<File, Witness>;
  assertCurrent(): void;
  supersedingRevision(): number | null;
  retireView(): Promise<void>;
  revalidate(file: File): Promise<void>;
  finish(absent: string[]): Promise<void>;
  supersede(evidence: Restoration, revision: number): void;
}

/** Operate on one frozen removal set. Neither a restart nor new demand
 * grants permission to change that set or discard an unverified file. */
export async function evict<File extends { id: string }, Witness>(job: Eviction<File, Witness>): Promise<EvictionOutcome> {
  const { files, storage } = job;
  const ids = files.map(file => file.id);
  if (!ids.length || new Set(ids).size !== ids.length) throw new Error("Invalid eviction membership");
  const {journal} = job;
  if (journal?.finished) {
    const {result} = journal;
    if (!result) throw Error("Completed eviction has no outcome");
    if (result.outcome === "superseded") {
      for (const file of files) {
        if (!result.present.includes(file.id)) continue;
        await journal.loadProof(file);
        await journal.verifyRestored(file);
      }
      await journal.reconcile();
    }
    return result.outcome;
  }
  if (journal) {
    // Checkpoint every original before the first view change or rename.
    await journal.measureBefore();
    for (const file of files) await journal.loadProof(file);
  }
  async function revalidate(file: File) {
    job.assertCurrent();
    const { safety } = job;
    if (safety.kind === "independent") {
      await safety.inventory();
      const seeds = await safety.seeds(safety.scope === "set" ? files : [file], file);
      if (seeds.state !== "verified-independent-seed-store") throw new Error("Independent seed-store evidence is no longer verified");
      // Hashing may take minutes. Never authorize deletion from pre-hash playback.
      if (!await safety.playback()) throw new Error("Fresh post-hash watch or playback evidence is no longer eligible");
    }
    await job.revalidate(file);
    job.assertCurrent();
  }
  let revision: number | null;
  try {
    job.assertCurrent();
    await job.retireView();
    job.assertCurrent();
    await storage.prepare();
    for (const file of files) {
      job.assertCurrent();
      const location = await storage.location(file);
      if (location === "absent") continue;
      await revalidate(file);
      if (location === "original") await storage.stage(file);
      const witness = await storage.verifyStaged(file);
      // Inspection can be slow. Re-read seed and playback evidence, then
      // compare the same physical object inside the final write fence.
      await revalidate(file);
      await storage.remove(file, witness);
    }
    job.assertCurrent();
    for (const file of files) {
      if (await storage.location(file) !== "absent") throw new Error("Eviction is not verified absent");
    }
    await job.finish(ids);
    return "evicted";
  } catch (error) {
    revision = job.supersedingRevision();
    if (revision === null) throw error;
  }

  // Restoration itself is restartable. Never handle a failed restore as
  // another supersession or acknowledge a partially checked set.
  const evidence: Restoration = { present: [], absent: [] };
  for (const file of files) evidence[await storage.restore(file, revision)].push(file.id);
  job.supersede(evidence, revision);
  await journal?.restored();
  await journal?.reconcile();
  return "superseded";
}
