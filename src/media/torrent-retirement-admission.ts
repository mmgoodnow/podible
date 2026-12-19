import { RegistrationJournal } from "@podible/lifecycle/registration";
import { z } from "zod";
import type { Database } from "bun:sqlite";
import type { BooksRepo } from "../repo";
import { readTransmissionIdentity } from "./managed-transmission";
import { unusedRegistration } from "@podible/engine/retirement";
import { findBinding } from "./torrent-stewardship";
import { retirementDigest } from "./torrent-retirement-evidence";
import type { RetirementBinding, RetirementConsumerSnapshot, TorrentRetirementFence } from "./torrent-retirement-types";

export type TorrentRecordRef = { clientId: string; infoHash: string };
type AdmissionRepo = Pick<BooksRepo, "transaction" | "registrations">;
const refSchema = z.object({ clientId: z.string().regex(/^transmission:[a-f0-9-]{36}$/), infoHash: z.string().regex(/^[a-f0-9]{40}$/) }).strict();
/** Producer admission survives ambiguous client effects, including a lost add acknowledgement. */
export function admitTorrentUse(repo: AdmissionRepo, ref: TorrentRecordRef, operationId: string): string {
  return repo.transaction(() => repo.registrations.admit(refSchema.parse(ref),operationId));
}
export function assertTorrentBindingWritable(repo: AdmissionRepo, ref: TorrentRecordRef, token?: string): void {
  repo.registrations.assertWritable(refSchema.parse(ref),token);
}
export function idleTorrentUseRevision(repo: AdmissionRepo, ref: TorrentRecordRef): number | null {
  const review = repo.registrations.review(refSchema.parse(ref));
  return review.status === "idle" ? review.revision : null;
}
export function assertTorrentDatabaseWritable(db: Database, ref: TorrentRecordRef): void {
  new RegistrationJournal(db).assertWritable(refSchema.parse(ref));
}
export function assertTorrentAdmitted(db: Database, clientId: string, infoHash: string): void {
  assertTorrentDatabaseWritable(db, { clientId, infoHash });
}
export function finishTorrentUse(repo: AdmissionRepo, ref: TorrentRecordRef, token: string): void {
  repo.transaction(() => repo.registrations.release(refSchema.parse(ref),token));
}
export function assertNoPendingTorrentRetirements(repo: AdmissionRepo): void {
  if (repo.registrations.pending().length) throw new Error("Torrent record retirement is unresolved; configuration changes are fenced");
}

/** Default durable claim implementation; global '*' excludes worker callbacks, admission tokens exclude async HTTP producers. */
export function createOrphanRetirementFence(repo: BooksRepo, options: {
  globalMaintenanceHeld: () => boolean;
  readIdentityDigest?: () => string;
  testItem?: import("./torrent-retirement-types").TestItem;
  retainedTvHistory?: (binding: RetirementBinding) => { digest: string; history: NonNullable<RetirementBinding["packHistory"]> };
}): TorrentRetirementFence {
  const refFor = (binding: RetirementBinding) => ({ clientId: binding.clientId, infoHash: binding.hash });
  const inspect = (binding: RetirementBinding): RetirementConsumerSnapshot => {
    const ref = refFor(binding), current = repo.registrations.state(refSchema.parse(ref)), settings = repo.readSettings();
    const actual = findBinding(repo, { ...ref, source: binding.media === "books" ? "books" : "screen" });
    const retainedHistory = options.retainedTvHistory?.(binding);
    const test = options.testItem;
    const testHistory = test && repo.testRequests.historicalLinks(test.kind, test.itemId, binding);
    const domains = repo.readTorrentRetirementConsumers({ ...binding, packHistory: retainedHistory?.history },testHistory);
    let complete = domains.complete, activeAcquisitions = 0;
    for (const id of domains.jobIds) {
      try {
        const job = repo.getJob(id);
        if (!job) complete = false;
        else if (["queued", "running"].includes(job.status)) activeAcquisitions++;
      } catch { complete = false; }
    }
    let identityDigest: string | null = null;
    try { identityDigest = options.readIdentityDigest?.() ?? retirementDigest(readTransmissionIdentity()); } catch { /* Unknown identity never authorizes a claim. */ }
    const configurationDigest = retirementDigest([settings?.libraryRoot, settings?.movies.managedRoot, settings?.tv.managedRoot, identityDigest]);
    if (retainedHistory && (test || binding.media !== "tv")) complete = false;
    return { completeInventory: !!identityDigest && !!actual && complete,
      domainBindings: domains.count, activeConsumers: current.users.length, activeAcquisitions, activePublications: domains.activePublications,
      bindingDigest: actual?.bindingDigest ?? "", configurationDigest,
      revision: retirementDigest([actual?.bindingDigest, domains, activeAcquisitions, current.useRevision, configurationDigest, ...(retainedHistory ? [retainedHistory.digest] : [])]) };
  };
  function verify(binding: RetirementBinding, expected: RetirementConsumerSnapshot, message: string) {
    const actual = inspect(binding);
    if (!options.globalMaintenanceHeld() || !unusedRegistration(binding.bindingDigest, actual) ||
        retirementDigest(actual) !== retirementDigest(expected)) throw new Error(message);
    return actual;
  }
  return {
    inspect,
    claim(binding, operationId, expected) {
      return repo.transaction(() => {
        const ref = refFor(binding);
        const snapshot = verify(binding, expected, "Global orphan retirement claim no longer has complete zero-use proof");
        const {id,generation} = repo.registrations.claim(ref,{operationId,bindingDigest:binding.bindingDigest,
          configurationDigest:snapshot.configurationDigest,consumerRevision:retirementDigest(snapshot.revision)});
        return {id,generation};
      });
    },
    assert(binding, operationId, claim, expected) {
      const message = "Torrent retirement admission/consumer/configuration fence changed";
      const actual = verify(binding, expected, message);
      const current = repo.registrations.state(refFor(binding));
      if (current.retired || current.claim?.id !== claim.id || current.claim.generation !== claim.generation || current.claim.operationId !== operationId ||
          current.claim.bindingDigest !== binding.bindingDigest || current.claim.configurationDigest !== actual.configurationDigest ||
          current.claim.consumerRevision !== retirementDigest(actual.revision)) throw new Error(message);
    },
    finish(binding, operationId, claim, outcome) {
      repo.transaction(() => repo.registrations.finish(refFor(binding),operationId,claim,outcome==="retired"));
    },
  };
}
