import { RegistrationJournal } from "@podible/lifecycle/registration";
import { z } from "zod";
import type { Database } from "bun:sqlite";
import type { BooksRepo } from "../repo";
import { readTransmissionIdentity } from "./managed-transmission";
import { stewardshipBinding } from "./torrent-stewardship";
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
  const current = repo.registrations.state(refSchema.parse(ref));
  return current.claim || current.retired || current.users.length ? null : current.useRevision;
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
    const raw = binding.media === "books" ? repo.bookTorrents.get(binding.hash) : repo.movies.torrent(binding.clientId, binding.hash);
    const actual = raw ? stewardshipBinding(repo, binding.media === "books" ? "books" : "screen", { ...raw }, binding.clientId) : null;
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
  return {
    inspect,
    claim(binding, operationId, expected) {
      return repo.transaction(() => {
        const ref = refFor(binding), current = repo.registrations.state(refSchema.parse(ref)), snapshot = inspect(binding);
        if (!options.globalMaintenanceHeld() || !snapshot.completeInventory || snapshot.domainBindings || snapshot.activeConsumers || snapshot.activeAcquisitions || snapshot.activePublications ||
            snapshot.bindingDigest !== binding.bindingDigest || retirementDigest(snapshot) !== retirementDigest(expected) || current.retired)
          throw new Error("Global orphan retirement claim no longer has complete zero-use proof");
        const {id,generation} = repo.registrations.claim(ref,{operationId,bindingDigest:binding.bindingDigest,
          configurationDigest:snapshot.configurationDigest,consumerRevision:retirementDigest(snapshot.revision)});
        return {id,generation};
      });
    },
    assert(binding, operationId, claim, expected) {
      const current = repo.registrations.state(refFor(binding)), actual = inspect(binding);
      if (!options.globalMaintenanceHeld() || !actual.completeInventory || actual.domainBindings || actual.activeConsumers || actual.activeAcquisitions || actual.activePublications ||
          current.retired || current.claim?.id !== claim.id || current.claim.generation !== claim.generation || current.claim.operationId !== operationId ||
          current.claim.bindingDigest !== binding.bindingDigest || current.claim.configurationDigest !== actual.configurationDigest ||
          current.claim.consumerRevision !== retirementDigest(actual.revision) || retirementDigest(actual) !== retirementDigest(expected))
        throw new Error("Torrent retirement admission/consumer/configuration fence changed");
    },
    finish(binding, operationId, claim, outcome) {
      repo.transaction(() => repo.registrations.finish(refFor(binding),operationId,claim,outcome==="retired"));
    },
  };
}
