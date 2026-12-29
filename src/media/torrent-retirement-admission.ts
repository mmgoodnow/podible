import type { LibraryStore } from "../db/library-store";
import type { RegistrationJournal } from "@podible/lifecycle/registration";
import type { TestRequests } from "./test-requests";
import type { readConsumerCount } from "./torrent-retirement-query";
import type { RegistrationRef } from "@podible/lifecycle/registration";
import { managedRegistration } from "../db/torrent-records";
import { readTransmissionIdentity } from "./managed-transmission";
import { unusedRegistration } from "@podible/engine/retirement";
import { findBinding } from "./torrent-stewardship";
import { retirementDigest } from "./torrent-retirement-evidence";
import type { RetirementBinding, RetirementConsumerSnapshot, TorrentRetirementFence } from "./torrent-retirement-types";

type OrphanFence = Parameters<typeof findBinding>[0] & Pick<LibraryStore, "getJobStatus" | "transaction"> & {
  registrations: Pick<RegistrationJournal, "state" | "claim" | "finish">;
  testRequests: Pick<TestRequests, "historicalLinks">;
  readTorrentRetirementConsumers(binding: RetirementBinding, history?: Parameters<typeof readConsumerCount>[2], claim?: boolean): ReturnType<typeof readConsumerCount>;
};

type AdmissionRepo = { registrations: Pick<RegistrationJournal, "review"> };
export function idleTorrentUseRevision(repo: AdmissionRepo, ref: RegistrationRef): number | null {
  const review = repo.registrations.review(managedRegistration.parse(ref));
  return review.status === "idle" ? review.revision : null;
}

/** Default durable claim implementation; global '*' excludes worker callbacks, admission tokens exclude async HTTP producers. */
export function createOrphanRetirementFence(repo: OrphanFence, options: {
  globalMaintenanceHeld: () => boolean;
  readIdentityDigest?: () => string;
  testItem?: import("./torrent-retirement-types").TestItem;
  displacement?: (binding: RetirementBinding) => { digest: string; history: NonNullable<RetirementBinding["displaced"]> };
}): TorrentRetirementFence {
  const refFor = (binding: RetirementBinding) => ({ clientId: binding.clientId, infoHash: binding.hash });
  const inspect = (binding: RetirementBinding, claim = false): RetirementConsumerSnapshot => {
    const ref = refFor(binding), current = repo.registrations.state(managedRegistration.parse(ref)), settings = repo.readSettings();
    const actual = findBinding(repo, { ...ref, source: binding.media === "books" ? "books" : "screen" });
    const retainedHistory = options.displacement?.(binding);
    const test = options.testItem;
    const testHistory = test && repo.testRequests.historicalLinks(test.kind, test.itemId, binding);
    const domains = repo.readTorrentRetirementConsumers({ ...binding, displaced: retainedHistory?.history },testHistory,claim);
    // A complete inventory can still describe a protected registration.
    // Keep its exact consumer count separate from the engine’s grant.
    let complete = domains.complete && domains.released === true, activeAcquisitions = 0;
    for (const id of domains.jobIds) {
      try {
        const status = repo.getJobStatus(id);
        if (!status) complete = false;
        else if (["queued", "running"].includes(status)) activeAcquisitions++;
      } catch { complete = false; }
    }
    let identityDigest: string | null = null;
    try { identityDigest = options.readIdentityDigest?.() ?? retirementDigest(readTransmissionIdentity()); } catch { /* Unknown identity never authorizes a claim. */ }
    const configurationDigest = retirementDigest([settings?.libraryRoot, settings?.movies.managedRoot, settings?.tv.managedRoot, identityDigest]);
    if (retainedHistory && (test || binding.media === "books")) complete = false;
    return { completeInventory: !!identityDigest && !!actual && complete,
      domainBindings: domains.count, activeConsumers: current.users.length, activeAcquisitions, activePublications: domains.activePublications,
      bindingDigest: actual?.bindingDigest ?? "", configurationDigest,
      revision: retirementDigest([actual?.bindingDigest, domains, activeAcquisitions, current.useRevision, configurationDigest, ...(retainedHistory ? [retainedHistory.digest] : [])]) };
  };
  function verify(binding: RetirementBinding, expected: RetirementConsumerSnapshot, message: string, claim = false) {
    const actual = inspect(binding,claim);
    if (!options.globalMaintenanceHeld() || !unusedRegistration(binding.bindingDigest, actual) ||
        retirementDigest(actual) !== retirementDigest(expected)) throw new Error(message);
    return actual;
  }
  return {
    inspect,
    claim(binding, operationId, expected) {
      return repo.transaction(() => {
        const ref = refFor(binding);
        const snapshot = verify(binding, expected, "Global orphan retirement claim no longer has complete zero-use proof",true);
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
