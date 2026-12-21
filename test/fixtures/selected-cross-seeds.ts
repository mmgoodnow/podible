import { selectedSeedEvidence } from "../../src/media/cross-seed";
import type { CrossSeedScope } from "../../src/media/cross-seed-state";
import { admitSeeds, scopeRegistration } from "../../src/media/seed-queue";
import type { forQueueSelectedCrossSeeds } from "./inputs";

// Direct evidence tests supply a single selection instead of a publication intent.
export function queueSelectedCrossSeeds(repo: ReturnType<typeof forQueueSelectedCrossSeeds>,
  scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  return repo.transaction(() => {
    const batch = selectedSeedEvidence(repo, scopeRegistration(scope), scope, acquisitionId, [selectedKey]);
    return admitSeeds(repo, batch).map(row => row.receipt);
  });
}
