import type { CrossSeedScope } from "../../src/media/cross-seed-state";
import { historicalMatches } from "./historical-reuse";
import type { forQueueSelectedCrossSeeds } from "./inputs";

export function queueSelectedCrossSeeds(repo:ReturnType<typeof forQueueSelectedCrossSeeds>,
  scope:CrossSeedScope, acquisitionId:number, selectedKey:string) {
  const copies=repo.selections.forSource(scope,acquisitionId,selectedKey);
  return historicalMatches(repo,scope,copies.map(copy=>({selectionCopyId:copy.id,origin:"acquisition-search"})))
    .map(row=>row.receipt);
}
