import type { Database } from "bun:sqlite";
import { LifecycleStore } from "@podible/lifecycle/store";
import { PublicationSources } from "@podible/lifecycle/coordination";

// One slot per contributing registration. A physical file can cover many
// logical positions, without creating extra releases or ownership claims.
export function sealTransfers(db: Database, acquisitionId: string, versionId: string,
  parts: readonly {releaseId:string;transferId:string}[], guard: () => void) {
  const choice = new PublicationSources(db,guard);
  choice.sealSources(versionId,acquisitionId,parts.map(({releaseId,transferId}) => ({
    acquisition:acquisitionId, offer:releaseId, release:releaseId, transfer:transferId,
  })));
  const verified = new LifecycleStore(db,undefined,guard).versionSources(versionId,acquisitionId);
  if (verified.length !== parts.length || verified.some(({source},i) =>
      source.key !== parts[i]!.releaseId || source.transferId !== parts[i]!.transferId))
    throw Error("Unproven version origins");
}
