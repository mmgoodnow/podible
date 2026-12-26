import type { Database } from "bun:sqlite";
import { LifecycleStore } from "@podible/lifecycle/store";
import { AcquisitionParts } from "../../db/lifecycle/parts";

// One slot per contributing registration. A physical file can cover many
// logical positions, without creating extra releases or ownership claims.
export function sealTransfers(db: Database, jobId: number, acquisitionId: string, versionId: string,
  parts: readonly {releaseId:string;transferId:string}[], guard: () => void) {
  const choice = new AcquisitionParts(db,guard);
  const id = "sources:" + versionId;
  choice.start({ id, owner:jobId, version:versionId, offers:parts.map(p => p.releaseId) });
  for (const [position, {releaseId,transferId}] of parts.entries())
    choice.bind({ id,position,writer:jobId,offer:releaseId,release:releaseId,transfer:transferId });
  const verified = new LifecycleStore(db,undefined,guard).versionSources(versionId,acquisitionId);
  if (verified.length !== parts.length || verified.some(({source},i) =>
      source.key !== parts[i]!.releaseId || source.transferId !== parts[i]!.transferId))
    throw Error("Unproven version origins");
}
