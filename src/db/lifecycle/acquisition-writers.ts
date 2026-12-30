import { sql, type RawBuilder } from "@podible/database";

// A migrated receipt and a direct operation can share one owner. The owner
// may finish before its operation closes, so check both rows independently.
export function liveAcquisitionWriter(owner: RawBuilder<unknown>) {
  return sql`(j.acquisition_id=${owner} OR j.id='acquisition:' || ${owner})
    AND j.status IN ('ready','running','waiting')`;
}
