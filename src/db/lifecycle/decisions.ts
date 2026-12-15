import { RejectedRelease, rejectionReasons } from "@podible/engine/acquisition";
import { RejectedOffers } from "@podible/engine/rejections";
import { AttemptStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { usesLifecycle } from "./installation";

const rejected = z.object({
  releaseId: z.string().startsWith("offer:"),
  hash: z.string().min(1).optional(),
  reason: z.enum(rejectionReasons),
  action: z.enum(["next","stop"]),
});

export function rejectedOffers(db: Database, beforeWrite: () => void, jobId: number, id: string, item?: string) {
  if (!usesLifecycle(db)) return new RejectedOffers([], () => {});
  const attempts = new AttemptStore(db);
  const check = () => {
    if (!db.query("SELECT 1 FROM jobs WHERE id=? AND acquisition_id=?").get(jobId,id))
      throw new Error("Acquisition decision does not belong to this job");
  };
  check();
  const previous = attempts.rejections(id,item).map(reference => {
    const row = rejected.parse(JSON.parse(reference));
    return new RejectedRelease(row.reason,row.releaseId.slice("offer:".length),row.hash);
  });
  return new RejectedOffers(previous, (offer,action) => {
    db.transaction(() => {
      beforeWrite();
      check();
      attempts.decision(id, {
        releaseId:"offer:"+offer.key,hash:offer.hash?.toLowerCase(),reason:offer.reason,action,
      }, new Date().toISOString(), item);
    }).immediate();
  });
}
