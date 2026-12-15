import { RejectedRelease, rejectionReasons } from "@podible/engine/acquisition";
import { CandidateHistory, type Choice } from "@podible/engine/choices";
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

const selected = z.object({
  releaseId: z.string().startsWith("offer:").min(7),
  position: z.number().int().nonnegative(),
  baseline: z.string().regex(/^[0-9a-f]{64}$/),
  cursor: z.string().regex(/^[0-9a-f]{64}$/),
  rankingId: z.string().regex(/^[0-9a-f]{64}$/).optional(),
});

export function candidateHistory(db: Database, beforeWrite: () => void, jobId: number, id: string, item?: string) {
  if (!usesLifecycle(db)) return new CandidateHistory([]);
  const attempts = new AttemptStore(db);
  const check = () => {
    if (!db.query("SELECT 1 FROM jobs WHERE id=? AND acquisition_id=?").get(jobId,id))
      throw new Error("Acquisition decision does not belong to this job");
  };
  check();
  const previous: RejectedRelease[] = [];
  let latest: Choice | undefined;
  for (const {event,reference} of attempts.decisions(id,item)) {
    if (event === "candidate-selected") {
      const {releaseId,...row} = selected.parse(JSON.parse(reference));
      latest = {key:releaseId.slice("offer:".length),...row};
    } else {
      const row = rejected.parse(JSON.parse(reference));
      previous.push(new RejectedRelease(row.reason,row.releaseId.slice("offer:".length),row.hash));
    }
  }
  const write = (row: z.infer<typeof selected> | z.infer<typeof rejected>) => {
    db.transaction(() => {
      beforeWrite();
      check();
      attempts.decision(id,row,new Date().toISOString(),item);
    }).immediate();
  };
  return new CandidateHistory(previous,latest,{
    select: ({key,...choice}) => write(selected.parse({releaseId:"offer:"+key,...choice})),
    reject: (offer,action) => write(rejected.parse({
      releaseId:"offer:"+offer.key,hash:offer.hash?.toLowerCase(),reason:offer.reason,action,
    })),
  });
}
