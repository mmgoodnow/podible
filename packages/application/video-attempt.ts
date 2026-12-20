import { z } from "zod";

export const videoAcquisitionCommand = z.object({ acquisitionId: z.int().positive() });

/** Catalog ids stay numeric at the video API boundary. An episode request
 * identifies the original requester, not everyone who can share a batch. */
export type VideoAttempt<K extends "movie" | "tv"> = {
  id: number;
  target_id: number;
  reason: "initial" | "upgrade" | "recovery";
  job_id: number | null;
  decision_json: string | null;
  finished_at: string | null;
  created_at: string;
} & (K extends "tv" ? { request_id: number | null } : {});
