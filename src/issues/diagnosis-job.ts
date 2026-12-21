import type { JobRow } from "../app-types";
import type { JobStore } from "../db/job-store";
import { diagnoseScreenIssueSchema } from "./contracts";
import { diagnoseScreenIssue, type Diagnosis } from "./diagnosis";

export function queueScreenIssueDiagnosis(repo: Pick<JobStore, "createJob">, reportId: number): JobRow {
  return repo.createJob({ type: "screen_issue_diagnosis", payload: { reportId },
    idempotencyKey: `screen-issue-diagnosis:${reportId}`, maxAttempts: 1 });
}

export async function processScreenIssueDiagnosisJob(dependencies: Diagnosis): Promise<"done"> {
  const result = await diagnoseScreenIssue(dependencies);
  dependencies.assertActive();
  if (result?.status === "unavailable") throw new Error("Screen issue diagnosis is not configured");
  if (result?.status === "failed") throw new Error("Screen issue diagnosis failed");
  return "done";
}

export function diagnosisPayload(payload: string | null) {
  try { return diagnoseScreenIssueSchema.parse(JSON.parse(payload ?? "null")); }
  catch { throw new Error("Invalid screen issue diagnosis job payload"); }
}
