import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { screenIssues as reports } from "../persistence/video";
import { createIssue, diagnoseIssue, issueInbox, listMyIssues } from "../../application/issues";
import { queueScreenIssueDiagnosis } from "../../issues/diagnosis-job";
import { issuesRouter } from "../../rpc/issues-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const screenIssues = reports(db, jobs.writeFence(db));
  const queue = { createJob: jobs.createJob.bind(jobs) };
  const { routes } = issuesRouter;
  return [
    bind(routes.create, createIssue, ({ userId }) => ({
      fileAndQueueDiagnosis: input => screenIssues.create(userId, input, id => queueScreenIssueDiagnosis(queue, id)),
    })),
    bind(routes.listMine, listMyIssues, ({ userId }) => ({
      listMine: input => screenIssues.listMine(userId, input),
    })),
    bind(routes.inbox, issueInbox, () => ({ inbox: input => screenIssues.inbox(input) })),
    bind(routes.diagnose, diagnoseIssue, (_, { reportId }) => ({
      transaction: run => jobs.transaction(run),
      assessment: () => {
        const report = screenIssues.diagnosisInput(reportId);
        return report && { saved: report.saved ?? null };
      },
      enqueueDiagnosis: () => queueScreenIssueDiagnosis(queue, reportId).id,
    })),
  ];
}
