import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { screenIssues as reports } from "../persistence/video";
import { createIssue, diagnoseIssue, issueInbox, listMyIssues } from "../../application/issues";
import { queueScreenIssueDiagnosis } from "../../issues/diagnosis-job";
import { repairVideo } from "../persistence/engine-import";
import { issuesRouter } from "../../rpc/issues-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore) {
  const screenIssues = reports(db, jobs.writeFence(db));
  const queue = { schedule: jobs.schedule.bind(jobs) };
  const { routes } = issuesRouter;
  return [
    bind(routes.create, createIssue, ({ userId }) => ({
      fileReport: input => screenIssues.create(userId, input, (id, versionId) =>
        versionId && repairVideo(db, jobs, userId, input.subject, versionId) ? "repair" : queueScreenIssueDiagnosis(queue, id)),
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
