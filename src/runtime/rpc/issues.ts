import { createIssue, diagnoseIssue, issueInbox, listMyIssues } from "../../application/issues";
import type { JobStore } from "../../db/job-store";
import { queueScreenIssueDiagnosis } from "../../issues/diagnosis-job";
import type { ScreenIssuesRepo } from "../../issues/repo";
import { issuesRouter } from "../../rpc/issues-router";
import { bind, type RpcServices } from "./binding";

type Sources = Pick<JobStore, "transaction" | "createJob"> & {
  screenIssues: Pick<ScreenIssuesRepo, "create" | "listMine" | "inbox" | "diagnosisInput">;
};

export function bindings(source: Sources, _services: RpcServices) {
  const { routes } = issuesRouter;
  const { screenIssues } = source;
  return [
    bind(routes.create, createIssue, ({ userId }) => ({
      fileAndQueueDiagnosis: input => screenIssues.create(userId, input, id => queueScreenIssueDiagnosis(source, id)),
    })),
    bind(routes.listMine, listMyIssues, ({ userId }) => ({
      listMine: input => screenIssues.listMine(userId, input),
    })),
    bind(routes.inbox, issueInbox, () => ({ inbox: input => screenIssues.inbox(input) })),
    bind(routes.diagnose, diagnoseIssue, (_, { reportId }) => ({
      transaction: run => source.transaction(run),
      assessment: () => {
        const report = screenIssues.diagnosisInput(reportId);
        return report && { saved: report.saved ?? null };
      },
      enqueueDiagnosis: () => queueScreenIssueDiagnosis(source, reportId).id,
    })),
  ];
}
