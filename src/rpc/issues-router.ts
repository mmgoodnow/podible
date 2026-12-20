import { createScreenIssueSchema, diagnoseScreenIssueSchema, listScreenIssuesSchema, screenIssueDiagnosisRequestResultSchema,
  screenIssueInboxPageSchema, screenIssueInboxSchema, screenIssuePageSchema, screenIssueSchema } from "../issues/contracts";
import { queueScreenIssueDiagnosis } from "../issues/diagnosis-job";
import { defineMethod, defineRouter } from "./framework";
import { RpcError, type RpcContext } from "./shared";
import type { Access } from "../runtime/store-ports";

export type IssuesStores = Access<"screenIssues" | "transaction">
  & Parameters<typeof queueScreenIssueDiagnosis>[0];

export const issuesRouter = defineRouter({
  create: defineMethod({
    auth: "user", summary: "File a movie or TV report, record a local check, and queue non-destructive diagnosis.",
    paramsSchema: createScreenIssueSchema, resultSchema: screenIssueSchema,
    handler(ctx: RpcContext<IssuesStores>, input) {
      const report = ctx.repo.screenIssues.create(ctx.session!.user_id, input, reportId => queueScreenIssueDiagnosis(ctx.repo, reportId));
      if (!report) throw new RpcError(-32000, "A report cannot be attached to that title or episode.", { error: "not_found" });
      return report;
    },
  }),
  listMine: defineMethod({
    auth: "user", readOnly: true, summary: "Read the signed-in user's own movie and TV reports.",
    paramsSchema: listScreenIssuesSchema, resultSchema: screenIssuePageSchema,
    handler(ctx: RpcContext<IssuesStores>, input) { return ctx.repo.screenIssues.listMine(ctx.session!.user_id, input); },
  }),
  inbox: defineMethod({
    auth: "admin", readOnly: true, summary: "Read filed movie and TV reports for manual review. Does not apply fixes.",
    paramsSchema: screenIssueInboxSchema, resultSchema: screenIssueInboxPageSchema,
    handler(ctx: RpcContext<IssuesStores>, input) { return ctx.repo.screenIssues.inbox(input); },
  }),
  diagnose: defineMethod({
    auth: "admin", summary: "Read a saved assessment or get or enqueue its diagnostic job. No recovery is run.",
    paramsSchema: diagnoseScreenIssueSchema, resultSchema: screenIssueDiagnosisRequestResultSchema,
    handler(ctx: RpcContext<IssuesStores>, { reportId }) {
      return ctx.repo.transaction(() => {
        const input = ctx.repo.screenIssues.diagnosisInput(reportId);
        if (!input) throw new RpcError(-32000, "Issue report not found.", { error: "not_found" });
        if (input.saved) return { status: "assessed", assessment: input.saved } as const;
        return { status: "job", jobId: queueScreenIssueDiagnosis(ctx.repo, reportId).id } as const;
      });
    },
  }),
});
