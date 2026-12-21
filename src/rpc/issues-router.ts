import { createScreenIssueSchema, diagnoseScreenIssueSchema, listScreenIssuesSchema, screenIssueDiagnosisRequestResultSchema,
  screenIssueInboxPageSchema, screenIssueInboxSchema, screenIssuePageSchema, screenIssueSchema } from "../issues/contracts";
import { defineMethod, defineRouter } from "./framework";

export const issuesRouter = defineRouter({
  create: defineMethod({
    auth: "user", summary: "File a movie or TV report, record a local check, and queue non-destructive diagnosis.",
    paramsSchema: createScreenIssueSchema, resultSchema: screenIssueSchema,
  }),
  listMine: defineMethod({
    auth: "user", readOnly: true, summary: "Read the signed-in user's own movie and TV reports.",
    paramsSchema: listScreenIssuesSchema, resultSchema: screenIssuePageSchema,
  }),
  inbox: defineMethod({
    auth: "admin", readOnly: true, summary: "Read filed movie and TV reports for manual review. Does not apply fixes.",
    paramsSchema: screenIssueInboxSchema, resultSchema: screenIssueInboxPageSchema,
  }),
  diagnose: defineMethod({
    auth: "admin", summary: "Read a saved assessment or get or enqueue its diagnostic job. No recovery is run.",
    paramsSchema: diagnoseScreenIssueSchema, resultSchema: screenIssueDiagnosisRequestResultSchema,
  }),
});
