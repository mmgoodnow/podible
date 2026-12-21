import { createScreenIssueSchema, diagnoseScreenIssueSchema, listScreenIssuesSchema, screenIssueDiagnosisRequestResultSchema,
  screenIssueInboxPageSchema, screenIssueInboxSchema, screenIssuePageSchema, screenIssueSchema } from "../issues/contracts";
import { defineMethod, defineRouter, adminMutation, adminQuery, userMutation, userQuery } from "./framework";

export const issuesRouter = defineRouter({
  create: defineMethod(userMutation, "File a movie or TV report, record a local check, and queue non-destructive diagnosis.",
    createScreenIssueSchema, screenIssueSchema),
  listMine: defineMethod(userQuery, "Read the signed-in user's own movie and TV reports.",
    listScreenIssuesSchema, screenIssuePageSchema),
  inbox: defineMethod(adminQuery, "Read filed movie and TV reports for manual review. Does not apply fixes.",
    screenIssueInboxSchema, screenIssueInboxPageSchema),
  diagnose: defineMethod(adminMutation, "Read a saved assessment or get or enqueue its diagnostic job. No recovery is run.",
    diagnoseScreenIssueSchema, screenIssueDiagnosisRequestResultSchema),
});
