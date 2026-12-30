import { createScreenIssueSchema, diagnoseScreenIssueSchema, listScreenIssuesSchema, screenIssueDiagnosisRequestResultSchema,
  screenIssueInboxPageSchema, screenIssueInboxSchema, screenIssuePageSchema, screenIssueSchema } from "../issues/contracts";
import { defineMethod, defineRouter, adminMutation, adminQuery, userMutation, userQuery } from "./framework";

export const issuesRouter = defineRouter({
  create: defineMethod(userMutation, "Report a movie or TV issue. A wrong-content report on your requested copy can start a replacement.",
    createScreenIssueSchema, screenIssueSchema),
  listMine: defineMethod(userQuery, "Read the signed-in user's own movie and TV reports.",
    listScreenIssuesSchema, screenIssuePageSchema),
  inbox: defineMethod(adminQuery, "Read filed movie and TV reports for manual review. Does not apply fixes.",
    screenIssueInboxSchema, screenIssueInboxPageSchema),
  diagnose: defineMethod(adminMutation, "Read a saved assessment or get or enqueue its diagnostic job. No recovery is run.",
    diagnoseScreenIssueSchema, screenIssueDiagnosisRequestResultSchema),
});
