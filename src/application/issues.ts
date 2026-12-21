import type { CreateScreenIssue, ListScreenIssues, ScreenIssue, ScreenIssueAssessment,
  ScreenIssueInboxPage, ScreenIssuePage } from "../issues/contracts";
import { ApplicationError } from "./error";

export function createIssue(d: { fileAndQueueDiagnosis(input: CreateScreenIssue): ScreenIssue | null }, input: CreateScreenIssue) {
  const report = d.fileAndQueueDiagnosis(input);
  if (!report) throw new ApplicationError(-32000, "A report cannot be attached to that title or episode.", { error: "not_found" });
  return report;
}

export function listMyIssues(d: { listMine(input: ListScreenIssues): ScreenIssuePage }, input: ListScreenIssues) {
  return d.listMine(input);
}

type Inbox = Omit<ListScreenIssues, "title">;
export function issueInbox(d: { inbox(input: Inbox): ScreenIssueInboxPage }, input: Inbox) {
  return d.inbox(input);
}

type Diagnosis = { status: "assessed"; assessment: ScreenIssueAssessment } | { status: "job"; jobId: number };
export function diagnoseIssue(d: {
  transaction(run: () => Diagnosis): Diagnosis;
  assessment(): { saved: ScreenIssueAssessment | null } | null;
  enqueueDiagnosis(): number;
}) {
  return d.transaction(() => {
    const report = d.assessment();
    if (!report) throw new ApplicationError(-32000, "Issue report not found.", { error: "not_found" });
    if (report.saved) return { status: "assessed", assessment: report.saved };
    return { status: "job", jobId: d.enqueueDiagnosis() };
  });
}
