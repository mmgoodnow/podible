import type { AppSettings } from "@podible/application/settings-schema";
import { createScreenIssueAssessor, type Assess } from "../../issues/diagnosis";
import { diagnosisPayload, processScreenIssueDiagnosisJob } from "../../issues/diagnosis-job";
import type { ScreenIssuesRepo } from "../../issues/repo";
import { bind, methods, provider } from "../binding";

type Sources = {
  screenIssues: Pick<ScreenIssuesRepo, "diagnosisInput" | "saveAssessment">;
  readSettings(): AppSettings | null;
};

export function bindings(source: Sources, providers: { assessScreenIssue?: Assess }) {
  return [
    bind("screen_issue_diagnosis", processScreenIssueDiagnosisJob, turn => {
      const { reportId } = diagnosisPayload(turn.job.payload_json);
      const issues = source.screenIssues;
      const { diagnosisInput } = methods(issues, "diagnosisInput");
      const agents = source.readSettings()?.agents;
      const assess = providers.assessScreenIssue ?? (agents?.apiKey.trim()
        ? createScreenIssueAssessor({ apiKey: agents.apiKey, timeoutMs: agents.timeoutMs }) : undefined);
      return {
        dependencies: {
          readInput: () => diagnosisInput(reportId),
          assertActive: turn.active,
          assess: assess && provider(turn, assess),
          // saveAssessment enters the scoped writer transaction itself.
          save: assessment => issues.saveAssessment(reportId, assessment),
        },
        input: undefined,
      };
    }),
  ] as const;
}
