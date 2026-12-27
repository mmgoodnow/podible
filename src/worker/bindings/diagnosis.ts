import type { Database } from "bun:sqlite";
import { settings } from "../../runtime/persistence/accounts";
import { screenIssues } from "../../runtime/persistence/video";
import { createScreenIssueAssessor, type Assess } from "../../issues/diagnosis";
import { diagnosisPayload, processScreenIssueDiagnosisJob } from "../../issues/diagnosis-job";
import { bind, provider } from "../binding";

export function bindings(db: Database, providers: { assessScreenIssue?: Assess }) {
  return [
    bind("screen_issue_diagnosis", processScreenIssueDiagnosisJob, (turn, repository) => {
      const { reportId } = diagnosisPayload(turn.input_json);
      const guard = repository.writeFence(db);
      const issues = screenIssues(db, guard);
      const agents = settings(db, guard).readSettings()?.agents;
      const assess = providers.assessScreenIssue ?? (agents?.apiKey.trim()
        ? createScreenIssueAssessor({ apiKey: agents.apiKey, timeoutMs: agents.timeoutMs }) : undefined);
      return {
        dependencies: {
          readInput: () => issues.diagnosisInput(reportId),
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
