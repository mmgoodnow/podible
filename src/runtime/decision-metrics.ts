import { rejectionReasons, type RejectionReason } from "@podible/engine/acquisition";

import type { DecisionCount } from "@podible/application/decision-summary";

export function decisionMetricsPrometheus(rows: readonly DecisionCount[] | null): string {
  if (rows === null) return "";
  const name = "podible_acquisition_decisions_24h";
  const lines = [
    `# HELP ${name} Recorded acquisition candidate decisions in the last 24 hours.`,
    `# TYPE ${name} gauge`,
  ];

  // Enumerate the vocabulary, never labels from stored history.
  const sample = (outcome: DecisionCount["outcome"], reason: RejectionReason | null) => {
    let count = 0;
    for (const row of rows) {
      if (row.outcome === outcome && row.reason === reason && Number.isSafeInteger(row.count) && row.count >= 0)
        count += row.count;
    }
    lines.push(`${name}{outcome="${outcome}",reason="${reason ?? "none"}"} ${count}`);
  };
  sample("selected", null);
  for (const outcome of ["next", "stop"] as const)
    for (const reason of rejectionReasons) sample(outcome, reason);
  return lines.join("\n") + "\n";
}
