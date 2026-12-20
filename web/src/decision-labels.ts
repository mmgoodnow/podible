import type { DecisionSummary as Decision } from "@podible/application/decision-summary";

export const rejectionLabels: Record<NonNullable<Decision["reason"]>, string> = {
  blocked: "Release blocked",
  oversize: "Release exceeded the size limit",
  capacity: "Not enough disk space",
  coverage: "Release did not cover the full request",
  unsupported: "Release did not meet the requirements",
  reuse: "Could not reuse an existing download",
  stalled: "Download stalled",
  "invalid-files": "Files failed validation",
  "missing-transfer": "Download no longer in the torrent client",
  "wrong-file": "File did not match the request",
  "not-improved": "No improvement over the current copy",
};
