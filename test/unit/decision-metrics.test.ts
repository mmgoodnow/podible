import { expect, test } from "bun:test";
import { rejectionReasons } from "@podible/engine/acquisition";
import { decisionMetricsPrometheus } from "../../src/runtime/decision-metrics";

const name = "podible_acquisition_decisions_24h";

test("unavailable decision history is absent, observed empty history reports zeros", () => {
  expect(decisionMetricsPrometheus(null)).toBe("");
  const text = decisionMetricsPrometheus([]);
  expect(text).toContain(`# TYPE ${name} gauge\n`);
  const samples = text.split("\n").filter(line => line.startsWith(name));
  expect(samples).toHaveLength(1 + 2 * rejectionReasons.length);
  expect(samples).toContain(`${name}{outcome="selected",reason="none"} 0`);
  for (const outcome of ["next", "stop"]) {
    for (const reason of rejectionReasons)
      expect(samples).toContain(`${name}{outcome="${outcome}",reason="${reason}"} 0`);
  }
});

test("decision counts are grouped by outcome and reason for this scrape only", () => {
  const text = decisionMetricsPrometheus([
    { outcome: "selected", reason: null, count: 7 },
    { outcome: "next", reason: "blocked", count: 2 },
    { outcome: "next", reason: "blocked", count: 1 },
    { outcome: "stop", reason: "blocked", count: 4 },
  ]);
  expect(text).toContain(`${name}{outcome="selected",reason="none"} 7\n`);
  expect(text).toContain(`${name}{outcome="next",reason="blocked"} 3\n`);
  expect(text).toContain(`${name}{outcome="stop",reason="blocked"} 4\n`);
  expect(text).toContain(`${name}{outcome="next",reason="wrong-file"} 0\n`);
  expect(decisionMetricsPrometheus([])).toContain(`${name}{outcome="selected",reason="none"} 0\n`);
});

test("malformed history cannot add labels, inject samples or populate invalid buckets", () => {
  const injected = 'blocked"} 1\nother_metric{job="private';
  const rows = [
    { outcome: injected, reason: null, count: 1 },
    { outcome: "next", reason: injected, count: 2 },
    { outcome: "selected", reason: "blocked", count: 3 },
    { outcome: "stop", reason: null, count: 4 },
    { outcome: "selected", reason: null, count: injected },
    { outcome: "stop", reason: "blocked", count: -1 },
  ];
  expect(decisionMetricsPrometheus(rows as Parameters<typeof decisionMetricsPrometheus>[0]))
    .toBe(decisionMetricsPrometheus([]));
});
