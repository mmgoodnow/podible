import { Hono } from "hono";
import { createHash, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { configDir } from "../config";
import type { ActivityReads } from "../activity-reads";
import type { OperationStore } from "../db/operations";
import type { TransferMetricsRepo } from "../media/transfer-metrics";
import { transferMetricsPrometheus } from "../media/transfer-metrics-prometheus";
import { indexerTrafficPrometheus } from "../media/indexer-traffic";
import { acquisitionLatencyPrometheus, canonicalFinalizationPrometheus, publicationPhasePrometheus } from "../media/acquisition-latency";
import { agentUsagePrometheus } from "../agent-usage";
import { decisionMetricsPrometheus } from "../runtime/decision-metrics";
import { operationMetricsPrometheus } from "../runtime/operation-metrics";
import { getCurrentSession, type HttpEnv } from "./middleware";

async function matchesScrapeToken(authorization: string | undefined, digestPath: string): Promise<boolean> {
  const token = /^Bearer ([a-f0-9]{64})$/i.exec(authorization ?? "")?.[1];
  if (!token) return false;
  const digest = await readFile(digestPath, "utf8").catch(() => "");
  const expected = digest.trim();
  return /^[a-f0-9]{64}$/i.test(expected) &&
    timingSafeEqual(createHash("sha256").update(token).digest(), Buffer.from(expected, "hex"));
}

type MetricReads = Parameters<typeof indexerTrafficPrometheus>[0] & {
  transferMetrics: Pick<TransferMetricsRepo, "scrapeSnapshot" | "publishedCounts">;
  activityReads: Pick<ActivityReads, "decisionCounts">;
  operations: Pick<OperationStore, "queueAgeSeconds">;
};

export function bindMetrics(source: MetricReads) {
  const { transferMetrics, activityReads, operations } = source;
  const counters = (...keys: string[]) => ({
    getJsonState<T>(key: string) {
      if (!keys.includes(key)) throw new Error("Unknown metrics counter");
      return source.getJsonState<T>(key);
    },
  });
  const indexer = counters("indexer-traffic:counters");
  const latency = counters("acquisition-latency:v1");
  const usage = counters("agent-usage:v1", "acquisition-decisions:v1");
  return () => transferMetricsPrometheus(transferMetrics.scrapeSnapshot(), transferMetrics.publishedCounts()) +
    indexerTrafficPrometheus(indexer) + acquisitionLatencyPrometheus(latency) + canonicalFinalizationPrometheus() +
    publicationPhasePrometheus() + agentUsagePrometheus(usage) +
    decisionMetricsPrometheus(activityReads.decisionCounts(Date.now())) +
    operationMetricsPrometheus(operations.queueAgeSeconds());
}

export function createMetricsRoutes(scrape: () => string, digestPath = join(configDir, "metrics-token.sha256")) {
  const app = new Hono<HttpEnv>();
  app.get("/", async c => {
    const session = getCurrentSession(c);
    if (session?.is_admin !== 1 && !await matchesScrapeToken(c.req.header("Authorization"), digestPath)) {
      if (session) return c.text("Forbidden", 403);
      return c.text("Unauthorized", 401, { "WWW-Authenticate": 'Bearer realm="podible"' });
    }
    return c.text(scrape(), 200, {
      "Content-Type": "text/plain; version=0.0.4; charset=utf-8", "Cache-Control": "no-store",
    });
  });
  return app;
}
