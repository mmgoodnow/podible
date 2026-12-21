import { forStateRead, forStateTransaction } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { Usage, type ModelRequest, type ModelResponse } from "@openai/agents-core";
import { agentUsagePrometheus, estimateAgentUsageUsd, meterAgentProvider, meterWhisperTranscription, recordAgentUsage, withAgentUsageAccounting } from "../../src/agent-usage";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { decideFeedRoutes } from "../../src/media/decisions";
import { defaultSettings } from "@podible/application/settings";

test("current TV routing default stays separate from persisted historical Decisions outcomes", () => {
  using db = new Database(":memory:"); initializeApplication(db);
  const repo = testStores(db);
  const historical = { tv_feed: { accepted: 36, escalated: 537, low_no_match_confidence: 392 } };
  repo.settings.setJsonState("acquisition-decisions:v1", historical);
  withAgentUsageAccounting(forStateTransaction(repo), () => recordAgentUsage("tv-feed", "responses", "gpt-6-luna", 10, { input: 100 }));
  const metrics = agentUsagePrometheus(forStateRead(testStores(db)));
  expect(metrics).toContain('# TYPE podible_agent_feed_routing_default_info gauge\n');
  expect(metrics).toContain('podible_agent_feed_routing_default_info{question="tv_feed",policy="responses_only"} 1\n');
  expect(metrics).not.toContain('policy="decisions_then_responses"');
  expect(metrics).toContain('podible_agent_acquisition_decisions_total{question="tv_feed",outcome="escalated"} 537\n');
  expect(metrics).toContain('podible_agent_feed_decisions_total{question="tv_feed",reason="low_no_match_confidence"} 392\n');
  expect(metrics).toContain('podible_agent_model_calls_total{workflow="tv-feed",api="responses",model="gpt-6-luna"} 1\n');
  expect(metrics).toContain('podible_agent_model_calls_total{workflow="tv-feed",api="decisions",model="gpt-6-luna"} 0\n');
  expect(metrics).toContain("excludes direct Responses. Escalated means fallback, not acquisition failure.");
  expect(repo.settings.getJsonState<typeof historical>("acquisition-decisions:v1")).toEqual(historical);
});

test("records feed escalation causes rather than just the fallback count", async () => {
  using db = new Database(":memory:"); initializeApplication(db);
  const repo = testStores(db);
  const settings = defaultSettings({ agents: { apiKey: "fixture" } });
  const answer = (i: number, choice: string, confidence: number) => ({ name: `release_${i}`, type: "choice", choice, confidence });
  const targets = [{ title: "Fixture show" }], offers = Array.from({ length: 8 }, (_, i) => ({ title: `candidate ${i}` }));
  await withAgentUsageAccounting(forStateTransaction(repo), async () => {
    const route = (transport: Parameters<typeof decideFeedRoutes>[1]) =>
      decideFeedRoutes(settings, transport, { targets, offers }, "tv_feed", "Identify matching shows.");
    expect(await route(async () => Response.json({ model: "gpt-6-luna", answers: [
      answer(0, "t0", 0.9), answer(1, "no_match", 0.98), answer(2, "no_match", 0.9), answer(3, "review", 1),
      { name: "release_4", type: "refusal" }, answer(5, "t4", 0.99), answer(6, "t0", 0.8),
    ] }))).toEqual([0, "no_match", null, null, null, null, null, null]);
    expect(await route(async () => new Response(null, { status: 429 }))).toEqual(offers.map(() => null));
    expect(await route(async () => Response.json({ answers: [] }))).toEqual(offers.map(() => null));
  });
  const metrics = agentUsagePrometheus(forStateRead(repo));
  for (const [reason, count] of Object.entries({ match: 1, no_match: 1, low_match_confidence: 1, low_no_match_confidence: 1,
    review: 1, refusal: 1, invalid_answer: 2, http: 8, invalid_response: 8 }))
    expect(metrics).toContain(`podible_agent_feed_decisions_total{question="tv_feed",reason="${reason}"} ${count}\n`);
  expect(metrics).toContain('podible_agent_acquisition_decisions_total{question="tv_feed",outcome="escalated"} 22\n');
});

test("batch negative gate asks exactly one question and escalates incomplete or ambiguous answers", async () => {
  const settings = defaultSettings({ agents: { apiKey: "fixture" } });
  const evidence = { targets: [{ title: "Fixture" }], offers: [{ title: "Unrelated" }, { title: "Candidate" }] };
  const answer = (choice: string, confidence: number) => ({ name: "batch", type: "choice", choice, confidence });
  const route = (answers: unknown[]) => decideFeedRoutes(settings, async (_url, init) => {
    const request = JSON.parse(String(init.body));
    expect(request.questions.map((q: { name: string }) => q.name)).toEqual(["batch"]);
    return Response.json({ model: "gpt-6-luna", answers });
  }, evidence, "tv_feed", "Choose whether any offer could match.", { batchNegativeOnly: true });
  expect(await route([answer("no_match", 0.98)])).toEqual(["no_match", "no_match"]);
  expect(await route([answer("no_match", 0.94)])).toEqual([null, null]);
  expect(await route([answer("review", 1)])).toEqual([null, null]);
  expect(await route([answer("no_match", 1), answer("review", 1)])).toEqual([null, null]);
  expect(await route([{ ...answer("no_match", 1), name: "release_0" }])).toEqual([null, null]);
});

test("prices Responses and Decisions separately without double-counting cached tokens", () => {
  const usage = { input: 100_000, cached: 20_000, cacheWrite: 10_000, output: 2_000 };
  expect(estimateAgentUsageUsd("gpt-6-luna", "responses", usage)).toBeCloseTo(0.00945, 8);
  expect(estimateAgentUsageUsd("gpt-6-luna", "decisions", usage)).toBeCloseTo(0.00845, 8);
  const long = { input: 300_000, cached: 0, cacheWrite: 0, output: 2_000 };
  expect(estimateAgentUsageUsd("gpt-6-luna", "responses", long)).toBeCloseTo(0.0615, 8);
  expect(estimateAgentUsageUsd("gpt-6-luna", "responses", usage, "priority")).toBeNull();
  expect(estimateAgentUsageUsd("unknown", "responses", usage)).toBeNull();
});

test("prices Whisper by reported processed audio duration and tracks unknown costs separately", async () => {
  using db = new Database(":memory:"); initializeApplication(db);
  const repo = testStores(db);
  const label = '{workflow="transcription",api="audio-transcriptions",model="whisper-1"}';
  expect(agentUsagePrometheus(forStateRead(repo))).toContain(`podible_agent_transcribed_audio_seconds_total${label} 0\n`);
  await withAgentUsageAccounting(forStateTransaction(repo), async () => {
    const result = { duration: 90.5, text: "SECRET_TRANSCRIPT" };
    expect(await meterWhisperTranscription(async () => result)).toBe(result);
    await meterWhisperTranscription(async () => ({ duration: 29.5 }));
    await meterWhisperTranscription(async () => ({ duration: NaN }));
    await expect(meterWhisperTranscription(async () => { throw new Error("SECRET_ERROR"); })).rejects.toThrow("SECRET_ERROR");
    recordAgentUsage("chapter-curation", "responses", "gpt-6-luna", 200, { input: 100 });
    recordAgentUsage("chapter-judge", "responses", "gpt-6-luna", 200, { input: 100 });
  });
  const metrics = agentUsagePrometheus(forStateRead(testStores(db)));
  expect(metrics).toContain(`podible_agent_model_calls_total${label} 4\n`);
  expect(metrics).toContain(`podible_agent_usage_missing_total${label} 2\n`);
  expect(metrics).toContain(`podible_agent_transcribed_audio_seconds_total${label} 120\n`);
  expect(metrics).toContain(`podible_agent_estimated_cost_usd_total${label} 0.012\n`);
  expect(metrics).toContain('podible_agent_model_calls_total{workflow="chapter-curation",api="responses",model="gpt-6-luna"} 1\n');
  expect(metrics).toContain('podible_agent_model_calls_total{workflow="chapter-judge",api="responses",model="gpt-6-luna"} 1\n');
  expect(metrics).not.toContain("SECRET");
});

test("persists each observed model turn, keeps failures separate, and exports no response data", async () => {
  using db = new Database(":memory:"); initializeApplication(db);
  const repo = testStores(db);
  const label = '{workflow="book-selection",api="responses",model="gpt-6-luna"}';
  expect(agentUsagePrometheus(forStateRead(repo))).toContain(`podible_agent_model_calls_total${label} 0\n`);
  let calls = 0;
  const provider = meterAgentProvider({ getModel: () => ({
    async getResponse(): Promise<ModelResponse> {
      if (++calls === 3) throw new Error("SECRET_ERROR");
      return { output: [], responseId: "SECRET_RESPONSE", providerData: { model: "gpt-6-luna-2026-10-06", other: "SECRET_DATA" },
        usage: new Usage({ inputTokens: 100_000, inputTokensDetails: { cached_tokens: 20_000, cache_write_tokens: 10_000 }, outputTokens: 2_000 }) };
    },
    async *getStreamedResponse() { throw new Error("not used"); },
  }) }, "book-selection");
  await withAgentUsageAccounting(forStateTransaction(repo), async () => {
    const model = await provider.getModel("gpt-6-luna");
    const request = {} as ModelRequest;
    expect((await model.getResponse(request)).responseId).toBe("SECRET_RESPONSE");
    await model.getResponse(request);
    await expect(model.getResponse(request)).rejects.toThrow("SECRET_ERROR");
    recordAgentUsage("tv", "responses", "SECRET_MODEL", 50, { input: 100 });
  });
  const metrics = agentUsagePrometheus(forStateRead(testStores(db)));
  expect(metrics).toContain(`podible_agent_model_calls_total${label} 3\n`);
  expect(metrics).toContain(`podible_agent_usage_missing_total${label} 1\n`);
  expect(metrics).toContain(`podible_agent_cached_input_tokens_total${label} 40000\n`);
  const cost = Number(metrics.split("\n").find(line => line.startsWith(`podible_agent_estimated_cost_usd_total${label}`))?.split(" ")[1]);
  expect(cost).toBeCloseTo(0.0189, 8);
  expect(metrics).toContain('podible_agent_usage_unpriced_total{workflow="tv",api="responses",model="unknown"} 1\n');
  expect(metrics).not.toContain("SECRET");
});
