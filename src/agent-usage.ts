import { AsyncLocalStorage } from "node:async_hooks";
import type { ModelProvider, ModelResponse } from "@openai/agents-core";
import { feedRoutingDefaults, TEXT_AGENT_MODEL } from "./ai-models";

const key = "agent-usage:v1";
const decisionsKey = "acquisition-decisions:v1";
const decisionQuestions = ["book_release", "book_import", "book_feed", "movie_release", "movie_import", "movie_feed", "tv_release", "tv_import", "tv_feed"] as const;
type DecisionQuestion = typeof decisionQuestions[number];
type DecisionOutcome = "accepted" | "escalated";
const feedDecisionReasons = ["match", "no_match", "low_match_confidence", "low_no_match_confidence", "review", "refusal", "invalid_answer",
  "invalid_response", "timeout", "transport", "http", "invalid_configuration", "input_budget"] as const;
export type FeedDecisionReason = typeof feedDecisionReasons[number];
const feedQuestions = ["book_feed", "movie_feed", "tv_feed"] as const;
type DecisionTotals = Partial<Record<DecisionQuestion, Partial<Record<DecisionOutcome | FeedDecisionReason, number>>>>;
type UsageAccounting = {
  transaction(action: () => void): void;
  getJsonState<T>(name: string): T | null;
  setJsonState(name: string, value: unknown): void;
};

const scope = new AsyncLocalStorage<{
  decisions(update: (totals: DecisionTotals) => void): void;
  usage(update: (totals: State) => void): void;
}>();
const workflows = ["book-selection", "book-import", "book-feed", "book-upgrade", "chapter-curation", "chapter-judge",
  "movie", "tv", "tv-feed", "tv-episode-mapping", "indexer-query", "transcription"] as const;
type Workflow = typeof workflows[number];
type TextApi = "responses" | "decisions";
type Api = TextApi | "audio-transcriptions";
export const WHISPER_TRANSCRIPTION_MODEL = "whisper-1";
type TokenUsage = { input: number; cached: number; cacheWrite: number; output: number };
type Totals = TokenUsage & { calls: number; missing: number; unpriced: number; usd: number; seconds: number; audioSeconds?: number };
type State = Partial<Record<`${Workflow}:${Api}:${string}`, Totals>>;
const count = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 0;
const empty = (): Totals => ({ calls: 0, missing: 0, unpriced: 0, input: 0, output: 0, cached: 0, cacheWrite: 0, usd: 0, seconds: 0 });

export function withAgentUsageAccounting<T>(repo: UsageAccounting, work: () => T): T {
  function record<S extends object>(name: string, update: (totals: S) => void) {
    repo.transaction(() => {
      const totals = repo.getJsonState<S>(name) ?? {} as S;
      update(totals);
      repo.setJsonState(name, totals);
    });
  }
  return scope.run({
    decisions: update => record(decisionsKey, update),
    usage: update => record(key, update),
  }, work);
}

export function recordAcquisitionDecision(question: DecisionQuestion, outcome: DecisionOutcome): void {
  recordDecisionCounts(question, { [outcome]: 1 });
}

export function recordFeedDecisions(question: typeof feedQuestions[number], reasons: readonly FeedDecisionReason[]): void {
  const counts: Partial<Record<DecisionOutcome | FeedDecisionReason, number>> = {};
  for (const reason of reasons) {
    counts[reason] = (counts[reason] ?? 0) + 1;
    const outcome = reason === "match" || reason === "no_match" ? "accepted" : "escalated";
    counts[outcome] = (counts[outcome] ?? 0) + 1;
  }
  recordDecisionCounts(question, counts);
}

function recordDecisionCounts(question: DecisionQuestion, counts: Partial<Record<DecisionOutcome | FeedDecisionReason, number>>): void {
  try {
    scope.getStore()?.decisions(totals => {
      const row = totals[question] ??= {};
      for (const event of [...feedDecisionReasons, "accepted", "escalated"] as const) {
        if (counts[event]) row[event] = count(row[event]) + counts[event];
      }
    });
  } catch { /* A metric must not change acquisition behavior. */ }
}

/** Standard global text rates; this is an estimate, not a billing API. */
export function estimateAgentUsageUsd(model: string, api: TextApi, usage: TokenUsage, tier?: string): number | null {
  if (model !== "gpt-6-luna" || (tier && tier !== "default" && tier !== "auto")) return null;
  const long = usage.input > 272_000;
  const inputCost = (usage.input - usage.cached - usage.cacheWrite) * 0.10 + usage.cached * 0.01 + usage.cacheWrite * 0.125;
  const outputCost = api === "decisions" ? 0 : usage.output * 0.50;
  return ((long ? 2 : 1) * inputCost + (long ? 1.5 : 1) * outputCost) / 1_000_000;
}

export function recordAgentUsage(workflow: Workflow, api: TextApi, model: string | undefined, elapsedMs: number,
  raw?: Partial<TokenUsage>, tier?: string): void {
  const label = model === TEXT_AGENT_MODEL || model?.startsWith(`${TEXT_AGENT_MODEL}-`) ? TEXT_AGENT_MODEL : "unknown";
  const input = count(raw?.input), output = count(raw?.output);
  const cached = Math.min(input, count(raw?.cached)), cacheWrite = Math.min(input - cached, count(raw?.cacheWrite));
  const usage = { input, output, cached, cacheWrite };
  const available = input + output > 0;
  recordUsage(workflow, api, label, elapsedMs, available, available ? estimateAgentUsageUsd(label, api, usage, tier) : null, usage);
}

function recordUsage(workflow: Workflow, api: Api, label: string, elapsedMs: number, available: boolean,
  cost: number | null, tokens?: TokenUsage, audioSeconds?: number): void {
  try {
    scope.getStore()?.usage(state => {
      const total = state[`${workflow}:${api}:${label}`] ??= empty();
      total.calls++;
      total.missing += Number(!available);
      total.unpriced += Number(available && cost === null);
      if (tokens) {
        total.input += tokens.input; total.output += tokens.output;
        total.cached += tokens.cached; total.cacheWrite += tokens.cacheWrite;
      }
      if (audioSeconds !== undefined) total.audioSeconds = (total.audioSeconds ?? 0) + audioSeconds;
      total.usd += cost ?? 0;
      total.seconds += Number.isFinite(elapsedMs) ? Math.max(0, elapsedMs) / 1000 : 0;
    });
  } catch {
    // A metering failure must never cause a paid call to be retried.
    console.warn("[agent-usage] Could not save usage metrics");
  }
}

/** Use the duration Whisper actually processed, not restored audiobook timestamps. */
export async function meterWhisperTranscription<T extends { duration?: number }>(call: () => Promise<T>): Promise<T> {
  const started = performance.now();
  let response: T | undefined;
  try { return response = await call(); }
  finally {
    const duration = response?.duration;
    const seconds = typeof duration === "number" && Number.isFinite(duration) && duration > 0 ? duration : undefined;
    // https://developers.openai.com/api/docs/models/whisper-1
    const cost = seconds === undefined ? null : seconds / 60 * 0.006;
    recordUsage("transcription", "audio-transcriptions", WHISPER_TRANSCRIPTION_MODEL, performance.now() - started,
      seconds !== undefined, cost, undefined, seconds);
  }
}

function observeResponse(workflow: Workflow, model: string | undefined, started: number, response?: ModelResponse) {
  const detail = response?.usage.inputTokensDetails;
  const sum = (field: string) => detail?.reduce((total, entry) => total + count(entry[field]), 0);
  const data = response?.providerData;
  recordAgentUsage(workflow, "responses", typeof data?.model === "string" ? data.model : model, performance.now() - started, {
    input: response?.usage.inputTokens, output: response?.usage.outputTokens,
    cached: sum("cached_tokens"), cacheWrite: sum("cache_write_tokens") ?? 0,
  }, typeof data?.service_tier === "string" ? data.service_tier : undefined);
}

/** Instrument the existing non-streaming SDK calls, including every tool-loop turn. */
export function meterAgentProvider(provider: ModelProvider, workflow: Workflow): ModelProvider {
  return { async getModel(name) {
    const model = await provider.getModel(name);
    return {
      async getResponse(request) {
        const started = performance.now();
        let response: ModelResponse | undefined;
        try { return response = await model.getResponse(request); }
        finally { observeResponse(workflow, name, started, response); }
      },
      getStreamedResponse: model.getStreamedResponse.bind(model),
      ...(model.getRetryAdvice ? { getRetryAdvice: model.getRetryAdvice.bind(model) } : {}),
    };
  } };
}

export function agentUsagePrometheus(repo: Pick<UsageAccounting, "getJsonState">): string {
  const state = repo.getJsonState<State>(key) ?? {};
  // Give Prometheus a zero baseline for each wired API before the first paid call.
  for (const workflow of workflows) {
    if (workflow === "transcription") continue;
    state[`${workflow}:responses:${TEXT_AGENT_MODEL}`] ??= empty();
    state[`${workflow}:responses:unknown`] ??= empty();
  }
  for (const workflow of ["book-selection", "book-import", "book-feed", "movie", "tv", "tv-feed"] as const)
    state[`${workflow}:decisions:${TEXT_AGENT_MODEL}`] ??= empty();
  const transcription = state[`transcription:audio-transcriptions:${WHISPER_TRANSCRIPTION_MODEL}`] ??= empty();
  transcription.audioSeconds ??= 0;
  const rows = Object.entries(state).flatMap(([id, total]) => {
    const [workflow, api, model] = id.split(":");
    if (!total || !workflows.some(value => value === workflow)) return [];
    const allowed = workflow === "transcription" ? api === "audio-transcriptions" && model === WHISPER_TRANSCRIPTION_MODEL
      : (api === "responses" || api === "decisions") && (model === TEXT_AGENT_MODEL || model === "unknown");
    if (!allowed) return [];
    return [{ total, labels: `workflow="${workflow}",api="${api}",model="${model}"` }];
  });
  const metrics: [string, keyof Totals, string][] = [
    ["model_calls_total", "calls", "Observed model SDK calls, including tool-loop turns and errors."],
    ["usage_missing_total", "missing", "Observed model calls with no reported usage."],
    ["usage_unpriced_total", "unpriced", "Calls with usage but no applicable price."],
    ["input_tokens_total", "input", "Observed input tokens, including cached input."],
    ["cached_input_tokens_total", "cached", "Observed cached input tokens."],
    ["cache_write_tokens_total", "cacheWrite", "Observed cache write input tokens."],
    ["output_tokens_total", "output", "Observed output tokens, including reasoning tokens."],
    ["transcribed_audio_seconds_total", "audioSeconds", "Reported input duration in seconds for successful transcription calls."],
    ["estimated_cost_usd_total", "usd", "Estimated standard model usage cost, not provider billing."],
    ["model_call_seconds_total", "seconds", "Total model call wall time, excluding agent tools between calls."],
  ];
  const decisions = repo.getJsonState<DecisionTotals>(decisionsKey) ?? {};
  const decisionMetric = "podible_agent_acquisition_decisions_total";
  const outcomeSamples = decisionQuestions.flatMap(question => (["accepted", "escalated"] as const).map(outcome =>
    `${decisionMetric}{question="${question}",outcome="${outcome}"} ${count(decisions[question]?.[outcome])}\n`));
  const feedMetric = "podible_agent_feed_decisions_total";
  const feedSamples = feedQuestions.flatMap(question => feedDecisionReasons.map(reason =>
    `${feedMetric}{question="${question}",reason="${reason}"} ${count(decisions[question]?.[reason])}\n`));
  const policyMetric = "podible_agent_feed_routing_default_info";
  const policySamples = Object.entries(feedRoutingDefaults).map(([question, { responsesOnly }]) =>
    `${policyMetric}{question="${question}",policy="${responsesOnly ? "responses_only" : "decisions_then_responses"}"} 1\n`);
  return metrics.map(([suffix, field, help]) => {
    const name = `podible_agent_${suffix}`;
    const samples = rows.flatMap(({ total, labels }) => {
      const value = total[field];
      return value !== undefined && Number.isFinite(value) && value >= 0 ? [`${name}{${labels}} ${value}\n`] : [];
    });
    return `# HELP ${name} ${help}\n# TYPE ${name} counter\n${samples.join("")}`;
  }).join("") + `# HELP ${decisionMetric} Persisted cumulative Decisions-only outcomes, including historical policies; excludes direct Responses. Escalated means fallback, not acquisition failure.\n# TYPE ${decisionMetric} counter\n${outcomeSamples.join("")}` +
    `# HELP ${feedMetric} Persisted cumulative per-offer Decisions results and fallback reasons, including historical policies; excludes direct Responses.\n# TYPE ${feedMetric} counter\n${feedSamples.join("")}` +
    `# HELP ${policyMetric} Default feed routing policy in this build, not observed traffic or success. Explicit replay overrides are excluded.\n# TYPE ${policyMetric} gauge\n${policySamples.join("")}`;
}
