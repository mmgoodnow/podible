import { z } from "zod";

export const DECISIONS_MODEL = "gpt-6-luna";
const endpoint = "https://api.openai.com/v1/decisions";

export type DecisionsTransport = (url: string, init: RequestInit) => Promise<Response>;
export type DecisionClient = {
  apiKey: string;
  fetch: DecisionsTransport;
  timeoutMs: number;
};
export type DecisionRequestError =
  | { kind: "error"; reason: "invalid_configuration" | "timeout" | "transport" | "invalid_response" }
  | { kind: "error"; reason: "http"; status: number };

const tokenCount = z.number().int().nonnegative();
const usageSchema = z.object({
  input_tokens: tokenCount,
  output_tokens: tokenCount,
  input_tokens_details: z.object({ cached_tokens: tokenCount, cache_write_tokens: tokenCount }),
}).refine(value => value.input_tokens_details.cached_tokens + value.input_tokens_details.cache_write_tokens <= value.input_tokens);
export function decisionUsage(raw: unknown) {
  const tokens = usageSchema.safeParse(raw);
  if (!tokens.success) return;
  const { input_tokens, output_tokens, input_tokens_details } = tokens.data;
  return { input: input_tokens, output: output_tokens,
    cached: input_tokens_details.cached_tokens, cacheWrite: input_tokens_details.cache_write_tokens };
}

async function boundedJson(response: Response, signal: AbortSignal, maxBytes: number): Promise<unknown> {
  if (!response.body) throw new Error("Missing Decisions body");
  const reader = response.body.getReader(), decoder = new TextDecoder("utf-8", { fatal: true });
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal.addEventListener("abort", cancel, { once: true });
  let size = 0, text = "";
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) return JSON.parse(text + decoder.decode());
      size += value.byteLength;
      if (size > maxBytes) {
        cancel();
        throw new Error("Oversized Decisions body");
      }
      text += decoder.decode(value, { stream: true });
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
}

type RequestResult = { ok: true; raw: unknown } | { ok: false; error: DecisionRequestError };
export async function requestDecisions(body: string, options: DecisionClient,
  maxBytes: number): Promise<RequestResult> {
  const key = options.apiKey.trim(), timeoutMs = options.timeoutMs;
  if (!/^[\x21-\x7e]+$/.test(key) || !Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 2_147_483_647)
    return { ok: false, error: { kind: "error", reason: "invalid_configuration" } };
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<RequestResult>(resolve => {
    timer = setTimeout(() => {
      resolve({ ok: false, error: { kind: "error", reason: "timeout" } });
      controller.abort();
    }, timeoutMs);
  });
  const request = async (): Promise<RequestResult> => {
    let response: Response;
    try {
      response = await options.fetch(endpoint, {
        method: "POST", redirect: "error", signal: controller.signal,
        headers: { Authorization: `Bearer ${key}`, "Content-Type": "application/json" }, body,
      });
    } catch {
      return { ok: false, error: { kind: "error", reason: "transport" } };
    }
    if (controller.signal.aborted || !response.ok) {
      // Discard late responses and never read provider error bodies.
      void response.body?.cancel().catch(() => {});
      if (controller.signal.aborted) return { ok: false, error: { kind: "error", reason: "timeout" } };
      return { ok: false, error: { kind: "error", reason: "http", status: response.status } };
    }
    try {
      return { ok: true, raw: await boundedJson(response, controller.signal, maxBytes) };
    } catch {
      return { ok: false, error: { kind: "error", reason: "invalid_response" } };
    }
  };
  try {
    return await Promise.race([timeout, request()]);
  } finally {
    clearTimeout(timer);
  }
}
