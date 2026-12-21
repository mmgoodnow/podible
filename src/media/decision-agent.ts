import { Agent, OpenAIProvider, Runner } from "@openai/agents";
import type { AgentInputItem, ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import type { z } from "zod";
import { TEXT_AGENT_MODEL } from "../ai-models";
import { meterAgentProvider } from "../agent-usage";

const limits = {
  movie: { turns: 8, timeout: 1000, missing: "Configure the existing agents API key to enable movie semantic review" },
  tv: { turns: 32, timeout: 120_000, missing: "Configure the existing agent API key for TV review" },
  "book-feed": { turns: 4, timeout: 1000, missing: "Configure the existing agents API key to enable book RSS matching" },
  "tv-feed": { turns: 4, timeout: 60_000, missing: "TV RSS semantic matcher is not configured" },
};

export function decisionAgent(settings: AppSettings, modelProvider: ModelProvider | undefined,
  workflow: keyof typeof limits, prefix?: string) {
  const {turns, timeout, missing} = limits[workflow];
  return async function run<T extends z.ZodObject>(name: string, outputType: T, instructions: string, input: unknown,
    tools: ConstructorParameters<typeof Agent>[0]["tools"] = [],
    validate?: (output: z.output<T>) => string | null): Promise<z.output<T>> {
    if (!modelProvider && !settings.agents.apiKey.trim()) throw new Error(missing);
    const provider = modelProvider ? null : new OpenAIProvider({ apiKey: settings.agents.apiKey, useResponses: true });
    try {
      const runner = new Runner({
        modelProvider: modelProvider ?? meterAgentProvider(provider!, workflow),
        tracingDisabled: true, traceIncludeSensitiveData: false,
      });
      const agent = new Agent({
        name, model: TEXT_AGENT_MODEL, outputType, tools,
        instructions: prefix ? prefix + "\n" + instructions : instructions,
      });
      const signal = AbortSignal.timeout(Math.max(timeout, settings.agents.timeoutMs));
      let history: string | AgentInputItem[] = JSON.stringify(input);
      for (let correction = 0; ; correction++) {
        const result: { finalOutput?: unknown; history: AgentInputItem[] } = await runner.run(agent, history, {
          maxTurns: turns, signal,
          ...(tools.length && {toolExecution: {maxFunctionToolConcurrency: 1}}),
        });
        const output = outputType.parse(result.finalOutput);
        const error = validate?.(output);
        if (!error) return output;
        if (correction >= 2) throw new Error(error);
        // Preserve inspected evidence and stable candidate indexes while the agent corrects its choice.
        history = [...result.history, { role: "user", content: `Selection rejected: ${error}. Use the tools to choose an eligible primary release, or return index:null if none is suitable. Previously inspected evidence remains valid.` }];
      }
    } finally { await provider?.close().catch(() => {}); }
  };
}
