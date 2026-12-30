import { Agent, OpenAIProvider, Runner } from "@openai/agents";
import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import type { z } from "zod";
import { TEXT_AGENT_MODEL } from "../../src/ai-models";
import { meterAgentProvider } from "../../src/agent-usage";

const limits = {
  movie: { turns: 8, timeout: 1000, missing: "An API key is required for live movie evaluation" },
  tv: { turns: 32, timeout: 120_000, missing: "An API key is required for live TV evaluation" },
};

export function runVideoEvaluation(settings: AppSettings, modelProvider: ModelProvider | undefined,
  workflow: keyof typeof limits, prefix?: string) {
  const {turns, timeout, missing} = limits[workflow];
  return async function run<T extends z.ZodObject>(name: string, outputType: T, instructions: string, input: unknown,
    tools: ConstructorParameters<typeof Agent>[0]["tools"] = []): Promise<z.output<T>> {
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
      const result = await runner.run(agent, JSON.stringify(input), {
        maxTurns: turns, signal,
        ...(tools.length && {toolExecution: {maxFunctionToolConcurrency: 1}}),
      });
      return outputType.parse(result.finalOutput);
    } finally { await provider?.close().catch(() => {}); }
  };
}
