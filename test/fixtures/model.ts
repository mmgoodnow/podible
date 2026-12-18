import { Usage, type ModelProvider, type ModelRequest } from "@openai/agents-core";
export function model(replies: unknown[] | ((request: ModelRequest) => unknown)) {
  const calls: ModelRequest[] = [];
  const provider: ModelProvider = { getModel: () => ({
    async getResponse(request) {
      calls.push(request);
      const reply = typeof replies === "function" ? await replies(request) : replies.shift();
      if (!reply) throw new Error("Unexpected reviewer call");
      return { usage: new Usage(), output: [{ type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text: JSON.stringify(reply) }] }] };
    }, async *getStreamedResponse() { throw new Error("No streaming"); },
  }) };
  return { provider, calls };
}
