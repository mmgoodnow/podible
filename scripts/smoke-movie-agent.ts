import { evaluateMovie } from "../test/lab/movie-evaluation";
import { defaultSettings } from "@podible/application/settings";
import { TEXT_AGENT_MODEL } from "../src/ai-models";
import { promises as fs } from "node:fs";
if (!process.argv.includes("--live"))
  throw new Error("Pass --live to authorize a real model request");
const key = process.env.OPENAI_API_KEY?.trim();
if (!key) throw new Error("No local OpenAI key configured");
const settings = defaultSettings({
  agents: { apiKey: key, timeoutMs: 60_000 },
});
const start = Date.now();
const result = await evaluateMovie(settings, { title: "The Martian", year: 2015 }, [
  { title: "The Martian 2015 EXTENDED CUT 1080p BluRay English H264 SDR" },
  { title: "The Martian 2015 THEATRICAL 1080p WEB-DL English H264 SDR" },
]);
if (result.index !== 1)
  throw new Error("The movie evaluation did not select the eligible theatrical release");
const report = {
  checkedAt: new Date().toISOString(),
  model: TEXT_AGENT_MODEL,
  elapsedMs: Date.now() - start,
  result,
};
await fs.mkdir("tmp/movies-lab", { recursive: true });
await fs.writeFile(
  "tmp/movies-lab/live-agent-smoke.json",
  JSON.stringify(report, null, 2),
);
console.log(
  JSON.stringify({
    model: TEXT_AGENT_MODEL,
    elapsedMs: report.elapsedMs,
    selectedEligibleRelease: true,
  }),
);
