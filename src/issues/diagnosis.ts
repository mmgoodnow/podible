import OpenAI, { type ClientOptions } from "openai";
import { zodTextFormat } from "openai/helpers/zod";
import { TEXT_AGENT_MODEL } from "../ai-models";
import type { AppSettings } from "@podible/application/settings-schema";
import { currentEffects, effectCheckpoint } from "../runtime/execution-effects";
import { screenIssueAssessmentSchema, screenIssueCheckForFocus, screenIssueDecisionSchema, screenIssueEvidenceSchema,
  type ScreenIssueAssessment, type ScreenIssueEvidence } from "./contracts";

export type Assess = (evidence: ScreenIssueEvidence) => Promise<unknown>;
export type Diagnosis = {
  readInput(): { saved: ScreenIssueAssessment } | { evidence: ScreenIssueEvidence; checkedAt: string } | null;
  assess?: Assess;
  save(assessment: ScreenIssueAssessment): ScreenIssueAssessment | null;
  assertActive(): void;
};
type DiagnosisResult = { status: "assessed"; assessment: ScreenIssueAssessment } | { status: "unavailable" | "failed" };

const instructions = `Choose a focus from currentFinding; use filedFinding for context if it changed. These are publication records, not live Plex/file checks. A show record covers at least one episode, not necessarily the whole show. Historical loss or absent records don't prove current loss. Don't claim a verified cause or repair.
content-loss-recorded -> recorded-content-loss; no-publication-recorded -> publication-gap.
If publication is recorded: missing/playback -> library-availability-unverified if links need checking, playback-unverified if reproduction in Plex is needed; audio-subtitles -> tracks-unverified; wrong-content -> identity-unverified.
Use inconclusive if evidence is insufficient. Return focus only, no commands or repairs.`;

export function createScreenIssueAssessor(
  settings: Pick<AppSettings["agents"], "apiKey" | "timeoutMs">, fetcher?: ClientOptions["fetch"],
): Assess {
  const timeout = Math.min(15_000, Math.max(1000, settings.timeoutMs));
  return async evidence => {
    const input = JSON.stringify(screenIssueEvidenceSchema.parse(evidence));
    const client = new OpenAI({ apiKey: settings.apiKey, timeout, maxRetries: 0, logLevel: "off", fetch: fetcher });
    const result = await client.responses.parse({
      model: TEXT_AGENT_MODEL, instructions, input, tools: [], tool_choice: "none", store: false, max_output_tokens: 512,
      text: { format: zodTextFormat(screenIssueDecisionSchema, "screen_issue_focus") },
    }, { signal: currentEffects()?.signal });
    return result.status === "completed" ? result.output_parsed : null;
  };
}

export async function diagnoseScreenIssue({ readInput, assess, save, assertActive }: Diagnosis): Promise<DiagnosisResult | null> {
  assertActive();
  const input = readInput();
  if (!input) return null;
  if ("saved" in input) return { status: "assessed", assessment: input.saved };
  if (!assess) return { status: "unavailable" };

  let assessment;
  try {
    const decision = screenIssueDecisionSchema.parse(await assess(input.evidence));
    assessment = screenIssueAssessmentSchema.parse({ ...decision, suggestedCheck: screenIssueCheckForFocus[decision.focus],
      evidence: input.evidence, checkedAt: input.checkedAt });
  } catch {
    effectCheckpoint();
    // Provider errors and rejected output can contain private request details.
    return { status: "failed" };
  }
  assertActive();
  const saved = save(assessment);
  return saved ? { status: "assessed", assessment: saved } : null;
}
