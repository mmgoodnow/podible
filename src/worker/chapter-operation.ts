import { z } from "zod";
import type { Claim } from "../db/operations";
import { chapterInputs, computeManifestationFingerprint, processChapterAnalysisJob } from "../library/chapter-analysis";
import type { LogSink } from "@podible/application/capabilities";
import type { Repository, Settings } from "../runtime/capabilities";
import { runJobOperation } from "./job-operation";

const cursor = z.object({
  v: z.literal(1), fingerprint: z.string(), ebook: z.string().nullable(),
  transcript: z.string().nullable(), decisions: z.record(z.string(), z.json()),
}).strict();

export async function advanceChapters(ctx: Repository & Settings & LogSink,
  claim: Claim, deps?: Parameters<typeof processChapterAnalysisJob>[2]) {
  if (claim.kind !== "chapter_analysis")
    throw new Error("Invalid chapter operation");
  await runJobOperation(ctx.repo, claim, "chapter-analysis-failed", async (repo, job, active) => {
    const inputs = chapterInputs(repo, job);
    if (!inputs) return { to: "done" };
    const { audio, text } = inputs;
    const fingerprint = await computeManifestationFingerprint(audio.containers);
    const ebook = text ? await computeManifestationFingerprint([text]) : null;
    if (claim.stage === "identify")
      return { to: "ready", stage: "transcribe", state: { v: 1, fingerprint, ebook, transcript: null, decisions: {} } };
    const state = cursor.parse(JSON.parse(claim.state_json ?? "null"));
    if (state.fingerprint !== fingerprint || state.ebook !== ebook ||
        (claim.stage === "curate") !== Boolean(state.transcript)) throw new Error("Chapter inputs changed");
    let ready = false;
    await processChapterAnalysisJob({
      repo, getSettings: ctx.getSettings, onLog: ctx.onLog,
      assertOperationActive: active,
      chapterStage: { fingerprint, ebookAssetId: text?.asset.id ?? null, transcript: state.transcript, ready(path) {
        state.transcript = path;
        ready = true;
      } },
      decisions: {
        get(name) { return Object.hasOwn(state.decisions, name) ? state.decisions[name] : undefined; },
        save(name, result) {
          active();
          state.decisions[name] = z.json().parse(JSON.parse(JSON.stringify(result)));
          repo.operations.checkpoint(claim, state);
        },
      },
    }, job, deps);
    return ready ? { to: "ready", stage: "curate", state } : { to: "done" };
  });
}
