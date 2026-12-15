import type { TvInspectionStore } from "./inspection";
import { restoreDownload } from "../worker/attach-download";
import { acquire, type Evidence, type Recovery } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import { type WorkerContext } from "../worker/context";
import { configuredTvServices, type TvServices } from "./runtime";
import { completeTvSource, tvSourceFiles } from "./source-reuse";

import { prepareTv } from "./acquisition-input";
import { publication } from "./acquisition-publication";
import { search } from "./acquisition-search";
import { transfer } from "./acquisition-transfer";
import { importStages } from "./acquisition-import";

export { queueTvAcquisition, queueTvSeasons, tvAcquisitionBatch } from "./acquisition-input";

export async function acquireTv(ctx: WorkerContext, job: JobRow, services: TvServices = ctx.tvServices ?? configuredTvServices(ctx.getSettings(), ctx.modelProvider, ctx.repo),
  inspections?: TvInspectionStore): Promise<"done"> {
  const run = await prepareTv(ctx, job, services, inspections);
  if (!run) return "done";
  if (run.snapshot.consumedSources) run.emit("sources-consumed", "retained", `Skipped ${run.snapshot.consumedSources} verified source(s): no unused playable members for missing requested episodes`);
  const { acquisition, repo, settings, resumeInspection, pending, adding, active, episodes, history } = run;
  const choices = search(run);
  const { publish, resume } = publication(run, choices.readRanking);
  const { attempts, select, exhausted } = choices;
  const { layout, attach, download } = transfer(run, choices);
  const { inspect, claim, checkBinding } = importStages(run);

  const stages = {
    items: episodes.map(episode => ({ media: "tv" as const, id: episode.id })), assertActive: active,
    download, inspect: (input: Evidence<typeof download>) =>
      inspect(input,input.prefix === resumeInspection?.prefix ? resumeInspection : undefined),
    claim, publish: (version: Awaited<ReturnType<typeof claim>>) =>
      publish(version.prefix, version.versionId, version.ref),
  };
  function resumePlan(attempt: number) {
    if (attempt === 3) {
      // The final scoped search was appended only after the initial attempts failed.
      attempts.splice(0, attempts.length, { source: null, skipFileIndexes: [], attempt, prefix: "tv:attempt:3" });
    }
    return attempts.find(p => p.prefix === `tv:attempt:${attempt}`);
  }
  type Saved = Recovery<typeof attempts[number],Parameters<typeof attach>[0],Parameters<typeof download>[0],Evidence<typeof download>>;
  async function restore(): Promise<Saved | undefined> {
    if (resumeInspection) {
      checkBinding(resumeInspection);
      const { source, attempt, prefix, skipFileIndexes, reusable } = resumeInspection;
      if (prefix !== `tv:${reusable ? "reuse" : "attempt"}:${attempt}`) throw new Error("Invalid TV inspection position");
      const resumeAfter = reusable
        ? attempts.find(p => p.prefix === prefix && p.source?.ref.nativeId === source.ref.nativeId &&
            p.source.ref.clientId === source.ref.clientId) ?? null
        : resumePlan(attempt);
      if (resumeAfter === undefined) throw new Error("Unknown TV inspection position");
      const rejected = history.find(source.offerKey,source.ref.nativeId);
      if (rejected) return { stage:"rejected",resumeAfter,rejection:rejected };
      if (!completeTvSource(source, await services.client.inspect(source.ref)))
        throw new Error("TV source no longer belongs to this acquisition");
      active();
      const prepared = await tvSourceFiles(source, services.client, settings.tv.managedRoot);
      const releaseEvidence = { key: source.offerKey, title: source.title, provider: source.provider };
      return { stage:"inspect", resumeAfter, source:{ attempt, prefix, skipFileIndexes, reusable, prepared, releaseEvidence } };
    }
    if (adding) {
      const plan = resumePlan(adding.attempt);
      if (!plan || adding.clientId !== services.client.id) throw new Error("TV registration changed");
      return { stage:"register", resumeAfter:plan, release:{ ...adding,kind:"new",plan } };
    }
    if (!pending) return;
    const { source, attempt, reason } = pending;
    const plan = resumePlan(attempt);
    if (!plan || source.ref.clientId !== services.client.id) throw new Error("TV transfer changed");
    const attachment = await restoreDownload({
      records: repo, client: services.client, layout, acquisitionId: acquisition.id,
      assertActive: active,
      linked: () => repo.acquisitionDownloads(acquisition.id), downloadId: pending.downloadId,
      location: source.location, infoHash: source.ref.nativeId, shared: pending.shared,
    });
    const rejected = history.find(source.offerKey,source.ref.nativeId);
    if (rejected) return { stage:"rejected",resumeAfter:plan,rejection:rejected };
    const offer = { key: source.offerKey, title: source.title, provider: source.provider };
    return { stage:"observe",resumeAfter:plan,attachment:{kind:"new",plan,...attachment,offer,reason,metadata:source.manifest} };
  }
  return acquire({ ...stages, attempts, select, attach, exhausted, resumePublication:resume, restore,
    recovery: {
      transaction: decide => ctx.repo.transaction(decide),
      substitution: "allowed",
      record(rejection,action) {
        history.record(rejection,action);
        const { key, hash, reason, detail } = rejection;
        run.reject(key, hash);
        if (reason === "capacity") run.retry.capacityProblem = detail;
        if (reason === "stalled" && hash) run.stalledPacks.push({ key, hash });
      },
    },
  });
}
