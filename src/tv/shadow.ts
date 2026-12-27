import { describe } from "@podible/engine/values/preference";
import { TEXT_AGENT_MODEL } from "../ai-models";
import type { ObservedInventory } from "../media/observed-files";
import { factsFromVideoProbe, videoProbeSchema, type VideoProbe } from "@podible/video/facts";
import { videoProfile, videoTerms } from "@podible/video/quality";
import { validateTvImportPlan, type TvImportPlan } from "@podible/tv/import";
import type { SonarrObservation } from "./sonarr";
import { enrichAnimeEntry, type AnimeCatalogProjection } from "./anime";
import type { TvCatalogEntry, TvEntry, TvEpisode } from "./types";
import {
  tvShadowInputSchema, tvShadowObservationSchema,
  type TvShadowInput, type TvShadowResult,
} from "./shadow-types";

export type TvShadowObservation = SonarrObservation & { sourceKey?: string; warnings?: string[] };
type Inspect = (input: {
  entry: TvEntry; episodes: TvEpisode[]; policy: TvShadowInput["policy"];
  offer: { key: string; title: string; provider: string };
  files: { index: number; name: string; sizeBytes: number; probe: VideoProbe }[];
}) => Promise<TvImportPlan>;
export type TVShadowServices = {
  observe(): Promise<TvShadowObservation[]>;
  inspect: Inspect;
  probe(path: string): Promise<VideoProbe>;
};

/** A projected work may narrow an observation's membership, never invent coverage. */
export async function projectTvShadowObservation(
  observation: SonarrObservation,
  enrich: (entry: TvCatalogEntry) => Promise<AnimeCatalogProjection> = enrichAnimeEntry,
): Promise<TvShadowObservation[]> {
  if (!observation.entry.anime) return [observation];
  const fallback = (): TvShadowObservation[] => [{ ...observation, sourceKey: observation.key,
    warnings: ["Anime enrichment pending or ambiguous; original provider entry and exact episode membership retained"] }];
  try {
    const projection = await enrich(observation.entry);
    const wanted = new Set(observation.episodeKeys), assigned = new Set<string>();
    const sourceKeys = new Set(observation.entry.episodes.map((episode) => episode.key));
    const entries = new Set<string>(), observations: TvShadowObservation[] = [];
    for (const entry of projection.entries) {
      const episodeKeys = entry.episodes.filter((episode) => wanted.has(episode.key)).map((episode) => episode.key);
      if (!episodeKeys.length) continue;
      if (entries.has(entry.key) || episodeKeys.some((key) => assigned.has(key) || !sourceKeys.has(key))) return fallback();
      entries.add(entry.key);
      for (const key of episodeKeys) assigned.add(key);
      const projected = { ...observation, key: `${observation.key}:entry:${entry.key}`, sourceKey: observation.key,
        entry, episodeKeys, warnings: projection.warnings.map((warning) => `${warning.code}: ${warning.message}`) };
      if (!tvShadowObservationSchema.safeParse(projected).success) return fallback();
      observations.push(projected);
    }
    return assigned.size === wanted.size && observations.length ? observations : fallback();
  } catch { return fallback(); }
}

export function tvShadowInput(observation: TvShadowInput["observation"], entry: TvEntry,
  inventory: ObservedInventory, policy: TvShadowInput["policy"]) {
  const wanted = new Set(observation.episodeKeys);
  const episodeIds = entry.episodes.filter(episode => wanted.has(episode.key)).map(episode => episode.id).sort((a, b) => a - b);
  return tvShadowInputSchema.parse({ observation, entry, episodeIds, policy, ...inventory,
    warnings: [...inventory.warnings, ...(observation.warnings ?? [])] });
}

export async function syncTvShadow(d: {
  observe(): Promise<TvShadowObservation[]>;
  inventory(observation: TvShadowInput["observation"]): Promise<ObservedInventory>;
  capture(observation: TvShadowInput["observation"], inventory: ObservedInventory, prior?: TvEntry): { entry: TvEntry; created: boolean };
}, { maxCases }: { maxCases: number }) {
  // Sonarr observations repeat entire series catalogs. Reuse only exact snapshots within this pass.
  const catalogs = new Map<string, { snapshot: string; entry: TvEntry }>();
  let created = 0;
  for (const raw of await d.observe()) {
    if (created >= maxCases) break;
    const parsed = tvShadowObservationSchema.safeParse(raw);
    if (!parsed.success) throw new Error("TV observation has malformed episode metadata");
    const observation = parsed.data;
    const inventory = await d.inventory(observation);
    const snapshot = JSON.stringify(observation.entry);
    const prior = catalogs.get(observation.entry.key);
    const captured = d.capture(observation, inventory, prior?.snapshot === snapshot ? prior.entry : undefined);
    if (captured.created) created++;
    catalogs.set(observation.entry.key, { snapshot, entry: captured.entry });
  }
  return "done" as const;
}

const changedReason = "Source files changed since capture; this snapshot is unobservable. A later observation must capture fresh evidence.";

export async function evaluateTvShadow(d: {
  unchanged(): Promise<boolean>;
  probe(index: number): Promise<VideoProbe>;
  inspect: Inspect;
  finish(result: TvShadowResult): void;
}, input: Pick<TvShadowInput, "entry" | "episodeIds" | "policy"> & {
  releaseTitle: string;
  files: { name: string; sizeBytes: number }[];
} | null) {
  if (!input) return "done" as const;
  const result: TvShadowResult = {
    decision: "unobservable", reason: "Source files are unavailable; this is not evidence of a wrong release",
    files: [], unmappedEpisodeIds: [...input.episodeIds], probes: [], probeErrors: [],
    model: TEXT_AGENT_MODEL, evaluatedAt: new Date().toISOString(),
  };
  if (!await d.unchanged()) result.reason = changedReason;
  else if (input.files.length) {
    for (const [index, file] of input.files.entries()) {
      if (!await d.unchanged()) { result.reason = changedReason; break; }
      try {
        const raw = await d.probe(index);
        const probe = videoProbeSchema.parse(raw);
        const duration = Number(probe.format?.duration);
        if (!probe.streams.some((s) => s.codec_type === "video" && !s.disposition?.attached_pic) ||
            !probe.streams.some((s) => s.codec_type === "audio") || !Number.isFinite(duration) || duration <= 0)
          throw new Error("Missing playable stream or duration evidence");
        result.probes.push({ index, name: file.name, probe });
      } catch {
        result.probeErrors.push({ name: file.name, message: "Candidate probe is unavailable, incomplete or timed out" });
      }
    }
    if (!await d.unchanged()) result.reason = changedReason;
    else if (result.probes.length) {
      const episodes = input.entry.episodes.filter((episode) => input.episodeIds.includes(episode.id));
      const candidates = result.probes.map((probe) => ({ ...probe, sizeBytes: input.files[probe.index]!.sizeBytes }));
      let plan;
      try {
        plan = validateTvImportPlan(await d.inspect({
          entry: input.entry, episodes, policy: input.policy,
          offer: { key: "tv-shadow-candidate", title: input.releaseTitle, provider: "Read-only TV evidence" }, files: candidates,
        }), candidates, episodes, input.entry);
      } catch {
        throw new Error("TV audit inspection failed or returned an invalid episode mapping; no decision was recorded");
      }
      result.reason = plan.reason;
      for (const selected of plan.files) {
        const probe = result.probes.find((candidate) => candidate.index === selected.fileIndex)!;
        const facts = factsFromVideoProbe(probe.probe, selected.facts);
        result.files.push({ index: probe.index, name: probe.name, episodeIds: selected.episodeIds, reason: selected.reason,
          facts, quality: describe(videoProfile(input.policy), videoTerms(facts)) });
      }
      const mapped = new Set(result.files.flatMap((file) => file.episodeIds));
      result.unmappedEpisodeIds = input.episodeIds.filter((id) => !mapped.has(id));
      if (!await d.unchanged()) result.reason = changedReason;
      else if (!result.files.length || result.unmappedEpisodeIds.length || result.files.some((file) => !file.facts.identityVerified)) {
        result.reason = `Requested episode identity or coverage is incomplete; no rejection is established. ${plan.reason}`.slice(0, 4000);
      } else result.decision = result.files.some((file) => file.quality.eligibility === "needs-verification")
        ? "needs-verification" : result.files.some((file) => file.quality.eligibility === "ineligible") ? "reject" : "import";
    } else if (result.reason !== changedReason) result.reason = "No candidate has complete playable audio/video and duration evidence";
  }
  if (!await d.unchanged()) { result.decision = "unobservable"; result.reason = changedReason; }
  d.finish(result);
  return "done" as const;
}
