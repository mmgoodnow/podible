import { describe } from "@podible/engine/values/preference";
import type { movieImportPlan } from "@podible/movies/import";
import type { VideoProbe } from "@podible/video/facts";
import type { z } from "zod";
import { TEXT_AGENT_MODEL } from "../ai-models";
import { observedFiles, type ObservedPathMapping } from "../media/observed-files";
import { factsFromVideoProbe } from "@podible/video/facts";
import { videoFactsSchema, type VideoFacts, videoProfile, videoTerms } from "@podible/video/quality";
import type { ShadowInput, ShadowObservation, ShadowResult } from "./shadow-types";
import type { Movie } from "./types";

type Inspect = (input: {
  movie: Movie;
  policy: ShadowInput["policy"];
  offer: { key: string; title: string };
  files: { index: number; name: string; probe: VideoProbe; sizeBytes: number }[];
  selection: { offerKey: string; facts: VideoFacts; reason: string };
}) => Promise<z.infer<typeof movieImportPlan>>;

export type MovieShadowServices = {
  observe(): Promise<ShadowObservation[]>;
  inspect: Inspect;
  probe(path: string): Promise<VideoProbe>;
};

export async function shadowInventory(
  observation: ShadowObservation,
  policy: ShadowInput["policy"],
  mappings: ObservedPathMapping[],
): Promise<ShadowInput> {
  const inventory = await observedFiles(observation, mappings);
  return {
    observation, policy, ...inventory,
    // Preserve the existing movie fingerprint contract while TV uses richer stats.
    files: inventory.files.map(({ path, name, sizeBytes, mtimeMs }) => ({ path, name, sizeBytes, mtimeMs })),
  };
}

export async function syncMovieShadow(d: {
  observe(): Promise<ShadowObservation[]>;
  inventory(observation: ShadowObservation): Promise<ShadowInput>;
  capture(input: ShadowInput): boolean;
}, { maxCases }: { maxCases: number }) {
  let created = 0;
  for (const observation of await d.observe()) {
    if (created >= maxCases) break;
    if (d.capture(await d.inventory(observation))) created++;
  }
  return "done" as const;
}

export async function evaluateMovieShadow(d: {
  unchanged(): Promise<boolean>;
  probe(index: number): Promise<VideoProbe>;
  inspect: Inspect;
  finish(result: ShadowResult): void;
}, input: {
  movie: Movie; releaseTitle: string; policy: ShadowInput["policy"];
  files: { name: string; sizeBytes: number }[];
} | null) {
  if (!input) return "done" as const;
  const result: ShadowResult = {
    decision: "unobservable",
    selectedFile: null,
    reason:
      "Source files are missing or unavailable; this is not evidence of a wrong release",
    facts: null,
    quality: null,
    probes: [],
    probeErrors: [],
    model: TEXT_AGENT_MODEL,
    evaluatedAt: new Date().toISOString(),
  };
  if (!await d.unchanged()) {
    result.reason =
      "Source files changed since capture; a later poll will create a new evidence snapshot";
  } else if (input.files.length) {
    for (const [index, file] of input.files.entries()) {
      try {
        const probe = await d.probe(index);
        result.probes.push({ index, name: file.name, probe });
      } catch {
        result.probeErrors.push({
          name: file.name,
          message: "File probe failed or timed out",
        });
      }
    }
    if (result.probes.length) {
      const offer = {
        key: "shadow-candidate",
        title: input.releaseTitle,
        provider: "Radarr shadow",
        url: "",
        infoHash: null,
        sizeBytes: null,
        seeders: null,
        attributes: {},
      };
      const claims = videoFactsSchema.parse({
        identityVerified: false,
        cut: null,
        source: null,
        width: null,
        height: null,
        videoCodec: null,
        dynamicRange: null,
        audioLanguages: [],
        proper: null,
      });
      const decision = await d.inspect({
        movie: input.movie,
        policy: input.policy,
        offer,
        files: result.probes.map((p) => ({
          ...p,
          sizeBytes: input.files[p.index]!.sizeBytes,
        })),
        selection: {
          offerKey: offer.key,
          facts: claims,
          reason:
            "Independent read-only import review; no prior selection decision",
        },
      });
      result.reason = decision.reason;
      if (decision.fileIndex === null) result.decision = "reject";
      else {
        const file = result.probes.find((f) => f.index === decision.fileIndex);
        if (!file)
          throw new Error("Shadow agent selected an unknown file index");
        result.selectedFile = file.name;
        result.facts = factsFromVideoProbe(file.probe, decision.facts);
        result.quality = describe(videoProfile(input.policy), videoTerms(result.facts));
        result.decision =
          result.quality.eligibility === "eligible"
            ? "import"
            : result.quality.eligibility === "ineligible"
              ? "reject"
              : "needs-verification";
      }
    } else
      result.reason = "No candidate has readable audio/video probe evidence";
  }
  d.finish(result);
  return "done" as const;
}
