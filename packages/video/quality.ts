import { z } from "zod";
import type { Profile, Term, Terms } from "@podible/engine/values/evidence";
import { normalizeLanguageCode } from "@podible/policy/language";

const sourceSchema = z.enum(["web", "bluray", "hdtv", "dvd", "cam"]);
const languageNames = new Intl.DisplayNames(["en"], {
  type: "language",
  fallback: "none",
});
function languageCode(value: string): string | null {
  try {
    const code = new Intl.Locale(
      normalizeLanguageCode(value) ?? value,
    ).language;
    return ["und", "mul", "zxx"].includes(code) || !languageNames.of(code)
      ? null
      : code;
  } catch {
    return null;
  }
}
const policyShape = z
  .object({
    tierVersion: z.literal(2).optional(),
    tiers: z
      .array(
        z.object({
          source: z.union([sourceSchema, z.literal("unknown")]),
          resolution: z.union([
            z.literal(480),
            z.literal(720),
            z.literal(1080),
            z.literal(2160),
          ]),
        }),
      )
      .min(1).max(256),
    cut: z.string().trim().min(1).nullable(),
    audioLanguages: z.array(z.string().trim().min(2)),
    allowedCodecs: z.array(z.string().trim().min(1)).min(1),
    preferredCodecs: z.array(z.string().trim().min(1)).max(40).default([]),
    allowHdr: z.boolean(),
    // Accepted on existing settings and target records, never part of a new policy.
    minimumPreferenceGain: z.number().int().positive().optional(),
    preferProper: z.boolean().default(true),
  })
  .strict();
export type VideoQualityPolicy = Omit<z.infer<typeof policyShape>, "minimumPreferenceGain">;
type Tiers = VideoQualityPolicy["tiers"];

// The old settings editor couldn't express an unknown source. Only the
// shipped defaults and their generated single-resolution variants allowed
// it implicitly. Once saved, even removing every Unknown row is explicit.
function upgradeOldTiers(tiers: Tiers): Tiers {
  const same = (rows: Tiers) => rows.length === tiers.length && rows.every((row, i) =>
    row.source === tiers[i]!.source && row.resolution === tiers[i]!.resolution);
  const defaults = defaultVideoQualityPolicy.tiers;
  if (same(defaults.filter(t => t.source !== "unknown"))) return defaults.map(tier => ({...tier}));
  const resolution = tiers[0]!.resolution;
  if (same((["hdtv", "web", "bluray"] as const).map(source => ({ source, resolution }))))
    return [{ source: "unknown", resolution }, ...tiers];
  return tiers;
}

export const videoQualityPolicySchema = policyShape.transform(
  ({ minimumPreferenceGain: _retired, tierVersion, ...policy }): VideoQualityPolicy => ({
    tierVersion: 2,
    ...policy,
    tiers: tierVersion ? policy.tiers : upgradeOldTiers(policy.tiers),
  }),
);

export const defaultVideoQualityPolicy: VideoQualityPolicy = {
  tierVersion: 2,
  tiers: [
    { source: "unknown", resolution: 720 },
    { source: "hdtv", resolution: 720 },
    { source: "web", resolution: 720 },
    { source: "bluray", resolution: 720 },
    { source: "unknown", resolution: 1080 },
    { source: "web", resolution: 1080 },
    { source: "bluray", resolution: 1080 },
  ],
  cut: null,
  audioLanguages: [],
  allowedCodecs: ["h264", "hevc", "av1"],
  preferredCodecs: [],
  allowHdr: true,
  preferProper: true,
};
export const videoFactsSchema = z
  .object({
    identityVerified: z.boolean(),
    cut: z.string().nullable(),
    source: sourceSchema.nullable(),
    width: z.number().int().positive().nullable(),
    height: z.number().int().positive().nullable(),
    videoCodec: z.string().nullable(),
    dynamicRange: z.enum(["sdr", "hdr"]).nullable(),
    audioLanguages: z.array(z.string()),
    proper: z.boolean().nullable(),
  })
  .strict();
export type VideoFacts = z.infer<typeof videoFactsSchema>;

function language(value: string) {
  const code = languageCode(value);
  if (!code) throw Error("Policy requires recognized language codes");
  return code;
}

function resolution(width: number, height: number) {
  return width >= 3840 || height >= 2160 ? 2160 :
    width >= 1920 || height >= 1080 ? 1080 : width >= 1280 || height >= 720 ? 720 : 480;
}

// The source and dimensions form one allowed combination. Never infer the
// source from the resolution or turn a missing probe into an observed value.
export function videoTerms(raw: VideoFacts): Terms {
  const facts = videoFactsSchema.parse(raw);
  const terms: Term[] = [];
  if (facts.identityVerified) terms.push(["identity", "verified"]);
  terms.push(["cut", cutName(facts.cut)]);
  if (facts.videoCodec) terms.push(["codec", facts.videoCodec]);
  if (facts.dynamicRange) terms.push(["range", facts.dynamicRange]);
  if (facts.proper) terms.push(["proper", "yes"]);
  if (facts.source) terms.push(["source", facts.source]);
  for (const track of facts.audioLanguages) terms.push(["language", languageCode(track) ?? ""]);
  if (facts.width && facts.height) {
    const size = resolution(facts.width, facts.height) + "p";
    terms.push(["resolution", size]);
    terms.push(sourceTier(facts.source, size));
  }
  return terms;
}

export function resolutionTiers(policy: VideoQualityPolicy, resolution: VideoQualityPolicy["tiers"][number]["resolution"]) {
  const matching = policy.tiers.filter(tier => tier.resolution === resolution);
  if (matching.length) return matching;
  // For a new resolution, preserve the user's source order and whitelist.
  return [...new Set(policy.tiers.map(tier => tier.source))].map(source => ({ source, resolution }));
}

// Absence is a distinct tier, never a wildcard and never a source label.
// With the source still unknown, an explicit label can emerge in the file list.
function sourceTier(source: VideoFacts["source"] | "unknown", size: string): Term {
  return !source || source === "unknown" ? ["unlabeled-resolution", size] : ["source-resolution", source + "/" + size];
}

// Old published versions can lack the derived tier and ordinary cut.
// Project them for comparison without rewriting the original reading.
export function publishedVideoTerms({edition, quality}: {edition: Terms; quality: Terms}) {
  if (!edition.some(([key]) => key === "cut")) edition = [...edition, ["cut", "normal"]];
  const size = quality.find(([key]) => key === "resolution")?.[1];
  if (size && !quality.some(([key]) => key === "source-resolution" || key === "unlabeled-resolution")) {
    const source = quality.find(([key]) => key === "source")?.[1];
    quality = [...quality, sourceTier(videoFactsSchema.shape.source.parse(source ?? null), size)];
  }
  return { edition, quality };
}

// A requested name and the label stored on a copy use the same spelling.
// Preserve every word of the name, including any qualifying first name.
export function cutName(cut: string | null) {
  const name = (cut ?? "normal").normalize("NFKD").replace(/\p{M}/gu, "").toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, " ").trim()
    .replace(/^the /, "").replace(/ (?:edition|cut)$/, "").replace(/ s$/, "");
  return name === "directors" ? "director" : name;
}

export function videoProfile(raw: VideoQualityPolicy): Profile {
  const policy = videoQualityPolicySchema.parse(raw);
  // Saved rows run from least to most preferred. Preserve their exact order.
  const pairs = [...policy.tiers].reverse().map(t => sourceTier(t.source, t.resolution + "p"));
  const sizes = [...new Set(policy.tiers.map(t => t.resolution))];
  const exclude = sizes.flatMap(size => sourceSchema.options
    .filter(source => !policy.tiers.some(t => t.source === source && t.resolution === size))
    .map(source => sourceTier(source, size + "p")));
  const require: Terms[] = [
    [["identity", "verified"]],
    policy.allowedCodecs.map(codec => ["codec", codec]),
    sizes.map(size => ["resolution", size + "p"]),
    pairs,
  ];
  if (policy.cut) require.push([["cut", cutName(policy.cut)]]);
  if (!policy.allowHdr) require.push([["range", "sdr"]]);
  if (policy.audioLanguages.length) require.push(policy.audioLanguages.map(code => ["language", language(code)]));
  return {
    tiers: pairs.map(pair => [pair]),
    prefer: [["proper", "yes"], ...[...new Set(policy.preferredCodecs)].map(code => ["codec", code] as const)],
    require, exclude,
  };
}

const technical = (field: string) => ["resolution", "codec", "language", "range"].includes(field);
const measured = (term: Term): Term => technical(term[0]) ? ["probe-" + term[0], term[1]] : term;

export function videoReadingProfile(raw: VideoQualityPolicy): Profile {
  const profile = videoProfile(raw);
  // The reader establishes identity from the catalog. Source and cut are
  // release labels. Only technical requirements require probe evidence.
  return {
    ...profile, prefer: profile.prefer.map(measured),
    require: profile.require!.filter(group => group[0]![0] !== "identity").map(group => group.map(measured)),
  };
}

export function videoMeasurements(facts: VideoFacts): Terms {
  const terms = videoTerms(facts).filter(([field]) => technical(field));
  return [...terms.filter(([field]) => field === "resolution"), ...terms.map(measured)];
}
