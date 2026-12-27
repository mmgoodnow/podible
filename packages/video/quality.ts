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
export const videoQualityPolicySchema = z
  .object({
    tiers: z
      .array(
        z.object({
          source: sourceSchema,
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
  .strict()
  .transform(({ minimumPreferenceGain: _retired, ...policy }) => policy);
export type VideoQualityPolicy = z.infer<typeof videoQualityPolicySchema>;
export const defaultVideoQualityPolicy: VideoQualityPolicy = {
  tiers: [
    { source: "hdtv", resolution: 720 },
    { source: "web", resolution: 720 },
    { source: "bluray", resolution: 720 },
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
  if (facts.cut) terms.push(["cut", facts.cut]);
  if (facts.videoCodec) terms.push(["codec", facts.videoCodec]);
  if (facts.dynamicRange) terms.push(["range", facts.dynamicRange]);
  if (facts.proper) terms.push(["proper", "yes"]);
  if (facts.source) terms.push(["source", facts.source]);
  for (const track of facts.audioLanguages) terms.push(["language", languageCode(track) ?? ""]);
  if (facts.width && facts.height) {
    const size = resolution(facts.width, facts.height) + "p";
    terms.push(["resolution", size]);
    if (facts.source) terms.push(["source-resolution", facts.source + "/" + size]);
  }
  return terms;
}

export function resolutionTiers(policy: VideoQualityPolicy, resolution: VideoQualityPolicy["tiers"][number]["resolution"]) {
  return [...new Set(policy.tiers.map(tier => tier.source))].map(source => ({ source, resolution }));
}

export function videoProfile(raw: VideoQualityPolicy, evidence: "candidate" | "published-without-source" = "candidate"): Profile {
  const policy = videoQualityPolicySchema.parse(raw);
  const tiers = [...policy.tiers].reverse();
  // A resolution-only request retains the default source list. Never use
  // an unknown source to satisfy a custom source restriction.
  const unlabeled = evidence === "published-without-source" &&
    [defaultVideoQualityPolicy.tiers, resolutionTiers(defaultVideoQualityPolicy, tiers[0]!.resolution)]
      .some(defaults => JSON.stringify(policy.tiers) === JSON.stringify(defaults));
  const require: Terms[] = [
    [["identity", "verified"]],
    policy.allowedCodecs.map(codec => ["codec", codec]),
    tiers.map(t => unlabeled ? ["resolution", t.resolution + "p"] : ["source-resolution", t.source + "/" + t.resolution + "p"]),
  ];
  if (policy.cut) require.push([["cut", policy.cut]]);
  if (!policy.allowHdr) require.push([["range", "sdr"]]);
  if (policy.audioLanguages.length) require.push(policy.audioLanguages.map(code => ["language", language(code)]));
  return {
    tiers: tiers.map(t => [["source", t.source], ["resolution", t.resolution + "p"]]),
    prefer: [["proper", "yes"], ...[...new Set(policy.preferredCodecs)].map(code => ["codec", code] as const)],
    require, exclude: [],
  };
}

// Native file inspection supplies technical facts. A quoted release name
// may guide discovery, but a label cannot satisfy a required measurement.
const measured = ([field, value]: Term): Term => ["probe-" + field, value];

export function videoReadingProfile(raw: VideoQualityPolicy): Profile {
  const profile = videoProfile(raw, "published-without-source");
  // Source and cut labels alone cannot establish a requested edition. The
  // reader separately establishes identity from the catalog and numbering.
  const sizes = new Set(profile.tiers.flatMap(row => row.filter(t => t[0] === "resolution").map(t => t[1])));
  return {
    tiers: [...sizes].map(size => [["resolution", size]]),
    prefer: profile.prefer.map(term => term[0] === "codec" ? measured(term) : term),
    require: profile.require!.filter(group => group[0]![0] !== "identity").map(group => group.map(measured)),
    exclude: [],
  };
}

export function videoMeasurements(facts: VideoFacts): Terms {
  const terms = videoTerms(facts).filter(([field]) => field !== "identity" && field !== "proper");
  return [...terms.filter(([field]) => field === "resolution"), ...terms.map(measured)];
}
