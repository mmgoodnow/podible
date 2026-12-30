import { describe, eligibility, rate } from "@podible/engine/values/preference";
import { expect, test } from "bun:test";
import { policyForMovieVersion } from "@podible/movies/versions";
import { defaultVideoQualityPolicy, publishedVideoTerms, resolutionTiers, type VideoFacts, type VideoQualityPolicy, videoFactsSchema, videoMeasurements, videoProfile, videoTerms } from "@podible/video/quality";

const policy: VideoQualityPolicy = {
  tiers: [
    { source: "web", resolution: 720 },
    { source: "web", resolution: 1080 },
    { source: "bluray", resolution: 1080 },
  ],
  cut: "theatrical",
  audioLanguages: ["en"],
  allowedCodecs: ["h264", "hevc"],
  preferredCodecs: ["hevc", "h264"],
  allowHdr: false,
  preferProper: true,
};
const facts: VideoFacts = {
  identityVerified: true,
  cut: "theatrical",
  source: "web",
  width: 1280,
  height: 534,
  videoCodec: "h264",
  dynamicRange: "sdr",
  audioLanguages: ["eng"],
  proper: false,
};

test("quality tiers handle cropped movie dimensions and language aliases", () => {
  expect(describe(videoProfile(policy), videoTerms(facts))).toMatchObject({
    eligibility: "eligible",
    tier: 0,
  });
  expect(
    describe(videoProfile(policy), videoTerms({ ...facts, width: 1920, height: 800 })),
  ).toMatchObject({ eligibility: "eligible", tier: 1 });
  expect(
    describe(videoProfile({ ...policy, audioLanguages: ["ru"] }), videoTerms({ ...facts, audioLanguages: ["rus"] })).eligibility,
  ).toBe("eligible");

});
test("default policy automates valid films without inventing cut, language or HDR restrictions", () => {
  expect(describe(videoProfile(defaultVideoQualityPolicy), videoTerms({ ...facts, cut: null, dynamicRange: null, audioLanguages: [] })).eligibility).toBe("eligible");
  expect(describe(videoProfile(defaultVideoQualityPolicy), videoTerms({ ...facts, cut: "uncut", audioLanguages: ["hin"], dynamicRange: "hdr" })).eligibility).toBe("eligible");
  expect(describe(videoProfile(defaultVideoQualityPolicy), videoTerms({ ...facts, identityVerified: false })).eligibility).toBe("needs-verification");
  expect(describe(videoProfile(policy), videoTerms({ ...facts, cut: null })).eligibility).toBe("ineligible");
});
test("wrong identity/cut/language, unknown facts and device incompatibility cannot be scored into an upgrade", () => {
  for (const change of [
    { cut: "director" },
    { audioLanguages: ["spa"] },
    { videoCodec: "unsupported" },
    { dynamicRange: "hdr" as const },
    { width: 3840 },
  ]) {
    expect(
      eligibility(videoProfile(policy), videoTerms({ ...facts, ...change, proper: true })) === "eligible",
    ).toBe(false);
  }
  expect(
    describe(videoProfile(policy), videoTerms({ ...facts, identityVerified: false }))
      .eligibility,
  ).toBe("needs-verification");
  expect(
    describe(videoProfile(policy), videoTerms({ ...facts, source: null })).eligibility,
  ).toBe("needs-verification");
  expect(
    describe(videoProfile(policy), videoTerms({ ...facts, audioLanguages: [] })).eligibility,
  ).toBe("needs-verification");
  expect(
    describe(videoProfile(policy), videoTerms({ ...facts, audioLanguages: ["spa", "und"] }))
      .eligibility,
  ).toBe("needs-verification");
});
test("preference scores cannot beat a tier, ties do not churn, and policy changes reevaluate facts", () => {
  const rank = (changes: Partial<VideoFacts>) => rate(videoProfile(policy), videoTerms({ ...facts, ...changes })).rank;
  expect(rank({ width: 1920, height: 800 })).toBeGreaterThan(rank({ proper: true }));
  expect(rank({ videoCodec: "hevc" })).toBeGreaterThan(rank({}));
  expect(rank({ proper: true })).toBeGreaterThan(rank({}));
  const spanish = videoProfile({ ...policy, audioLanguages: ["es"] });
  expect(eligibility(spanish, videoTerms(facts))).toBe("ineligible");
  expect(eligibility(spanish, videoTerms({ ...facts, audioLanguages: ["spa"] }))).toBe("eligible");
});

test("older policies cannot turn off preference for an otherwise eligible proper", () => {
  const profile = videoProfile({ ...policy, preferProper: false });
  expect(rate(profile, videoTerms({ ...facts, proper: true })).rank).toBeGreaterThan(rate(profile, videoTerms(facts)).rank);
  expect(eligibility(profile, videoTerms({ ...facts, proper: true, cut: "director" }))).toBe("ineligible");
});

test("an unknown source is allowed for default or resolution-only requests while hard requirements remain binding", () => {
  const unlabeled = { ...facts, source: null };
  const base = defaultVideoQualityPolicy;
  const playback = videoProfile(base);
  expect(describe(playback, videoTerms(unlabeled)).eligibility).toBe("eligible");
  expect(describe(videoProfile({ ...base, tiers: resolutionTiers(base, 720) }), videoTerms(unlabeled)).eligibility).toBe("eligible");
  for (const change of [
    { tiers: [{ source: "web" as const, resolution: 720 as const }] },
    { audioLanguages: ["es"] }, { cut: "extended" }, { allowedCodecs: ["hevc"] },
  ]) expect(describe(videoProfile({ ...base, ...change }), videoTerms(unlabeled)).eligibility)
    .not.toBe("eligible");
  expect(describe(playback, videoTerms({ ...unlabeled, width: 3840 })).eligibility).toBe("ineligible");
  expect(describe(playback, videoTerms({ ...unlabeled, identityVerified: false })).eligibility).toBe("needs-verification");
});

test("the default puts unknown at the bottom of each resolution", () => {
  const profile = videoProfile(defaultVideoQualityPolicy);
  const lower = videoTerms({ ...facts, source: "web", proper: true });
  const unknown = videoTerms({ ...facts, width: 1920, source: null });
  const web = videoTerms({ ...facts, width: 1920, source: "web" });
  const bluray = videoTerms({ ...facts, width: 1920, source: "bluray" });
  for (const [before, after] of [[lower, unknown], [unknown, web], [web, bluray]] as const) {
    expect(rate(profile, after).rank).toBeGreaterThan(rate(profile, before).rank);
  }
  for (const source of ["cam", "dvd", "hdtv"] as const)
    expect(describe(profile, videoTerms({ ...facts, width: 1920, source })).eligibility).toBe("ineligible");
  expect(defaultVideoQualityPolicy.tiers).toEqual([
    { source: "unknown", resolution: 720 }, { source: "hdtv", resolution: 720 },
    { source: "web", resolution: 720 }, { source: "bluray", resolution: 720 },
    { source: "unknown", resolution: 1080 }, { source: "web", resolution: 1080 },
    { source: "bluray", resolution: 1080 },
  ]);
});

test("a missing cut in stored video facts means normal, never an explicitly requested alternate", () => {
  const original = {edition: [], quality: [["resolution", "1080p"]]} as const;
  const restored = publishedVideoTerms(original);
  expect(restored).toEqual({edition: [["cut", "normal"]], quality: [["resolution", "1080p"], ["unlabeled-resolution", "1080p"]]});
  expect(publishedVideoTerms(restored)).toEqual(restored);
  expect(original.quality).toHaveLength(1);
  expect(publishedVideoTerms({edition: [["cut","extended"]], quality: [["source","web"], ...original.quality]}))
    .toEqual({edition: [["cut","extended"]], quality: [["source","web"], ["resolution","1080p"], ["source-resolution","web/1080p"]]});
  const prior = videoTerms({ ...facts, cut: null });
  for (const cut of ["normal", "director", "extended"]) {
    const profile = videoProfile({ ...defaultVideoQualityPolicy, cut });
    expect(describe(profile, prior).eligibility).toBe(cut === "normal" ? "eligible" : "ineligible");
  }
});

test("only the saved ordering decides whether unlabeled 1080p beats WEB at either size", () => {
  const unknown = { source: "unknown", resolution: 1080 } as const;
  const unlabeled = videoTerms({ ...facts, width: 1920, source: null });
  for (const resolution of [720, 1080] as const) {
    const label = { source: "web" as const, resolution };
    const named = videoTerms({ ...facts, width: resolution === 720 ? 1280 : 1920 });
    for (const preferNamed of [true, false]) {
      const tiers = preferNamed ? [unknown, label] : [label, unknown];
      const profile = videoProfile({ ...defaultVideoQualityPolicy, tiers });
      const difference = rate(profile, named).rank - rate(profile, unlabeled).rank;
      expect(Math.sign(difference)).toBe(preferNamed ? 1 : -1);
    }
  }
});

test("an unlabeled tier admits no excluded named source and is never a probe fact", () => {
  const unknown = { ...facts, width: 1920, source: null };
  const profile = videoProfile({ ...defaultVideoQualityPolicy, tiers: [{ source: "unknown", resolution: 1080 }] });
  expect(eligibility(profile, videoTerms(unknown))).toBe("eligible");
  expect(videoTerms(unknown)).toContainEqual(["unlabeled-resolution", "1080p"]);
  expect(videoTerms(unknown).some(([field]) => field === "source")).toBe(false);
  expect(videoMeasurements(unknown).some(([field]) => field.includes("unlabeled") || field.includes("source"))).toBe(false);
  expect(videoFactsSchema.safeParse({ ...unknown, source: "unknown" }).success).toBe(false);
  for (const source of ["hdtv", "web", "bluray", "cam", "dvd"] as const)
    expect(describe(profile, videoTerms({ ...unknown, source })).eligibility).toBe("ineligible");
  const onlyWeb = videoProfile({ ...defaultVideoQualityPolicy, tiers: [{ source: "web", resolution: 1080 }] });
  expect(eligibility(onlyWeb, videoTerms(unknown))).not.toBe("eligible");
  expect(eligibility(onlyWeb, videoTerms({ ...unknown, source: "web" }))).toBe("eligible");
});

test("a requested resolution preserves its exact source order and exclusions", () => {
  const configured: VideoQualityPolicy = { ...defaultVideoQualityPolicy, tiers: [
    { source: "web", resolution: 1080 }, { source: "bluray", resolution: 720 },
    { source: "unknown", resolution: 1080 }, { source: "web", resolution: 720 },
  ] };
  const high = policyForMovieVersion(configured, { resolution: 1080 });
  expect(high.tiers).toEqual([configured.tiers[0]!, configured.tiers[2]!]);
  expect(policyForMovieVersion(configured, { resolution: 720 }).tiers).toEqual([configured.tiers[1]!, configured.tiers[3]!]);
  expect(policyForMovieVersion(configured, { resolution: 2160 }).tiers)
    .toEqual((["web", "bluray", "unknown"] as const).map(source => ({ source, resolution: 2160 })));
  const terms = (source: VideoFacts["source"]) => videoTerms({ ...facts, width: 1920, source });
  expect(rate(videoProfile(high), terms(null)).rank).toBeGreaterThan(rate(videoProfile(high), terms("web")).rank);
  expect(eligibility(videoProfile(high), terms("bluray"))).not.toBe("eligible");
});
