import { accepts, describe } from "@podible/engine/values/preference";
import { expect, test } from "bun:test";
import { defaultVideoQualityPolicy, type VideoFacts, type VideoQualityPolicy, videoProfile, videoTerms } from "@podible/video/quality";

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
  expect(
    accepts(videoProfile(policy), videoTerms(facts), videoTerms({ ...facts, width: 1920, height: 800 })),
  ).toBe(true);
});
test("default policy automates valid films without inventing cut, language or HDR restrictions", () => {
  expect(describe(videoProfile(defaultVideoQualityPolicy), videoTerms({ ...facts, cut: null, dynamicRange: null, audioLanguages: [] })).eligibility).toBe("eligible");
  expect(describe(videoProfile(defaultVideoQualityPolicy), videoTerms({ ...facts, cut: "uncut", audioLanguages: ["hin"], dynamicRange: "hdr" })).eligibility).toBe("eligible");
  expect(describe(videoProfile(defaultVideoQualityPolicy), videoTerms({ ...facts, identityVerified: false })).eligibility).toBe("needs-verification");
  expect(describe(videoProfile(policy), videoTerms({ ...facts, cut: null })).eligibility).toBe("needs-verification");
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
      accepts(videoProfile(policy), videoTerms(facts), videoTerms({ ...facts, ...change, proper: true })),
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
  const better = { ...facts, width: 1920, height: 800 };
  expect(
    accepts(videoProfile(policy), videoTerms(better), videoTerms({ ...facts, proper: true })),
  ).toBe(false);
  expect(accepts(videoProfile(policy), videoTerms(facts), videoTerms(facts))).toBe(false);
  expect(
    accepts(videoProfile(policy), videoTerms(facts), videoTerms({ ...facts, videoCodec: "hevc" })),
  ).toBe(true);
  expect(
    accepts(videoProfile(policy), videoTerms(facts), videoTerms({ ...facts, proper: true })),
  ).toBe(true);
  expect(
    accepts(videoProfile({ ...policy, audioLanguages: ["es"] }), videoTerms(facts), videoTerms({
      ...facts,
      audioLanguages: ["spa"],
    })),
  ).toBe(true);
});
test("older policies cannot turn off preference for an otherwise eligible proper", () => {
  const legacyPolicy = { ...policy, preferProper: false };
  expect(accepts(videoProfile(legacyPolicy), videoTerms(facts), videoTerms({ ...facts, proper: true }))).toBe(true);
  expect(accepts(videoProfile(legacyPolicy), videoTerms(facts), videoTerms({ ...facts, proper: true, cut: "director" }))).toBe(false);
});

test("only verified default playback tolerates a missing source and keeps the other requirements", () => {
  const unlabeled = { ...facts, source: null };
  const base = defaultVideoQualityPolicy;
  const playback = videoProfile(base, "published-without-source");
  expect(describe(playback, videoTerms(unlabeled)).eligibility).toBe("eligible");
  expect(describe(videoProfile(base), videoTerms(unlabeled)).eligibility).toBe("needs-verification");
  for (const change of [
    { tiers: [{ source: "web" as const, resolution: 720 as const }] },
    { audioLanguages: ["es"] }, { cut: "extended" }, { allowedCodecs: ["hevc"] },
  ]) expect(describe(videoProfile({ ...base, ...change }, "published-without-source"), videoTerms(unlabeled)).eligibility)
    .not.toBe("eligible");
  expect(describe(playback, videoTerms({ ...unlabeled, width: 3840 })).eligibility).toBe("ineligible");
  expect(describe(playback, videoTerms({ ...unlabeled, identityVerified: false })).eligibility).toBe("needs-verification");
});
