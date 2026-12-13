import { expect, test } from "bun:test";
import {
  assessVideoUpgrade,
  defaultVideoQualityPolicy,
  evaluateVideoQuality,
  type VideoFacts,
  type VideoQualityPolicy,
} from "@podible/video/quality";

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
  minimumPreferenceGain: 5,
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
  expect(evaluateVideoQuality(policy, facts)).toMatchObject({
    eligibility: "eligible",
    tier: 0,
  });
  expect(
    evaluateVideoQuality(policy, { ...facts, width: 1920, height: 800 }),
  ).toMatchObject({ eligibility: "eligible", tier: 1 });
  expect(
    evaluateVideoQuality(
      { ...policy, audioLanguages: ["ru"] },
      { ...facts, audioLanguages: ["rus"] },
    ).eligibility,
  ).toBe("eligible");
  expect(
    assessVideoUpgrade(policy, facts, { ...facts, width: 1920, height: 800 })
      .upgrade,
  ).toBe(true);
});
test("default policy automates valid films without inventing cut, language or HDR restrictions", () => {
  expect(evaluateVideoQuality(defaultVideoQualityPolicy, { ...facts, cut: null, dynamicRange: null, audioLanguages: [] }).eligibility).toBe("eligible");
  expect(evaluateVideoQuality(defaultVideoQualityPolicy, { ...facts, cut: "uncut", audioLanguages: ["hin"], dynamicRange: "hdr" }).eligibility).toBe("eligible");
  expect(evaluateVideoQuality(defaultVideoQualityPolicy, { ...facts, identityVerified: false }).eligibility).toBe("needs-verification");
  expect(evaluateVideoQuality(policy, { ...facts, cut: null }).eligibility).toBe("needs-verification");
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
      assessVideoUpgrade(policy, facts, { ...facts, ...change, proper: true })
        .upgrade,
    ).toBe(false);
  }
  expect(
    evaluateVideoQuality(policy, { ...facts, identityVerified: false })
      .eligibility,
  ).toBe("needs-verification");
  expect(
    evaluateVideoQuality(policy, { ...facts, source: null }).eligibility,
  ).toBe("needs-verification");
  expect(
    evaluateVideoQuality(policy, { ...facts, audioLanguages: [] }).eligibility,
  ).toBe("needs-verification");
  expect(
    evaluateVideoQuality(policy, { ...facts, audioLanguages: ["spa", "und"] })
      .eligibility,
  ).toBe("needs-verification");
});
test("preference scores cannot beat a tier, ties do not churn, and policy changes reevaluate facts", () => {
  const better = { ...facts, width: 1920, height: 800 };
  expect(
    assessVideoUpgrade(policy, better, { ...facts, proper: true }).upgrade,
  ).toBe(false);
  expect(assessVideoUpgrade(policy, facts, facts).upgrade).toBe(false);
  expect(
    assessVideoUpgrade(policy, facts, { ...facts, videoCodec: "hevc" }).upgrade,
  ).toBe(false);
  expect(
    assessVideoUpgrade(policy, facts, { ...facts, proper: true }).upgrade,
  ).toBe(true);
  expect(
    assessVideoUpgrade({ ...policy, audioLanguages: ["es"] }, facts, {
      ...facts,
      audioLanguages: ["spa"],
    }).upgrade,
  ).toBe(true);
});
test("older policies cannot turn off preference for an otherwise eligible proper", () => {
  const legacyPolicy = { ...policy, preferProper: false };
  expect(assessVideoUpgrade(legacyPolicy, facts, { ...facts, proper: true }).upgrade).toBe(true);
  expect(assessVideoUpgrade(legacyPolicy, facts, { ...facts, proper: true, cut: "director" }).upgrade).toBe(false);
});
