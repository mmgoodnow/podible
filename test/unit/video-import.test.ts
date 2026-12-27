import { expect, test } from "bun:test";
import { assessMovieImport } from "@podible/movies/import";
import { assessTvImport, validateTvImportPlan } from "@podible/tv/import";
import { factsFromVideoProbe } from "@podible/video/facts";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";

const probe = { streams: [
  { codec_type: "video", codec_name: "h264", width: 1280, height: 720 },
  { codec_type: "audio", tags: { language: "eng" } },
] };
const facts = { identityVerified: true, source: "web" as const, cut: null, proper: false };
const files = [3, 8].map(index => ({ index, name: index + ".mkv", sizeBytes: 100, probe }));
const evidence = { policy, files, count: 2, blocked: false, complete: true };
const plan = { reason: "verified", files: files.map(({ index }) => ({
  fileIndex: index, episodeIds: [index], facts, reason: "matched",
})) };

test("a confirmed defect permits equal movie quality, not a blocked or missing file", () => {
  const movie = plan.files[0]!;
  const current = factsFromVideoProbe(probe, facts);
  expect(assessMovieImport(movie, evidence, 1, current, false)).toMatchObject({ rejection: "not-improved" });
  expect(assessMovieImport(movie, evidence, 1, current, true)).toMatchObject({ eligible: [{ file: files[0] }] });
  expect(assessMovieImport(movie, { ...evidence, blocked: true }, 1, current, true)).toHaveProperty("rejection");
  expect(assessMovieImport({ ...movie, fileIndex: 0 }, evidence, 1, current, true)).toMatchObject({ rejection: "invalid-files" });
});

test("an ordinary pack can be partial but a promotion needs every episode without regression", () => {
  const episodes = files.map(({ index }) => ({ id: index, airDate: null, numbering: [] }));
  const checked = validateTvImportPlan(plan, files, episodes, { year: null, episodes });
  const qualities = new Map(episodes.map(({ id }) => [id, factsFromVideoProbe(probe, facts)]));
  const promotion = { intact: true, selection: { policy, qualities, intent: { episodeIds: [3, 8] } } };
  expect(assessTvImport(checked, evidence, false, promotion)).toHaveProperty("eligible");
  const partial = { ...checked, files: checked.files.slice(1) };
  expect(assessTvImport(partial, evidence, false)).toMatchObject({ eligible: [{ file: files[1] }] });
  expect(assessTvImport(partial, evidence, false, promotion)).toMatchObject({ rejection: "coverage" });
  qualities.set(8, { ...factsFromVideoProbe(probe, facts), width: 1920, height: 1080 });
  expect(assessTvImport(checked, evidence, false, promotion)).toMatchObject({ rejection: "coverage" });
  expect(() => validateTvImportPlan({ ...plan, files: [plan.files[0], plan.files[0]] }, files, episodes,
    { year: null, episodes })).toThrow("duplicate file");
});
