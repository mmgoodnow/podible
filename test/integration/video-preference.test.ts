import { expect, spyOn, test } from "bun:test";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";

const cases = [
  { name: "resolution without a source", version: { resolution: 1080 }, outcome: "ready" },
  { name: "normal when no cut is labeled", version: { cut: "normal" }, outcome: "ready" },
  { name: "required WEB in the release name", webOnly: true, label: "WEB-DL", outcome: "ready" },
  { name: "required WEB in the file name despite an unlabeled listing", webOnly: true, member: "WEB-DL", outcome: "ready" },
  { name: "an explicit cut in the release name", version: { cut: "director" }, label: "Director's Cut", outcome: "ready" },
  { name: "an explicit cut in the file name", version: { cut: "director" }, member: "Directors.Cut", outcome: "ready" },
  { name: "a named cut in a file", version: { cut: "The Richard Donner Cut" }, expectedCut: "richard donner", member: "The.Richard.Donner.Cut", outcome: "ready" },
  { name: "a named cut with a possessive", version: { cut: "Snyder’s Cut" }, expectedCut: "snyder", label: "Snyder Cut", outcome: "ready" },
  { name: "a name without a cut marker", version: { cut: "richard donner" }, label: "Richard Donner", outcome: "reject" },
  { name: "a shorter name in a different cut", version: { cut: "donner" }, label: "Richard Donner Cut", outcome: "reject" },
  { name: "a named cut contradicting the file", version: { cut: "richard donner" }, label: "Richard Donner Cut", member:"Theatrical", outcome: "reject" },
  { name: "an ordinary version excludes a named cut", version: { cut: "normal" }, label: "Richard Donner Cut", outcome: "reject" },
  { name: "codec despite an incorrect HEVC label", hevcOnly: true, label: "HEVC", outcome: "probe-reject" },
  { name: "language despite a Japanese label", version: { audioLanguage: "ja" }, label: "Japanese", outcome: "probe-reject" },
  { name: "required WEB without a source", webOnly: true, outcome: "probe-reject" },
  { name: "conflicting sources", label: "WEB-DL", member: "BluRay", outcome: "reject" },
  { name: "conflicting cuts", label: "Extended", member: "Directors.Cut", outcome: "reject" },
  { name: "a requested alternate without a cut label", version: { cut: "director" }, outcome: "reject" },
  { name: "normal with an explicit alternate", version: { cut: "normal" }, label: "Extended", outcome: "reject" },
  { name: "an excluded source", label: "CAM", outcome: "reject" },
];

for (const { name, label, member, version, expectedCut, webOnly, hevcOnly, outcome } of cases)
  test("movie acquisition checks " + name, async () => {
    using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
    await using f = await fixture();
    const policy = f.settings.movies.qualityPolicy;
    if (hevcOnly) policy.allowedCodecs = ["hevc"];
    if (webOnly) policy.tiers = [{ source: "web", resolution: 1080 }];
    const app = await scenario(f, "movie-preferences");
    const stem = "A Fixture Film 2024 1080p";
    await app.present([{ media: "movie", title: [stem, label].filter(Boolean).join(" "),
      path: [stem, member, "mkv"].filter(Boolean).join("."), file: "video.mkv", visible: true }]);
    const request = () => app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId, version });
    await request();
    await app.run();
    expect(app.count("accepted")).toBe(outcome === "reject" ? 0 : 1);
    if (outcome !== "reject")
      expect(app.sql("SELECT event FROM engine_trace WHERE event LIKE '%probe-codec%'").length).toBeGreaterThan(0);
    if (outcome === "ready") {
      expect(app.active()).toHaveLength(1);
      const facts = JSON.parse(String(app.sql("SELECT facts_json FROM movie_version_keys")[0]![0]));
      expect(facts).toMatchObject({ source: webOnly ? "web" : null, cut: expectedCut ?? version?.cut ?? "normal", videoCodec: "h264" });
      await request();
      expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toHaveLength(1);
    } else {
      expect(app.active()).toEqual([]);
      expect(app.count("plex")).toBe(0);
    }
  }, 45000);

test("one-off named cuts preserve the existing movie and remain distinct across restart", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  await using f = await fixture();
  const app = await scenario(f, "movie-cuts");
  const stem = "A Fixture Film 2024 1080p";
  const request = (cut: string) => app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId, version: { cut } });
  const versions = () => app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id");
  await app.present([{ media: "movie", title: stem, path: stem+".mkv", file: "video.mkv", visible: true }]);
  const standard = (await request("normal")).request;
  await app.run();
  const before = versions();
  expect(before).toHaveLength(1);
  const title = stem+" Richard Donner Cut";
  await app.present([{ media: "movie", title, path: title+".mkv", file: "video.mkv", visible: true }]);
  const alternate = (await request("The Richard Donner Cut")).request;
  expect(alternate.targetId).not.toBe(standard.targetId);
  await app.run();
  expect(versions()).toHaveLength(2);
  expect(versions()).toContainEqual(before[0]);
  expect(new Set(versions().map(row => row[1])).size).toBe(2);
  expect(app.count("accepted")).toBe(2);
  expect((await request("Richard Donner Cut")).request.id).toBe(alternate.id);
  expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toHaveLength(2);
}, 45000);
