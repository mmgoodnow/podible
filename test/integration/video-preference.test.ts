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
  { name: "codec despite an incorrect HEVC label", hevcOnly: true, label: "HEVC", outcome: "probe-reject" },
  { name: "language despite a Japanese label", version: { audioLanguage: "ja" }, label: "Japanese", outcome: "probe-reject" },
  { name: "required WEB without a source", webOnly: true, outcome: "probe-reject" },
  { name: "conflicting sources", label: "WEB-DL", member: "BluRay", outcome: "reject" },
  { name: "conflicting cuts", label: "Extended", member: "Directors.Cut", outcome: "reject" },
  { name: "a requested alternate without a cut label", version: { cut: "director" }, outcome: "reject" },
  { name: "normal with an explicit alternate", version: { cut: "normal" }, label: "Extended", outcome: "reject" },
  { name: "an excluded source", label: "CAM", outcome: "reject" },
];

for (const { name, label, member, version, webOnly, hevcOnly, outcome } of cases)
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
      expect(app.sql("SELECT event FROM lifecycle_engine_events WHERE event LIKE '%probe-codec%'").length).toBeGreaterThan(0);
    if (outcome === "ready") {
      expect(app.active()).toHaveLength(1);
      const facts = JSON.parse(String(app.sql("SELECT facts_json FROM movie_version_keys")[0]![0]));
      expect(facts).toMatchObject({ source: webOnly ? "web" : null, cut: version?.cut ?? "normal", videoCodec: "h264" });
      await request();
      expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toHaveLength(1);
    } else {
      expect(app.active()).toEqual([]);
      expect(app.count("plex")).toBe(0);
    }
  }, 45000);
