import { expect, spyOn, test } from "bun:test";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";

for (const condition of ["resolution", "codec", "language", "source", "cut"] as const)
  test("movie acquisition verifies requested " + condition + " against the actual file", async () => {
    using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
    await using f = await fixture();
    const policy = f.settings.movies.qualityPolicy;
    if (condition === "codec") policy.allowedCodecs = ["hevc"];
    if (condition === "source") policy.tiers = [{ source: "web", resolution: 1080 }];
    const app = await scenario(f, "movie-" + condition);
    const title = "A Fixture Film 2024 WEB 1080p HEVC Japanese Director";
    await app.present([{ media: "movie", title, path: title + ".mkv", file: "video.mkv", visible: true }]);
    const version = condition === "language" ? { audioLanguage: "ja" } :
      condition === "cut" ? { cut: "director" } : { resolution: 1080 };
    const request = () => app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId, version });
    await request();
    await app.run();
    expect(app.count("accepted")).toBe(1);
    expect(app.sql("SELECT event FROM lifecycle_engine_events WHERE event LIKE '%probe-codec%'").length).toBeGreaterThan(0);
    if (condition === "resolution") {
      expect(app.active()).toHaveLength(1);
      await request();
      expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toHaveLength(1);
    } else {
      expect(app.active()).toEqual([]);
      expect(app.count("plex")).toBe(0);
    }
  }, 45000);
