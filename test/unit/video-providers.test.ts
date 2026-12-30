import { expect, test } from "bun:test";
import { IndexerSearchError } from "@podible/application/providers";
import * as lifecycle from "../../src/worker/lifecycle/providers";
import { movieLibrary } from "../fixtures/movie-library";

test("a video fixture distinguishes a provider cooldown from no results and restores the worker after failure", async () => {
  const library = await movieLibrary();
  const original = lifecycle.providers;
  try {
    const run = async () => {
      using ports = library.providers();
      expect(() => library.providers()).toThrow("single fixture scope");
      const io = lifecycle.providers(library.context.getSettings(), "movie");
      expect(io.client).toBe(library.fixture.services.client);
      expect(await io.search("fixture")).toMatchObject({offers:[]});
      library.fixture.services.search = async () => ({
        offers: [], warnings: [], deferred: [{ provider:"fixture", retryAt:new Date(Date.now()+60000).toISOString() }],
      });
      await io.search("fixture");
    };
    await expect(run()).rejects.toBeInstanceOf(IndexerSearchError);
    expect(lifecycle.providers).toBe(original);
  } finally { await library.close(); }
});
