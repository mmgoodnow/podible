import { forStateWrite } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { bindProbeCache, getDurationSeconds, getProbeFailures, probeData } from "../../src/media/probe-cache";

test("probe results follow the owning library, not the default database or last worker", () => {
  using first = openDatabase(":memory:"), second = openDatabase(":memory:");
  const a = testStores(first), b = testStores(second);
  const key = "probe_cache_v1";
  const cached = {file:"same.mp3",mtimeMs:42};
  a.settings.setJsonState(key,[{...cached,data:{duration:30}}]);
  b.settings.setJsonState(key,[{...cached,data:{duration:60}}]);
  try {
    bindProbeCache(forStateWrite(a));
    expect(getDurationSeconds(cached.file,42)).toBe(30);
    bindProbeCache(forStateWrite(b));
    expect(getDurationSeconds(cached.file,42)).toBe(60);
    expect(probeData("/nonexistent/missing-fixture.mp3",42)).toBeNull();
    expect(b.settings.getJsonState(key)).toHaveLength(2);
    expect(a.settings.getJsonState(key)).toHaveLength(1);
    bindProbeCache();
    expect(getProbeFailures()).toEqual([]);
  } finally {
    bindProbeCache();
  }
});
