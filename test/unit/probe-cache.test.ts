import { expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { bindProbeCache, getDurationSeconds, getProbeFailures, probeData } from "../../src/media/probe-cache";

test("probe results follow the owning library, not the default database or last worker", () => {
  using first = openDatabase(":memory:"), second = openDatabase(":memory:");
  const a = new BooksRepo(first), b = new BooksRepo(second);
  const key = "probe_cache_v1";
  const cached = {file:"same.mp3",mtimeMs:42};
  a.setJsonState(key,[{...cached,data:{duration:30}}]);
  b.setJsonState(key,[{...cached,data:{duration:60}}]);
  try {
    bindProbeCache(a);
    expect(getDurationSeconds(cached.file,42)).toBe(30);
    bindProbeCache(b);
    expect(getDurationSeconds(cached.file,42)).toBe(60);
    expect(probeData("/nonexistent/missing-fixture.mp3",42)).toBeNull();
    expect(b.getJsonState(key)).toHaveLength(2);
    expect(a.getJsonState(key)).toHaveLength(1);
    bindProbeCache();
    expect(getProbeFailures()).toEqual([]);
  } finally {
    bindProbeCache();
  }
});
