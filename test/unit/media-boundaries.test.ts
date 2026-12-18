import { expect, test } from "bun:test";
import path from "node:path";

const src = path.resolve(import.meta.dir, "../../src");

test("application code cannot read replay tables", async () => {
  const readers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\bworkflow_(runs|steps|events|signals)\b/.test(source)) readers.push(file);
  }
  expect(readers).toEqual([]);
});

test("installers build the current tables without a historical conversion", async () => {
  for (const root of [path.join(src, "db"), path.join(src, "../packages/lifecycle")]) {
    for await (const file of new Bun.Glob("**/*.{ts,sql}").scan(root)) {
      const source = await Bun.file(path.join(root, file)).text();
      expect(source, file).not.toMatch(/\bDROP\s+TABLE\b/i);
      expect(source, file).not.toMatch(/\bALTER\s+TABLE\b/i);
      expect(source, file).not.toContain("fixtures/cutover");
    }
  }
});

test("only startup and upgrades can probe the lifecycle installation", async () => {
  const probes = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (["db.ts", "db/schema.ts", "db/lifecycle/installation.ts"].includes(file)) continue;
    const source = await Bun.file(path.join(src, file)).text();
    if (/\b(?:requireCurrentInstallation|preCutoverSql|lifecycle_installation)\b/.test(source)) probes.push(file);
  }
  expect(probes).toEqual([]);
});

test("engine decisions do not import format workflows or application storage", async () => {
  const units = ["formats", "feed-identity", "download-lifecycle",
    "transfer-controls", "transfer-manager", "file-inventory", "publication"];
  for (const file of [
    ...units.map(unit => "media/" + unit + ".ts"),
    ...["acquisition", "parts", "observation", "choices", "item", "feed", "activation", "rules", "retention", "retirement", "eviction"].map(unit => "../packages/engine/" + unit + ".ts"),
  ]) {
    const source = await Bun.file(path.join(src, file)).text();
    const dependencies = [...source.matchAll(/(?:from\s+|import\s*\(\s*|import\s+)["']([^"']+)["']/g)]
      .map(match => match[1]!)
      .filter(name => /^\.\.\/(movies|tv|library|worker|repo)(?:[/.]|$)/.test(name));
    expect({ file, dependencies }).toEqual({ file, dependencies: [] });
  }
});

const insert = /(?:\b(?:insert(?:\s+or\s+\w+)?|replace)\s+into\s+|\.(?:insertInto|replaceInto)\s*\(\s*)["'`\[]?(\w+)/gi;
const releaseUpdate = /(?:\bupdate(?:\s+or\s+\w+)?\s+|\.updateTable\s*\(\s*)["'`\[]?(?:book_offers|releases)\b/i;

test("only inventory writes claims, the release store saves book releases and publication adapters promote", async () => {
  const claims: string[] = [], releases: string[] = [], promotions: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    const tables = new Set(Array.from(source.matchAll(insert), match => match[1]!.toLowerCase()));
    if (tables.has("asset_file_keys") || tables.has("managed_content_file_keys") || tables.has("asset_files") || tables.has("managed_content_files")) claims.push(file);
    if (tables.has("book_offers") || tables.has("releases") || releaseUpdate.test(source)) releases.push(file);
    if (/\.(?:stagePublication|selectVersion|promotePublication)\s*\(/.test(source)) promotions.push(file);
  }
  expect(claims).toEqual(["media/file-inventory.ts"]);
  expect(releases).toEqual(["db/lifecycle/book-attempts.ts"]);
  expect(promotions.sort()).toEqual(["movies/publication.ts", "tv/publication.ts"]);
  for (const file of promotions) expect(await Bun.file(path.join(src, file)).text()).toContain("publishToPlex(");
  for (const file of ["library/quality-state.ts","library/audio-editions.ts"])
    expect(await Bun.file(path.join(src,file)).text()).toContain("activateSelection(");
  for (const file of ["library/importer.ts", "media/publication.ts"])
    expect(await Bun.file(path.join(src, file)).text()).toMatch(/\bactivateVerified(?:<boolean>)?\(/);
  expect(await Bun.file(path.join(src, "worker/item-publication.ts")).text()).toContain("prepareActivation(");
});

test("only the shared feed dispatcher commits acquisition receipts", async () => {
  const callers = [], writers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\breleaseInbox\.consider\s*\(/.test(source)) callers.push(file);
    if ([...source.matchAll(insert)].some(match => match[1] === "release_considerations")) writers.push(file);
  }
  expect(callers).toEqual(["worker/feed-matching.ts"]);
  expect(writers).toEqual(["media/release-inbox.ts"]);
  for (const file of ["movies/feed.ts", "tv/feed.ts", "worker/book-feeds.ts"])
    expect(await Bun.file(path.join(src, file)).text()).toContain("return matchFeedItems");
});

test("media workflows share the attempt loop and screen registration checkpoints", async () => {
  for (const file of ["movies/acquisition.ts", "tv/acquisition.ts", "worker/acquire.ts", "worker/item-operation.ts"]) {
    const source = await Bun.file(path.join(src, file)).text();
    expect(source).toContain("yield discover({");
    expect(source).not.toMatch(/\b(?:drive|acquire)\s*\(/);
    expect(source).not.toContain("searchPositions");
    expect(source).not.toMatch(/\brestore\s*\(|\bresumeAfter\b/);
    expect(source).not.toMatch(/\badvance\s*\(/);
    expect(source).not.toContain("registerLibraryDownload(");
    if (!file.startsWith("worker/")) {
      const search = await Bun.file(path.join(src, file.replace("acquisition.ts", "acquisition-search.ts"))).text();
      expect(search).toContain("choices.choose(");
      expect(search).not.toMatch(/\b(discover|waitForIndexers|restoreChoice|searchSources)\s*\(/);
      const transfer = await Bun.file(path.join(src, file.replace("acquisition.ts", "acquisition-transfer.ts"))).text();
      expect(transfer).toContain("attachDownload(ctx,");
      expect(transfer).toContain("downloadDescriptor(ctx,");
      expect(transfer).not.toContain("registerLibraryDownload(");
    }
  }
  const downloads = await Bun.file(path.join(src, "worker/downloads.ts")).text();
  expect(downloads).toContain('yield resume({stage:"resume"');
  expect(downloads).not.toMatch(/\b(?:drive|advance)\s*\(/);
  expect(downloads).toContain("bookImportStages(");
  expect(downloads).not.toContain("createJob(");
  expect(await Bun.file(path.join(src, "worker/imports.ts")).text()).toContain('advance({stage:"inspect",ports:bookImportStages(');
});

test("eviction policies cannot stage, remove or restore canonical media on their own", async () => {
  for (const file of ["retention-execution", "tv-retention-execution"]) {
    const source = await Bun.file(path.join(src, "media", file + ".ts")).text();
    expect(source).toContain("executeFileEviction(ctx,");
    expect(source).not.toMatch(/\b(?:stagingDirectory|evictionFiles|retentionProof|renameSync|linkSync)\s*\(/);
  }
  const callers: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\b(?:evictionFiles|stagingDirectory|retentionProof)\s*\(/.test(source)) callers.push(file);
  }
  expect(callers.sort()).toEqual([
    "media/eviction-files.ts", "media/eviction.ts", "media/retention-staging.ts", "worker/maintenance-operation.ts",
  ]);
});

test("only execution adapters import Reflow", async () => {
  const adapters = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/(?:from\s+|import\s*\(\s*|require\s*\(\s*|import\s+)["']reflow-ts(?:\/|["'])/.test(source))
      adapters.push(file);
  }
  expect(adapters.sort()).toEqual([]);
});

test("the shipped worker has no replay dependency and media code cannot browse administrative tables", async () => {
  const manifest = await Bun.file(path.join(src, "../package.json")).json();
  expect(Object.keys(manifest.dependencies)).not.toContain("reflow-ts");
  for (const name of new Bun.Glob("**/*.ts").scanSync(src)) {
    const source = await Bun.file(path.join(src, name)).text();
    expect(source).not.toMatch(/reflow-ts|\bwipeDatabase\s*\(/);
    if (/^(?:worker|library|movies|tv|media)\//.test(name))
      expect(source).not.toMatch(/\.readAdminTable\(|\.admin\.readTable/);
  }
});
