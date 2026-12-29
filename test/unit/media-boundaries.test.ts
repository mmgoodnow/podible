import { expect, expectTypeOf, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import { indexTitles } from "../../src/media/lifecycle-matching";
import { initializeApplication } from "../../src/db";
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
  using db = new Database(":memory:");
  const calls = [spyOn(db,"exec"), spyOn(db,"run"), spyOn(db,"query"), spyOn(db,"prepare")];
  initializeApplication(db);
  initializeApplication(db);
  const statements = calls.flatMap(call => call.mock.calls.map(args => String(args[0])));
  expect(statements.some(sql => /CREATE TABLE lifecycle_transfers/i.test(sql))).toBe(true);
  expect(statements.filter(sql => /\b(?:DROP|ALTER)\s+TABLE\b/i.test(sql))).toEqual([]);
  for (const root of [path.join(src, "db"), path.join(src, "../packages/lifecycle")]) {
    for await (const file of new Bun.Glob("**/*.{ts,sql}").scan(root)) {
      const source = await Bun.file(path.join(root, file)).text();
      expect(source, file).not.toContain("fixtures/");
    }
  }
});

test("only startup and upgrades can probe the lifecycle installation", async () => {
  const probes = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (["db.ts", "db/lifecycle/installation.ts", "db/operation-upgrade.ts"].includes(file)) continue;
    const source = await Bun.file(path.join(src, file)).text();
    if (/\b(?:requireCurrentInstallation|preCutoverSql|lifecycle_installation)\b/.test(source)) probes.push(file);
  }
  expect(probes).toEqual([]);
});

test("engine decisions do not import format workflows or application storage", async () => {
  const units = ["formats", "feed-routing", "download-lifecycle",
    "transfer-controls", "storage-paths", "file-inventory", "publication"];
  for (const file of [
    ...units.map(unit => "media/" + unit + ".ts"),
    ...["step", "apply", "offer", "receipts", "parts", "observation", "choices", "item", "feed", "activation", "rules", "retention", "retirement", "eviction"].map(unit => "../packages/engine/" + unit + ".ts"),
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
  expect(await Bun.file(path.join(src,"library/quality-state.ts")).exists()).toBe(false);
  expect(await Bun.file(path.join(src,"library/audio-editions.ts")).text()).not.toMatch(/\b(?:activateSelection|activateVerified|promoteLocal)\s*\(/);
  const books = await Bun.file(path.join(src, "runtime/persistence/engine-library.ts")).text();
  expect(books).toContain("activateBook(");
  for (const file of ["library/importer.ts", "library/scanner.ts", "media/publication.ts"])
    expect(await Bun.file(path.join(src, file)).text()).toMatch(/\bactivateVerified(?:<[^\n]+>)?\(/);
  expect(await Bun.file(path.join(src, "media/publication.ts")).text()).toContain("publishProjection");
  const driver = await Bun.file(path.join(src, "worker/lifecycle/driver.ts")).text();
  expect(driver).toContain("decide(state,input,work.project)");
  const gateway = await Bun.file(path.join(src, "../packages/lifecycle/engine-decision.ts")).text();
  expect(gateway).toMatch(/const decision=step\(state,input\);[\s\S]+commitEvent\(db,input,state,decision,next,grant,commit=>project\?\.\(decision,next,commit\)\)/);
  const host = await Bun.file(path.join(src, "worker/lifecycle/host.ts")).text();
  const projection = host.match(/project\(decision,next\) \{([\s\S]*?)\n    \},/)?.[1];
  for (const change of ["media.activate(", "media.register("]) {
    expect(projection).toContain(change);
    expect(host.split(change)).toHaveLength(2);
  }
  expect(await Bun.file(path.join(src, "worker/publish-versions.ts")).exists()).toBe(false);
  expect(await Bun.file(path.join(src,"worker/item-publication.ts")).exists()).toBe(false);
});

test("one gateway commits decisions and only the shared feed route delivers them to reserved owners", async () => {
  const owners: Record<string, string[]> = {};
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    for (const [, call] of source.matchAll(/\b(commitEvent|assignFeed|step|driveLifecycle|beginRetirementPass)\s*\(/g))
      if (call !== "step" || source.includes("@podible/engine/step")) (owners[call] ??= []).push(file);
    expect(source, file).not.toMatch(/\.consider\s*\(|\brecordFeedDecision\b|lifecycle_engine_feed_decisions/);
    expect(source, file).not.toMatch(/\b(?:RecentWorkMatches|create(?:Book|Movie|Tv)FeedMatcher|(?:book|movie|tv)FeedMatcher|rememberFeedMatch)\b/);
    if ([...source.matchAll(insert)].some(match => match[1] === "release_considerations"))
      expect(file).toBe("media/release-inbox.ts");
  }
  const route = "runtime/persistence/engine-feed.ts";
  const gateway = await Bun.file(path.join(src, "../packages/lifecycle/engine-decision.ts")).text();
  expect(owners.commitEvent).toBeUndefined();
  expect(gateway.match(/\bcommitEvent\s*\(/g)).toHaveLength(1);
  expect(gateway.match(/\bstep\s*\(/g)).toHaveLength(1);
  expect(owners.assignFeed).toEqual([route]);
  expect(owners.step).toBeUndefined();
  expect(owners.driveLifecycle.sort()).toEqual(["worker/bindings/lifecycle.ts", "worker/lifecycle/driver.ts"]);
  expect(owners.beginRetirementPass).toEqual(["media/torrent-retirement-worker.ts"]);
});

test("the reference lookup only sees titles, preserves ambiguity and respects word boundaries", () => {
  type Row = Parameters<typeof indexTitles>[0][number];
  expectTypeOf<keyof Row>().toEqualTypeOf<"id" | "title">();
  const find = indexTitles([{ id: "one", title: "Düne.1080p" }, { id: "two", title: "Dune Messiah" },
    { id: "three", title: "Sandunes" }]);
  expectTypeOf<Parameters<typeof find>>().toEqualTypeOf<[readonly string[]]>();
  expect(find(["Dune", "DÜNE"]).sort()).toEqual(["one", "two"]);
  expect(find(["Alias", "Dune Messiah"])).toEqual(["two"]);
  expect(find(["", "Unknown"])).toEqual([]);
});

test("media workflows share the attempt loop and screen registration checkpoints", async () => {
  for (const family of ["movies", "tv"]) {
    const files = new Bun.Glob("acquisition*.ts").scanSync(path.join(src,family));
    for (const file of files) {
      const source = await Bun.file(path.join(src,family,file)).text();
      expect(source).not.toMatch(/\b(?:drive|acquire|advance|fulfill|registerLibraryDownload|attachDownload|downloadDescriptor)\s*\(/);
      expect(source).not.toContain("searchPositions");
    }
    for (const phase of ["search","ports","import","publication","transfer"]) {
      expect(await Bun.file(path.join(src,family,"acquisition-"+phase+".ts")).exists()).toBe(false);
    }
  }
  for (const name of ["acquisition", "acquisition-operation", "acquisition-types", "book-input", "video-input",
    "video-selection", "selection", "imports", "book-feeds", "feed-matching", "work-feed", "downloads"])
    expect(await Bun.file(path.join(src, "worker", name + ".ts")).exists(), name).toBe(false);
  expect(await Bun.file(path.join(src, "../packages/engine/acquisition.ts")).exists()).toBe(false);
  const host = await Bun.file(path.join(src, "worker/lifecycle/driver.ts")).text();
  expect(host).not.toMatch(/\b(book|movie|tv|video|ordered|audiobook|ebook)\b/);
  expect(host).toContain('action.kind==="add"');
  expect(host).toContain('reason:"uncertain-effect"');
  const effects = await Bun.file(path.join(src, "worker/lifecycle/effects.ts")).text();
  for (const kind of ["search", "add", "reconcile", "observe-transfer", "inspect", "publish"])
    expect(effects).toContain('case "' + kind + '"');
  expect(await Bun.file(path.join(src,"worker/item-operation.ts")).exists()).toBe(false);
  expect(await Bun.file(path.join(src,"worker/media-adapters.ts")).exists()).toBe(false);
});

test("eviction policies cannot stage, remove or restore canonical media on their own", async () => {
  for (const file of ["retention-execution", "season-policy", "book-pressure"]) {
    const source = await Bun.file(path.join(src, "media", file + ".ts")).text();
    expect(source.includes("executeFileEviction(ctx,")).toBe(file === "retention-execution");
    expect(source).not.toMatch(/\b(?:stagingDirectory|evictionFiles|retentionProof|renameSync|linkSync)\s*\(/);
  }
  const callers: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\b(?:evictionFiles|stagingDirectory|retentionProof)\s*\(/.test(source)) callers.push(file);
  }
  expect(callers.sort()).toEqual([
    "media/eviction-files.ts", "media/eviction.ts", "media/retention-staging.ts",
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
