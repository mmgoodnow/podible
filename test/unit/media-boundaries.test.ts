import { expect, expectTypeOf, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import type { AcquisitionPlan } from "@podible/engine/acquisition";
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
    if (["db.ts", "db/lifecycle/installation.ts"].includes(file)) continue;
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
    expect(await Bun.file(path.join(src, file)).text()).toMatch(/\bactivateVerified(?:<[^\n]+>)?\(/);
  for (const file of ["media/publication.ts", "worker/publish-versions.ts"])
    expect(await Bun.file(path.join(src,file)).text()).toMatch(/\bpublishProjection(?:<[^\n]+>)?\(/);
  expect(await Bun.file(path.join(src,"worker/item-publication.ts")).exists()).toBe(false);
});

test("only the shared feed dispatcher commits acquisition receipts", async () => {
  const callers = [], writers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    for (const _ of source.matchAll(/\.consider\s*\(/g)) callers.push(file);
    if ([...source.matchAll(insert)].some(match => match[1] === "release_considerations")) writers.push(file);
  }
  expect(callers.sort()).toEqual(["worker/bindings/discovery.ts", "worker/feed-matching.ts"]);
  const binder = await Bun.file(path.join(src, "worker/bindings/discovery.ts")).text();
  expect(binder).toMatch(/turn\.transaction\(\(\) => inbox\.consider\([^)]*, jobId\)\)/);
  expect(writers).toEqual(["media/release-inbox.ts"]);
  for (const file of ["movies/feed.ts", "tv/feed.ts", "worker/book-feeds.ts"])
    expect(await Bun.file(path.join(src, file)).text()).toContain("return matchFeedItems");
});

test("only the shared acquisition reader supplies facts to the engine", async () => {
  for (const name of ["acquire", "video-plan", "book-operation", "acquisition-input"])
    expect(await Bun.file(path.join(src, "worker", name + ".ts")).exists(), name).toBe(false);

  expectTypeOf<Extract<AcquisitionPlan, { intent: "offers" }>>().not.toHaveProperty("ranking");
  const named = /\bimport\s*(?:type\s*)?\{([^{}]*)\}\s*from\s*["']@podible\/engine\/acquisition["']/g;
  const owners = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    expect(source, file).not.toMatch(/\b(?:bookFacts|bookInputs|movieInputs|tvInputs|orderedInputs|acquisitionInput)\b/);
    expect(source, file).not.toMatch(/\b(?:prepared|reviewedPage)\s*[<(]|\branking\s*[:(]/);
    if (/\bintent\s*:\s*["']offers["']/.test(source)) expect(file).toBe("worker/acquisition.ts");
    if (/\btransferSteps\s*\(/.test(source)) expect(file).toBe("worker/acquisition.ts");
    if (!source.includes("@podible/engine/acquisition")) continue;
    // A namespace or re-export could hide the page builder behind another name.
    expect(source.replace(named, ""), file).not.toContain("@podible/engine/acquisition");
    for (const [, names] of source.matchAll(named)) {
      expect(names, file).not.toMatch(/\b(?:prepared|reviewedPage|AcquisitionPage)\b/);
      if (/\bacquire\b/.test(names)) owners.push(file);
    }
  }
  expect(owners).toEqual(["worker/acquisition.ts"]);

  // Check the function, not just the module: a dispatcher over local planners is still four workflows.
  const source = await Bun.file(path.join(src, "worker/acquisition.ts")).text();
  const js = new Bun.Transpiler({ loader: "ts", target: "bun" }).transformSync(source);
  const reader = js.match(/export async function readAcquisition\b[^]*?\n}/)?.[0] ?? "";
  expect(reader.match(/\bacquire\(/g)).toHaveLength(1);
  expect(reader.match(/\btransferSteps\(/g)).toHaveLength(1);
  expect(source).not.toMatch(/\b(book|tv|movie|ordered|video)|\bin\s+(task|input|ctx)\b/i);
  expect(js.replace(reader, "")).not.toMatch(/\bacquire\(|\bintent: "offers"/);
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
  const selection = await Bun.file(path.join(src, "worker/video-selection.ts")).text();
  expect(selection).not.toMatch(/\b(?:discover|waitForIndexers|deferProvider)\s*\(/);
  expect(selection).not.toMatch(/\bdiscoverReleases\b/);
  expect(selection.match(/\bsearchSources\s*\(/g)).toHaveLength(1);
  expect(selection.match(/\bsearchRanked\s*\(/g)).toHaveLength(1);
  const discoveryOwners: string[] = [];
  const retirementOwners: string[] = [];
  const engineCalls: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\bdiscoverReleases\b/.test(source)) discoveryOwners.push(file);
    for (const [, name] of source.matchAll(/\b(drive|fulfill)\s*\(/g)) engineCalls.push(file + ":" + name);
    for (const _ of source.matchAll(/\bbeginRetirementPass\s*\(/g)) retirementOwners.push(file);
  }
  expect(discoveryOwners.sort()).toEqual(["worker/provider-step.ts", "worker/selection.ts"]);
  expect(retirementOwners).toEqual(["media/torrent-retirement-worker.ts"]);
  expect(engineCalls.sort()).toEqual(["worker/acquisition-operation.ts:drive", "worker/acquisition-operation.ts:fulfill"]);
  const shared = await Bun.file(path.join(src, "worker/selection.ts")).text();
  expect(shared.match(/\bdiscoverReleases\s*\(/g)).toHaveLength(1);
  expect(shared).toMatch(/export async function searchRanked\b[^]*?await discoverReleases\s*\(ctx,/);
  expect(await Bun.file(path.join(src,"worker/downloads.ts")).exists()).toBe(false);
  const downloads = await Bun.file(path.join(src, "worker/book-input.ts")).text();
  expect(downloads).not.toContain('resume({stage:"resume"');
  expect(downloads).not.toContain("observeTransfers");
  expect(downloads).not.toMatch(/\b(?:drive|advance)\s*\(/);
  expect(downloads).toContain("bookImportStages(");
  expect(downloads).not.toContain("createJob(");
  const imports = await Bun.file(path.join(src, "worker/imports.ts")).text();
  expect(imports).not.toMatch(/\b(?:processImportJob|resume|drive|advance|fulfill)\s*\(/);
  expect(downloads).toMatch(/return resume\(\{release,payload\},\{[^]*?\.\.\.bookImportStages\(ctx\.files,\{id,type:"import"\}\)/);
  const engine = await Bun.file(path.join(src,"../packages/engine/acquisition.ts")).text();
  expect(engine).not.toMatch(/\branking\s*\??\s*[:(]|\.ranking\b/);
  expect(engine).toMatch(/export function resume<[^]*?\):Inspection\s*\{\s*return \{intent:"inspect",source,/);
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
