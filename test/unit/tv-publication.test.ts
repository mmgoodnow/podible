import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { previousPublications } from "../fixtures/previous-publications";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { BooksRepo } from "../../src/repo";
import { adoptContentFile } from "../../src/media/content-store";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { PlexTvLibrary } from "../../src/tv/plex";
import { publishTvVersion, reconcileTvView, tvRoots, tvViewEntries, type TvPublishedFile } from "../../src/tv/publication";
import type { TvCatalogEntry } from "../../src/tv/types";
import { executionDiagnostics, withExecutionEffects } from "../../src/runtime/execution-effects";

const catalog: TvCatalogEntry = {
  key: "anidb:11826", tvdbId: 307375, tmdbId: null, title: "Anime / Sequel", aliases: [], year: 2019, anime: true,
  source: "fixture:explicit-work-map", relations: [],
  episodes: [201, 202, 203, 204].map((id, index) => ({
    key: `tvdb:${id}`, title: `Anime episode ${index + 1}`, airDate: "2019-01-01", runtimeMinutes: 24,
    numbering: [
      { scheme: "anidb:episode", season: 1, episode: index + 1, absolute: index + 1, source: "anidb:11826:mapping" },
      { scheme: "tvdb:aired", season: index === 3 ? 3 : 2, episode: index === 3 ? 1 : index + 1, absolute: 13 + index, source: "tvdb:307375:aired" },
    ],
  })),
};

async function setup() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-publication-")));
  const db = new Database(path.join(root, "app.sqlite"));
  runMigrations(db);
  const repo = new BooksRepo(db);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "tv-publication", username: "viewer", isAdmin: false });
  const request = repo.tv.request(user.id, catalog, defaultVideoQualityPolicy, catalog.episodes.map((ep) => ep.key));
  const roots = tvRoots(root, "/data/views/plex/tv");
  await prepareVideoStorage(repo, roots.contentRoot);
  const sourceRoot = path.join(root, "downloads");
  await fs.mkdir(sourceRoot);
  const makeVersion = async (coverage: number[][]) => {
    const acquisition = repo.tv.startAcquisition(request.targetId, "initial", (id) =>
      repo.createJob({ type: "tv_acquire", payload: { acquisitionId: id } }).id, request.requestId).acquisition;
    const files = [];
    for (const episodeIds of coverage) {
      const fileId = randomUUID();
      const bytes = Buffer.from(`verified TV content ${fileId}`);
      const sourcePath = path.join(sourceRoot, `${fileId}.mkv`);
      await fs.writeFile(sourcePath, bytes);
      const stored = await adoptContentFile({ contentRoot: roots.contentRoot, sourceRoot, sourcePath, fileId, expectedSize: bytes.length });
      files.push({ ...stored, probe: { verified: true }, episodeIds });
    }
    const versionId = repo.tv.recordVersion(acquisition.id, { identityVerified: true }, files);
    repo.tv.finishAcquisition(acquisition.id);
    return versionId;
  };
  return { root, roots, db, repo, request, makeVersion, close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

const verifiedLibrary = { scan: async () => {}, verify: async () => true };

test.each(["old","converted"])("TV view enumeration uses one data query and keeps staged files separate from recovery scope (%s)", async storage => {
  const s = await setup();
  try {
    if (storage === "converted") convertApplication(s.db);
    const [one, two, three] = s.request.episodeIds;
    const old = await s.makeVersion([[one!, two!]]);
    await publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: old, library: verifiedLibrary });
    const pending = await s.makeVersion([[three!]]);
    s.repo.tv.stagePublication(s.request.targetId, pending);
    const original = s.db.query.bind(s.db);
    const queries: string[] = [];
    s.db.query = ((...args: Parameters<Database["query"]>) => { queries.push(args[0]); return original(...args); }) as Database["query"];
    expect(tvViewEntries(s.repo.tv, s.roots).map(entry => entry.relativePath)).toEqual([
      `Anime Sequel (2019) {tvdb-307375}/Season 02/Anime Sequel - S02E01-E02 - t${s.request.targetId}v${old}.mkv`,
      `Anime Sequel (2019) {tvdb-307375}/Season 02/Anime Sequel - S02E03 - t${s.request.targetId}v${pending}.mkv`,
    ]);
    // Check raw selections before rendering, including those an inner join
    // could hide. Both checks are fixed cost in round trips, not per file.
    const data = queries.filter(sql => !/FROM (sqlite_schema|lifecycle_installation)\b/.test(sql));
    if (storage === "converted") expect(data.shift()).toContain("SELECT 1 FROM lifecycle_publications p");
    expect(data).toHaveLength(1);
    expect(data[0]).toContain("wanted_files");
    expect(queries.length).toBeLessThanOrEqual(storage === "converted" ? 4 : 3);
    expect(tvViewEntries(s.repo.tv, s.roots, { targetId: s.request.targetId, includeStaged: false })).toHaveLength(1);
    expect(tvViewEntries(s.repo.tv, s.roots, { targetId: s.request.targetId + 1, includeStaged: true })).toEqual([]);

    // Fail closed if an inconsistent selection ever leaves half of a combined file active.
    if (storage === "converted") s.db.run("DELETE FROM lifecycle_publications WHERE item_id=? AND status='active'",[`tv:${s.request.targetId}:${two}`]);
    else s.db.query("DELETE FROM tv_active_episodes WHERE target_id=? AND episode_id=?").run(s.request.targetId, two!);
    expect(() => tvViewEntries(s.repo.tv, s.roots)).toThrow("Cannot partially replace a combined episode file");
  } finally { await s.close(); }
});

test.each(["old","converted"])("a catalog rename cannot inherit Plex verification for the previous path (%s)", async storage => {
  const s = await setup();
  try {
    if (storage === "converted") convertApplication(s.db);
    const {targetId,episodeIds:[first]} = s.request;
    const versionId = await s.makeVersion([[first!]]);
    const repo = s.repo.tv;
    await expect(publishTvVersion({repo,roots:s.roots,targetId,versionId,library:{
      async scan() {},
      async verify(_,files) {
        expect(files[0]!.serverPath).not.toContain("Renamed");
        repo.upsertEntry({...catalog,title:"Renamed"});
        return true;
      },
    }})).rejects.toThrow("Publication changed");
    expect(repo.activeEpisodes(targetId)).toEqual([]);
    expect(repo.publications()).toHaveLength(1);
    await publishTvVersion({repo,roots:s.roots,targetId,versionId,library:{
      async scan() {},
      async verify(_,files) { return files.length === 1 && files[0]!.serverPath.includes("Renamed"); },
    }});
    expect(repo.activeEpisodes(targetId)).toEqual([{episode_id:first,version_id:versionId}]);
  } finally { await s.close(); }
});

test("Plex verification cannot authorize a different episode restaged from the same pack", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const { targetId,episodeIds } = s.request;
    const [first,second] = episodeIds;
    const versionId = await s.makeVersion([[first!],[second!]]);
    const repo = s.repo.tv;
    let wanted = first!;
    await expect(publishTvVersion({ repo,roots:s.roots,targetId,versionId,wanted:() => [wanted],library:{
      async scan() {},
      async verify(_,files) {
        expect(files.flatMap(f => f.episodes.map(e => e.id))).toEqual([first!]);
        repo.abortPublication(targetId,versionId);
        repo.stagePublication(targetId,versionId,0,[second!]);
        wanted = second!;
        return true;
      },
    }})).rejects.toThrow("Staged episodes changed during verification");
    expect(repo.stagedVersion(versionId).episodeIds).toEqual([second!]);
    expect(repo.activeEpisodes(targetId)).toEqual([]);
    expect(repo.target(targetId)?.revision).toBe(0);
  } finally { await s.close(); }
});

test("a replacement during reconciliation stays staged and is never sent for verification", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const { targetId,episodeIds:[first,second] } = s.request;
    const versionId = await s.makeVersion([[first!],[second!]]);
    const repo = s.repo.tv;
    let checked = false;
    await expect(publishTvVersion({repo,roots:s.roots,targetId,versionId,wanted:() => [first!],
      onReconcile() {
        repo.abortPublication(targetId,versionId);
        repo.stagePublication(targetId,versionId,0,[second!]);
      },
      library:{ async scan() {}, async verify() { checked = true; return true; } },
    })).rejects.toThrow("Staged episodes changed during reconciliation");
    expect(checked).toBe(false);
    expect(repo.stagedVersion(versionId).episodeIds).toEqual([second!]);
    expect(repo.activeEpisodes(targetId)).toEqual([]);
  } finally { await s.close(); }
});

test("a revision 10 subset cannot stand in for an approved full season", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const { targetId,episodeIds:[first,second] } = s.request;
    const versionId = await s.makeVersion([[first!],[second!]]);
    const repo = s.repo.tv;
    repo.stagePublication(targetId,versionId,0,[first!]);
    previousPublications(s.db);
    s.db.run("UPDATE lifecycle_installation SET revision=10");
    upgradeInstallation(s.db);
    await expect(publishTvVersion({repo,roots:s.roots,targetId,versionId,library:verifiedLibrary,
      guard:{ expectedRevision:0, validate() {}, async verifyRoster() { return true; } },
    })).rejects.toThrow("entire staged pack");
    expect(repo.activeEpisodes(targetId)).toEqual([]);
    expect(repo.target(targetId)?.revision).toBe(0);
  } finally { await s.close(); }
});

test("withdrawal cannot turn a combined file into a single episode", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const [one,two] = s.request.episodeIds;
    const version = await s.makeVersion([[one!,two!]]);
    expect(() => s.repo.tv.stagePublication(s.request.targetId,version,undefined,[two!])).toThrow("combined episode");
    expect(s.repo.tv.publications()).toEqual([]);
    expect(tvViewEntries(s.repo.tv,s.roots)).toEqual([]);
  } finally { await s.close(); }
});

test("publication diagnostics distinguish a real Plex verification wait from view reconciliation", async () => {
  const s = await setup();
  let release!: () => void, entered!: () => void;
  const hold = new Promise<void>(resolve => { release = resolve; });
  const verifying = new Promise<void>(resolve => { entered = resolve; });
  let pending: Promise<void> | undefined;
  try {
    const versionId = await s.makeVersion([[s.request.episodeIds[0]!]]);
    pending = withExecutionEffects({ jobId: 1, runId: "publication-fixture", stepName: "publish", signal: new AbortController().signal }, async () => {
      await publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId,
        library: { scan: async () => {}, verify: async () => { entered(); await hold; return true; } } });
      expect(executionDiagnostics().find(effect => effect.runId === "publication-fixture")?.phases.at(-1)?.name).toBe("publication:complete");
    });
    await verifying;
    const phases = executionDiagnostics().find(effect => effect.runId === "publication-fixture")!.phases;
    expect(phases.map(phase => phase.name)).toEqual(["publication:mutex-wait", "publication:stage", "publication:reconcile", "publication:scan", "publication:verify"]);
    expect(phases.slice(0, -1).every(phase => phase.finishedAt !== undefined)).toBe(true);
    expect(phases.at(-1)?.finishedAt).toBeUndefined();
    release(); await pending;
  } finally { release(); await pending; await s.close(); }
});

test("Plex TV requires exact episode GUID plus path, not matching anime/absolute or aired ordinals", async () => {
  const s = await setup();
  try {
    const entry = s.repo.tv.entry(s.request.entryId)!;
    const episodes = entry.episodes.slice(0, 2);
    const serverPath = "/data/views/plex/tv/Anime/Season 02/Anime - S02E01-E02.mkv";
    let leaves: unknown[] = [];
    const routes: string[] = [];
    const plex = new PlexTvLibrary({ url: "http://plex.invalid", token: "fixture-only", sectionId: "3" }, (async (input) => {
      const url = new URL(String(input));
      routes.push(url.pathname);
      if (url.pathname === "/library/sections/3/all")
        return Response.json({ MediaContainer: { Metadata: [{ ratingKey: "show", Guid: [{ id: "tvdb://307375" }] }] } });
      if (url.pathname === "/library/metadata/show/allLeaves")
        return Response.json({ MediaContainer: { Metadata: leaves } });
      throw new Error(`Unexpected Plex GET ${url.pathname}`);
    }) as typeof fetch);
    const leaf = (id: string, file = serverPath, parentIndex = 1, index = 13) => ({
      ratingKey: id, parentIndex, index, Guid: [{ id: `tvdb://${id}` }], Media: [{ Part: [{ file }] }],
    });
    const files: TvPublishedFile[] = [{ serverPath, episodes }];
    leaves = [leaf("201"), leaf("202", serverPath, 1, 14)];
    expect(await plex.verify(entry, files)).toBe(true);
    leaves = [leaf("999", serverPath, 2, 1), leaf("202", serverPath, 2, 2)];
    expect(await plex.verify(entry, files)).toBe(false);
    leaves = [leaf("201", `${serverPath}.wrong`), leaf("202")];
    expect(await plex.verify(entry, files)).toBe(false);
    leaves = [leaf("201")];
    expect(await plex.verify(entry, files)).toBe(false);
    expect(routes.every((route) => route === "/library/sections/3/all" || route === "/library/metadata/show/allLeaves")).toBe(true);
  } finally { await s.close(); }
});

test("Plex TV narrows large shows by season but falls back when it cannot prove an exact match", async () => {
  const s = await setup();
  try {
    const entry = s.repo.tv.entry(s.request.entryId)!;
    const episode = entry.episodes[0]!;
    entry.episodes = Array.from({ length: 201 }, (_, index) => ({ ...episode, key: `episode-${index}` }));
    const serverPath = "/data/views/plex/tv/Anime/Season 02/Anime - S02E01.mkv";
    const leaf = (id: string, file: string, season: number) => ({
      ratingKey: id, parentIndex: season, index: 1,
      Guid: [{ id: `tvdb://${id}` }], Media: [{ Part: [{ file }] }],
    });
    const list = (Metadata: unknown[]) => Response.json({ MediaContainer: { Metadata } });
    let seasonResult = () => list([leaf("201", serverPath, 2)]);
    let wholeShowResult = () => list([leaf("201", serverPath, 7)]);
    const routes: string[] = [];
    const plex = new PlexTvLibrary({ url: "http://plex.invalid", token: "fixture-only", sectionId: "3" }, (async (input) => {
      const route = new URL(String(input)).pathname;
      routes.push(route);
      switch (route) {
        case "/library/sections/3/all": return list([{ ratingKey: "show", Guid: [{ id: "tvdb://307375" }] }]);
        case "/library/metadata/show/children": return list([{ ratingKey: "season", index: 2 }]);
        case "/library/metadata/season/children": return seasonResult();
        case "/library/metadata/show/allLeaves": return wholeShowResult();
        default: throw new Error(`Unexpected Plex GET ${route}`);
      }
    }) as typeof fetch);
    const files: TvPublishedFile[] = [{ serverPath, episodes: [episode] }];
    expect(await plex.verify(entry, files)).toBe(true);
    expect(routes.splice(0)).toEqual([
      "/library/sections/3/all", "/library/metadata/show/children", "/library/metadata/season/children",
    ]);

    seasonResult = () => list([leaf("999", serverPath, 2), leaf("201", `${serverPath}.wrong`, 2)]);
    expect(await plex.verify(entry, files)).toBe(true);
    expect(routes.splice(0).at(-1)).toBe("/library/metadata/show/allLeaves");

    wholeShowResult = () => list([leaf("999", serverPath, 2)]);
    expect(await plex.verify(entry, files)).toBe(false);
    expect(routes.splice(0).at(-1)).toBe("/library/metadata/show/allLeaves");

    seasonResult = () => new Response(null, { status: 404 });
    wholeShowResult = () => list([leaf("201", serverPath, 7)]);
    expect(await plex.verify(entry, files)).toBe(true);
    expect(routes.at(-1)).toBe("/library/metadata/show/allLeaves");
  } finally { await s.close(); }
});

test("publication replay after promotion keeps owned bytes and finishes exactly one available event", async () => {
  const s = await setup();
  try {
    const [one] = s.request.episodeIds;
    const old = await s.makeVersion([[one!]]);
    await publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: old, library: verifiedLibrary });
    const oldView = tvViewEntries(s.repo.tv, s.roots)[0]!;
    const oldLink = path.join(s.roots.viewRoot, oldView.relativePath);
    const oldBytes = await fs.readFile(oldView.contentPath);
    const next = await s.makeVersion([[one!]]);
    let interrupted = false;
    await expect(publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: next, library: verifiedLibrary,
      assertActive: () => {
        if (!interrupted && s.repo.tv.activeEpisodes(s.request.targetId).some((ep) => ep.version_id === next)) {
          interrupted = true;
          throw new Error("crash after TV promotion");
        }
      },
    })).rejects.toThrow("crash after TV promotion");
    expect(s.repo.tv.publications()).toHaveLength(1);
    expect(await fs.readFile(oldLink)).toEqual(oldBytes);
    await publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: next, library: verifiedLibrary });
    expect(s.repo.tv.publications()).toEqual([]);
    expect(s.repo.tv.target(s.request.targetId)!.revision).toBe(2);
    const current = tvViewEntries(s.repo.tv, s.roots)[0]!;
    expect((await fs.lstat(path.join(s.roots.viewRoot, current.relativePath))).isSymbolicLink()).toBe(true);
    expect(await fs.realpath(path.join(s.roots.viewRoot, current.relativePath))).toBe(current.contentPath);
    await expect(fs.lstat(oldLink)).rejects.toMatchObject({ code: "ENOENT" });
    expect(await fs.readFile(oldView.contentPath)).toEqual(oldBytes);
    expect(s.repo.tv.events(s.request.targetId).filter((event) => event.stage === "available")).toHaveLength(2);
    expect(s.db.query("SELECT COUNT(*) AS n FROM tv_versions").get()).toEqual({ n: 2 });
  } finally { await s.close(); }
});

test("multi-episode view rejects partial replacement and safely replaces complete file coverage", async () => {
  const s = await setup();
  try {
    const [one, two] = s.request.episodeIds as [number, number];
    const old = await s.makeVersion([[one, two]]);
    await publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: old, library: verifiedLibrary });
    const original = tvViewEntries(s.repo.tv, s.roots)[0]!;
    expect(original.relativePath).toContain("Season 02/");
    expect(original.relativePath).toContain("S02E01-E02");
    const oldLink = path.join(s.roots.viewRoot, original.relativePath);
    const partial = await s.makeVersion([[one]]);
    await expect(publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: partial, library: verifiedLibrary }))
      .rejects.toThrow("partially invalidate");
    expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([{ episode_id: one, version_id: old }, { episode_id: two, version_id: old }]);
    expect(s.repo.tv.target(s.request.targetId)!.revision).toBe(1);
    expect(await fs.realpath(oldLink)).toBe(original.contentPath);
    s.repo.tv.abortPublication(s.request.targetId, partial);
    await reconcileTvView(s.repo.tv, s.roots);
    expect(tvViewEntries(s.repo.tv, s.roots)).toHaveLength(1);
    const complete = await s.makeVersion([[one], [two]]);
    await publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: complete, library: verifiedLibrary });
    expect(s.repo.tv.activeEpisodes(s.request.targetId).every((ep) => ep.version_id === complete)).toBe(true);
    expect(tvViewEntries(s.repo.tv, s.roots)).toHaveLength(2);
    await expect(fs.lstat(oldLink)).rejects.toMatchObject({ code: "ENOENT" });
    expect((await fs.stat(original.contentPath)).isFile()).toBe(true);
  } finally { await s.close(); }
});

test("noncontiguous and cross-season multi-episode projections fail closed before Plex or symlink changes", async () => {
  const s = await setup();
  try {
    const [one, , three, four] = s.request.episodeIds as [number, number, number, number];
    const old = await s.makeVersion([[one]]);
    await publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: old, library: verifiedLibrary });
    const before = tvViewEntries(s.repo.tv, s.roots);
    let scans = 0;
    const library = { scan: async () => { scans++; }, verify: async () => true };
    for (const coverage of [[one, three], [one, four]]) {
      const id = await s.makeVersion([coverage]);
      await expect(publishTvVersion({ repo: s.repo.tv, roots: s.roots, targetId: s.request.targetId, versionId: id, library }))
        .rejects.toThrow("contiguous provider episodes");
      expect(s.repo.tv.activeEpisodes(s.request.targetId)).toEqual([{ episode_id: one, version_id: old }]);
      s.repo.tv.abortPublication(s.request.targetId, id);
    }
    expect(scans).toBe(0);
    expect(tvViewEntries(s.repo.tv, s.roots)).toEqual(before);
    expect(await fs.realpath(path.join(s.roots.viewRoot, before[0]!.relativePath))).toBe(before[0]!.contentPath);
  } finally { await s.close(); }
});
