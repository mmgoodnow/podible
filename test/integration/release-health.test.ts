import { registrations } from "../../src/runtime/lifecycle-readers";
import { videoClock, videoProviders } from "../fixtures/video-providers";
import { accepts } from "@podible/engine/values/preference";
import { forMovieAdmission, forReportConfirmedReleaseNuke } from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { videoProfile, videoTerms } from "@podible/video/quality";
import { expect, spyOn, test } from "bun:test";
import { OperationStore } from "../../src/db/operations";
import { LostLease } from "../../src/runtime/lease";
import { promises as fs } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { openDatabase } from "../../src/db";
import type { JobRow } from "../../src/app-types";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { feedTask } from "../fixtures/feed-worker";
import type { ReleaseOffer } from "../../src/media/offers";
import { defaultVideoQualityPolicy, type VideoQualityPolicy } from "@podible/video/quality";
import {
  canReplaceConfirmedNuke, reportConfirmedReleaseNuke,
} from "../../src/media/release-health";
import { createFixtureMovieServices, fixtureMovie, fixtureFacts } from "../fixtures/movie-services";

async function setup(policy: VideoQualityPolicy = defaultVideoQualityPolicy) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(tmpdir(), "release-health-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db);
  const settings = defaultSettings();
  Object.assign(settings.movies, { managedRoot: root, plexViewPath: "/data/views/plex/movies" });
  repo.settings.updateSettings(settings);
  const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader", isAdmin: false });
  const request = repo.movies.request(user.id, fixtureMovie, policy);
  const fixture = createFixtureMovieServices(root);
  const clock = videoClock(db);
  const context = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog: () => {}, movieServices: fixture.services, downloadNetworkAvailable:async()=>true };
  const run = async (acquisitionId:number, host:Parameters<typeof operationDispatcher>[0]=context, stalled?:string|null, untilPublication=false) => {
    const id="acquisition:movie:"+acquisitionId;
    using ports = videoProviders({ movie: fixture.services });
    const tick=operationDispatcher(host);
    for (let turn=0; turn<50; turn++) {
      const state=repo.operations.get(id);
      if (!state) throw Error("Missing movie acquisition timer");
      if (state.status==="done") return;
      if (state.status==="waiting") {
        const {wake} = JSON.parse(state.state_json!);
        if (untilPublication && wake==="publication-poll") return;
        if (wake !== "transfer-poll") throw Error("Waiting for "+wake);
        if (stalled) {
          // The fixture advances client time by one second per poll,
          // independently of the scheduler clock.
          fixture.downloads.get(stalled)!.polls+=3600;
          stalled=undefined;
        }
        clock.advance();
      }
      if (!await tick()) throw Error("Movie acquisition stopped at "+state.status);
    }
    throw Error("Movie acquisition never completed");
  };
  const initial = async (width = 1920, afterStall=false) => {
    const stalled=afterStall ? fixture.addOffer("stalled-before-original",1920,true) : undefined;
    const offer = fixture.addOffer("original", width);
    const acquisition = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
    await run(acquisition.id,context,stalled?.infoHash);
    const versionId = repo.movies.target(request.targetId)!.active_version_id!;
    const file = repo.movies.version(versionId)!.files[0];
    const source = repo.movies.downloads(request.targetId).find((entry) => entry.offer_key === "original")!;
    return { versionId, source, offer, file: path.join(root, "objects", file.relativePath) };
  };
  const report = (sourceTorrentId: number, reason = "Trusted tracker release report: corrupt final scene", reportId = randomUUID()) =>
    reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(repo), { reportId, sourceTorrentId, reason }, admin.id);
  const links = async (directory = path.join(root, "views/plex/movies")): Promise<string[]> => {
    const result: string[] = [];
    for (const entry of await fs.readdir(directory, { withFileTypes: true })) {
      const file = path.join(directory, entry.name);
      if (entry.isDirectory()) result.push(...await links(file));
      else if (entry.isSymbolicLink()) result.push(await fs.realpath(file));
    }
    return result;
  };
  return { root, db, repo, admin, user, request, fixture, context, initial, report, run, links,
    close: async () => { clock[Symbol.dispose](); db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

async function publishUnrelated(s: Awaited<ReturnType<typeof setup>>) {
  const request = s.repo.movies.request(s.user.id,
    { ...fixtureMovie, tmdbId: fixtureMovie.tmdbId + 1, title: "Unrelated Healthy Film", originalTitle: "Unrelated Healthy Film" }, defaultVideoQualityPolicy);
  s.fixture.clearOffers();
  const offer = s.fixture.addOffer("unrelated-healthy", 1920, false, undefined, "Unrelated Healthy Film 2024 1080p WEB");
  const acquisition = queueMovieAcquisition(forMovieAdmission(s.repo), request.targetId, "initial").acquisition;
  await s.run(acquisition.id);
  const versionId = s.repo.movies.target(request.targetId)!.active_version_id!;
  const file = path.join(s.root, "objects", s.repo.movies.version(versionId)!.files[0].relativePath);
  return { request, versionId, offer, file };
}

function ingestRepairOffer(s: Awaited<ReturnType<typeof setup>>, offer: ReleaseOffer) {
  const now = new Date().toISOString();
  s.repo.releaseInbox.ensureFeed("nuke-repair-rss", "Fixture", "movie", now);
  return s.repo.releaseInbox.ingest("nuke-repair-rss", [{
    title: offer.title, provider: offer.provider, mediaType: "movie", sizeBytes: offer.sizeBytes,
    url: offer.url, guid: offer.key, infoHash: offer.infoHash, seeders: offer.seeders, leechers: 0, raw: offer.attributes,
  }], now)[0];
}

async function routeRepairOffer(s: Awaited<ReturnType<typeof setup>>, releaseId: number, replay?: JobRow) {
  const job = replay ?? s.repo.jobs.schedule({ type: "movie_feed_match", payload: { releaseIds: [releaseId] } });
  using ports = videoProviders({ movie: s.fixture.services });
  await feedTask(s.context, job);
  return job;
}

test("RSS repairs an unresolved nuke after an empty search without touching unrelated movies", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    const unrelated = await publishUnrelated(s);
    s.fixture.clearOffers();
    const report = s.report(old.source.id);
    await s.run(report.replacements[0].acquisitionId);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(s.repo.releaseHealth.currentMovieNuke(s.request.targetId)).not.toBeNull();
    expect(s.repo.movies.acquisition(report.replacements[0].acquisitionId)?.finished_at).not.toBeNull();
    const searches = s.fixture.stats.searches;
    const probes = s.fixture.stats.probes;
    const unrelatedAcquisitions = s.repo.movies.acquisitions(unrelated.request.targetId).length;
    const replacement = s.fixture.addOffer("late-rss-repair", 1920);
    const releaseId = ingestRepairOffer(s, replacement);
    const matchJob = await routeRepairOffer(s, releaseId);
    expect(s.repo.movies.target(unrelated.request.targetId)?.active_version_id).toBe(unrelated.versionId);
    const recovery = s.repo.movies.acquisitions(s.request.targetId)[0];
    expect(recovery.reason).toBe("recovery");
    expect(recovery.id).not.toBe(report.replacements[0].acquisitionId);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(await s.links()).toContain(old.file);
    s.fixture.services.library.verify = async () => {
      expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
      expect(await s.links()).toContain(old.file);
      return true;
    };
    await s.run(recovery.id);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).not.toBe(old.versionId);
    expect(s.repo.releaseHealth.currentMovieNuke(s.request.targetId)).toBeNull();
    expect(s.repo.movies.target(unrelated.request.targetId)?.active_version_id).toBe(unrelated.versionId);
    expect(s.repo.movies.acquisitions(unrelated.request.targetId)).toHaveLength(unrelatedAcquisitions);
    expect(s.fixture.stats.searches).toBe(searches);
    expect(s.fixture.stats.probes).toBe(probes + 1);
    expect(s.fixture.stats.rechecks).toBe(0);
    expect(await fs.readFile(old.file, "utf8")).toContain("original");
    expect(await fs.readFile(unrelated.file, "utf8")).toContain("unrelated-healthy");
    const count = s.repo.movies.acquisitions(s.request.targetId).length;
    await routeRepairOffer(s, releaseId, matchJob);
    expect(s.repo.movies.acquisitions(s.request.targetId)).toHaveLength(count);
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

test("nuke repair invalidates only the affected target's prior RSS quality consideration", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    const unrelated = await publishUnrelated(s);
    s.fixture.clearOffers();
    const replacement = s.fixture.addOffer("previously-equal-rss", 1920);
    const releaseId = ingestRepairOffer(s, replacement);
    const first = await routeRepairOffer(s, releaseId);
    for (const targetId of [s.request.targetId, unrelated.request.targetId])
      await s.run(s.repo.movies.acquisitions(targetId)[0].id);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(s.db.query(`SELECT r.value->>'$.subject' FROM lifecycle_engine_events e, json_each(e.decision,'$.reasons') r
      WHERE e.source_job_id=? AND r.value->>'$.reason'='not-better'`).values(first.id)).toEqual([["movie:"+s.request.targetId]]);
    const unrelatedCount = s.repo.movies.acquisitions(unrelated.request.targetId).length;
    const { searches, snatches } = s.fixture.stats;
    s.fixture.clearOffers();
    const report = s.report(old.source.id);
    await s.run(report.replacements[0].acquisitionId);
    // The retained reading is enough to repair before another RSS delivery.
    const repair = s.repo.movies.acquisitions(s.request.targetId)[0];
    expect(repair).toMatchObject({reason:"recovery", id:report.replacements[0].acquisitionId});
    expect(s.db.query(`SELECT facts->>'$.feed.listings[0].foundBy[0].entry', facts->>'$.defects[0].source.identity'
      FROM lifecycle_engine_events WHERE acquisition_id=? AND turn=0`).values("movie:"+repair.id))
      .toEqual([[String(releaseId),old.source.native_id]]);
    const next = s.repo.movies.target(s.request.targetId)!.active_version_id!;
    expect(next).not.toBe(old.versionId);
    expect(s.repo.movies.downloads(s.request.targetId).some(row => row.native_id === replacement.infoHash)).toBe(true);
    await routeRepairOffer(s, releaseId, first);
    expect(s.repo.movies.acquisitions(s.request.targetId)[0].id).toBe(repair.id);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(next);
    expect(s.repo.movies.acquisitions(unrelated.request.targetId)).toHaveLength(unrelatedCount);
    expect(s.repo.movies.target(unrelated.request.targetId)?.active_version_id).toBe(unrelated.versionId);
    expect(s.fixture.stats).toMatchObject({searches,snatches:snatches+1,removals:0});
    expect(await fs.readFile(old.file, "utf8")).toContain("original");
  } finally { await s.close(); }
});

test("trusted nuke evidence and autonomous recovery are atomic, authorized and idempotent", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    const command = { reportId: randomUUID(), sourceTorrentId: old.source.id, reason: "Confirmed release defect" };
    await expect(Promise.resolve().then(() => reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(s.repo), command, s.user.id))).rejects.toThrow("administrators");
    expect(s.repo.releaseHealth.evidence(old.source.id)).toBeNull();
    expect(() => s.report(999999)).toThrow("Unknown source");
    const before = s.repo.movies.acquisitions(s.request.targetId).length;
    const result = reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(s.repo), command, s.admin.id);
    expect(result).toMatchObject({ idempotent: false, evidence: { status: "confirmed-nuked", source: { id: old.source.id } } });
    expect(result.replacements).toHaveLength(1);
    expect(s.repo.movies.acquisition(result.replacements[0].acquisitionId)?.reason).toBe("recovery");
    expect(s.repo.operations.get("acquisition:movie:"+result.replacements[0].acquisitionId)?.kind).toBe("acquisition");
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(s.repo), command, s.admin.id)).toMatchObject({ ...result, idempotent: true });
    expect(s.repo.movies.acquisitions(s.request.targetId)).toHaveLength(before + 1);
    expect(() => reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(s.repo), { ...command, reason: "Different report" }, s.admin.id)).toThrow("another command");
    expect(() => reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(s.repo), { ...command, url: "https://arbitrary.invalid" } as typeof command, s.admin.id)).toThrow();
    expect(s.repo.releaseHealth.isContentFileBlocked(s.repo.movies.version(old.versionId)!.files[0].id)).toBe(true);
    expect(await s.links()).toContain(old.file);
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

test("same-tier verified replacement excludes the nuked source and leaves original bytes and seed record intact", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    const bytes = await fs.readFile(old.file);
    const replacement = s.fixture.addOffer("replacement", 1920);
    const search = s.fixture.services.search;
    s.fixture.services.search = async (...args) => {
      const result = await search(...args);
      return { ...result, offers: [{ ...old.offer, key: "another-provider-alias" }, ...result.offers] };
    };
    using metainfo = spyOn(s.fixture.services, "fetchMetainfo");
    const report = s.report(old.source.id);
    await s.run(report.replacements[0].acquisitionId);
    const next = s.repo.movies.target(s.request.targetId)!.active_version_id!;
    expect(next).not.toBe(old.versionId);
    expect(s.repo.movies.version(next)!.facts.width).toBe(1920);
    expect(metainfo.mock.calls.map(([offer]) => offer.key)).toEqual([replacement.key]);
    expect(await fs.readFile(old.file)).toEqual(bytes);
    expect(s.repo.movies.downloads(s.request.targetId).some((entry) => entry.id === old.source.id)).toBe(true);
    expect(s.repo.releaseHealth.evidence(old.source.id)?.status).toBe("confirmed-nuked");
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.fixture.stats.removals).toBe(0);
    expect(s.fixture.stats.quiesces).toBe(0);
    expect(await s.links()).not.toContain(old.file);
  } finally { await s.close(); }
});

test("replaying a committed replacement retires only its old view link", async () => {
  const s=await setup();
  try {
    const old=await s.initial();
    const other=await publishUnrelated(s);
    s.fixture.clearOffers();
    s.fixture.addOffer("replacement",1920);
    const foreign=path.join(s.root,"views/plex/movies/unmanaged");
    await fs.symlink(other.file,foreign);
    const id=s.report(old.source.id).replacements[0].acquisitionId;
    const runId="acquisition:movie:"+id;
    const get=OperationStore.prototype.get;
    {
      using interrupted=spyOn(OperationStore.prototype,"get").mockImplementation(function (this:OperationStore,key) {
        if (key===runId && !s.db.inTransaction && s.repo.movies.target(s.request.targetId)?.active_version_id!==old.versionId)
          s.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'",[key]);
        return get.call(this,key);
      });
      await expect(s.run(id)).rejects.toThrow(LostLease);
    }
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).not.toBe(old.versionId);
    expect(await s.links()).toContain(old.file);
    const snatches=s.fixture.stats.snatches;
    await s.run(id);
    const links=await s.links();
    expect(links).not.toContain(old.file);
    expect(links.filter(file=>file===other.file)).toHaveLength(2);
    expect(await fs.realpath(foreign)).toBe(other.file);
    expect(await fs.readFile(old.file,"utf8")).toContain("original");
    expect(s.fixture.stats.snatches).toBe(snatches);
  } finally { await s.close(); }
});

test("failed replacement import retains old selection, old view and durable nuke evidence", async () => {
  const s = await setup();
  try {
    const old = await s.initial(1280);
    s.fixture.clearOffers();
    s.fixture.addOffer("broken", 1920);
    using probe = spyOn(s.fixture.services, "probe").mockResolvedValue({ streams: [], format: {} });
    const report = s.report(old.source.id);
    await s.run(report.replacements[0].acquisitionId);
    expect(probe).toHaveBeenCalledTimes(1);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(await s.links()).toEqual([old.file]);
    expect(await fs.readFile(old.file, "utf8")).toContain("original");
    expect(s.repo.releaseHealth.evidence(old.source.id)?.reports).toHaveLength(1);
    expect(s.fixture.stats.removals).toBe(0);
    expect(s.fixture.stats.snatches).toBe(2);
  } finally { await s.close(); }
});

test("same-tier replacement cannot retire the old selected movie before exact Plex verification", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    s.fixture.addOffer("replacement", 1920);
    s.fixture.setPlexVerified(false);
    const report = s.report(old.source.id);
    const id=report.replacements[0].acquisitionId;
    await s.run(id,s.context,undefined,true);
    const pending=s.repo.operations.get("acquisition:movie:"+id)!;
    expect(pending).toMatchObject({status:"waiting",failures:0});
    expect(JSON.parse(pending.state_json!)).toMatchObject({wake:"publication-poll"});
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(await s.links()).toContain(old.file);
    expect(s.db.query(`SELECT 1 FROM lifecycle_engine_events e
      WHERE e.acquisition_id=? AND e.event->>'$.receipt.result.kind'='publication'
        AND e.event->>'$.receipt.result.value.result.kind'='pending'`).all("movie:"+id)).toHaveLength(1);
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.repo.releaseHealth.evidence(old.source.id)).not.toBeNull();
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

test("a candidate reported nuked during Plex verification is fenced at final promotion", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    s.fixture.addOffer("replacement", 1920);
    const report = s.report(old.source.id);
    let reported = false;
    s.fixture.services.library.verify = async () => {
      if (!reported) {
        reported = true;
        const replacement = s.repo.movies.downloads(s.request.targetId).find((source) => source.offer_key === "replacement")!;
        s.report(replacement.id, "Replacement itself confirmed defective during publication");
      }
      return true;
    };
    await expect(s.run(report.replacements[0].acquisitionId)).rejects.toThrow();
    expect(reported).toBe(true);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(await s.links()).toContain(old.file);
    expect(await fs.readFile(old.file, "utf8")).toContain("original");
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

test("a nuke after promotion queues a follow-up instead of attaching repair to the finishing job", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    s.fixture.addOffer("replacement", 1920);
    const firstReport = s.report(old.source.id);
    let followup: ReturnType<typeof s.report> | null = null;
    const first = firstReport.replacements[0].acquisitionId;
    const get = OperationStore.prototype.get;
    // Observe the first lease check after activation commits, before the
    // worker closes the acquisition. A new report must get its own owner.
    using interrupted = spyOn(OperationStore.prototype,"get").mockImplementation(function(this:OperationStore,key) {
      const op = get.call(this,key);
      if (!followup && key==="acquisition:movie:"+first && !s.db.inTransaction &&
          s.repo.movies.target(s.request.targetId)?.active_version_id!==old.versionId) {
        expect(op?.status).toBe("running");
        expect(s.repo.movies.acquisition(first)?.finished_at).toBeNull();
        const source = s.repo.movies.downloads(s.request.targetId).find((entry) => entry.offer_key === "replacement")!;
        followup = s.report(source.id, "Defect confirmed just after promotion");
      }
      return op;
    });
    await s.run(first);
    expect(s.repo.movies.acquisition(first)?.finished_at).toBeTruthy();
    expect(followup).not.toBeNull();
    const repair = (followup! as ReturnType<typeof s.report>).replacements[0];
    expect(repair.acquisitionId).not.toBe(firstReport.replacements[0].acquisitionId);
    expect(repair.shared).toBe(false);
    expect(s.repo.movies.acquisition(repair.acquisitionId)?.finished_at).toBeNull();
    s.fixture.addOffer("healthy-followup", 1920);
    await s.run(repair.acquisitionId);
    await s.run(first);
    expect(s.report(old.source.id).replacements).toEqual([]);
    expect(s.fixture.stats.snatches).toBe(3);
    for (const owner of [first, repair.acquisitionId]) {
      expect(s.db.query(`SELECT c.value->>'$.version' FROM lifecycle_engine_events e, json_each(e.decision,'$.changes') c
        WHERE e.acquisition_id=? AND c.value->>'$.kind'='activate'`).all("movie:"+owner)).toHaveLength(1);
    }
    const selected = s.repo.movies.version(s.repo.movies.target(s.request.targetId)!.active_version_id!)!;
    expect(await fs.readFile(path.join(s.root, "objects", selected.files[0].relativePath), "utf8")).toContain("healthy-followup");
    expect(await fs.readFile(old.file, "utf8")).toContain("original");
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

async function interruptAfterSelection(s: Awaited<ReturnType<typeof setup>>, acquisitionId: number) {
  const runId = "acquisition:movie:"+acquisitionId;
  const get = OperationStore.prototype.get;
  // Stop after the reducer committed its choice, before requesting the
  // torrent metadata or acknowledging that the current copy wins.
  const selection = () => s.db.query<{offerKey:string|null},[string]>(`
    SELECT decision->>'$.effects[0].action.release' AS offerKey
    FROM lifecycle_engine_events WHERE acquisition_id=? AND (
      decision->>'$.effects[0].action.kind'='get-file-list' OR
      (json_array_length(decision,'$.effects')=0 AND EXISTS (
        SELECT 1 FROM json_each(decision,'$.reasons') WHERE value->>'$.reason'='not-better')))
    ORDER BY turn DESC LIMIT 1`).get("movie:"+acquisitionId);
  using check = spyOn(OperationStore.prototype, "get").mockImplementation(function (this: OperationStore, id) {
    if (id === runId && !s.db.inTransaction && selection())
      s.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [id]);
    return get.call(this, id);
  });
  await expect(s.run(acquisitionId)).rejects.toThrow(LostLease);
  expect(s.repo.movies.acquisition(acquisitionId)?.finished_at).toBeNull();
  return selection();
}

test("cached selection of a newly nuked hash alias is skipped on replay instead of consuming the recovery", async () => {
  const s = await setup();
  try {
    const old = await s.initial(1280);
    const other = await publishUnrelated(s);
    const bad = s.repo.movies.downloads(other.request.targetId).find(row => row.offer_key === other.offer.key)!;
    s.fixture.clearOffers();
    const healthy = s.fixture.addOffer("healthy-upgrade", 1920);
    // The listing mislabels another movie's torrent as a better release
    // of this one. The stored hash is the connection to the later report.
    const alias = {...other.offer, key:"alias-before-healthy", provider:"Mirror",
      title:fixtureMovie.title+" "+fixtureMovie.year+" 1080p BluRay theatrical"};
    s.fixture.services.search = async () => ({ offers: [alias, healthy], warnings: [] });
    const acquisition = queueMovieAcquisition(forMovieAdmission(s.repo), s.request.targetId, "upgrade").acquisition;
    expect(await interruptAfterSelection(s, acquisition.id)).toEqual({offerKey:alias.key});
    const repair = s.report(bad.id, "Stalled candidate now confirmed defective");
    for (const sibling of repair.replacements) {
      expect(sibling.acquisitionId).not.toBe(acquisition.id);
      s.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now() + 60_000, "acquisition:movie:"+sibling.acquisitionId]);
    }
    await s.run(acquisition.id);
    const selected = s.repo.movies.version(s.repo.movies.target(s.request.targetId)!.active_version_id!)!;
    expect(await fs.readFile(path.join(s.root, "objects", selected.files[0].relativePath), "utf8")).toContain("healthy-upgrade");
    expect(s.fixture.stats.snatches).toBe(3);
    expect(s.repo.releaseHealth.evidence(bad.id)).not.toBeNull();
    expect(await fs.readFile(old.file, "utf8")).toContain("original");
  } finally { await s.close(); }
});

test("a trusted report invalidates a cached no-upgrade decision in a shared in-flight acquisition", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    s.fixture.addOffer("equal-repair", 1920);
    const acquisition = queueMovieAcquisition(forMovieAdmission(s.repo), s.request.targetId, "upgrade").acquisition;
    expect(await interruptAfterSelection(s, acquisition.id)).toEqual({offerKey:null});
    const searches = s.fixture.stats.searches;
    const report = s.report(old.source.id);
    expect(report.replacements[0]).toMatchObject({ acquisitionId: acquisition.id, shared: true });
    expect(s.report(old.source.id, "Another report of the same defect").replacements).toEqual(report.replacements);
    await s.run(acquisition.id);
    expect(s.db.query(`SELECT event->>'$.defect.source.identity' FROM lifecycle_engine_events
      WHERE acquisition_id=? AND event->>'$.kind'='defect'`).values("movie:"+acquisition.id))
      .toEqual([[old.source.native_id]]);
    expect(s.report(old.source.id).replacements).toEqual([]);
    expect(s.fixture.stats).toMatchObject({ searches, snatches:2 });
    const next = s.repo.movies.target(s.request.targetId)!.active_version_id!;
    expect(next).not.toBe(old.versionId);
    expect(s.repo.movies.downloads(s.request.targetId).some(row => row.offer_key === "equal-repair")).toBe(true);
    expect(await fs.readFile(old.file, "utf8")).toContain("original");
    expect(s.fixture.stats.removals).toBe(0);
  } finally { await s.close(); }
});

test("confirmed nuke recovery does not download a lower-tier candidate", async () => {
  const s = await setup();
  try {
    const old = await s.initial(1920);
    s.fixture.addOffer("lower-quality", 1280);
    const report = s.report(old.source.id);
    await s.run(report.replacements[0].acquisitionId);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    expect(await s.links()).toEqual([old.file]);
    expect(s.repo.releaseHealth.evidence(old.source.id)).not.toBeNull();
  } finally { await s.close(); }
});

for (const failure of ["identity", "cut", "language"] as const) {
  test(`nuke replacement still enforces actual ${failure} requirements`, async () => {
    const s = await setup({ ...defaultVideoQualityPolicy, cut: "theatrical", audioLanguages: ["en"] });
    try {
      const old = await s.initial(1280);
      s.fixture.clearOffers();
      // Advertise a strict upgrade, then present conflicting evidence at the
      // file boundary. An equal-tier release can be skipped before inspection.
      const filename = failure === "identity" ? "Another Film 2024 1080p WEB" :
        failure === "cut" ? "A Fixture Film 2024 1080p WEB Extended" : "A Fixture Film 2024 1080p WEB";
      const offer = s.fixture.addOffer("replacement", 1920, false, undefined, filename);
      offer.title = "A Fixture Film 2024 1080p WEB theatrical replacement";
      const probe = s.fixture.services.probe;
      using inspected = spyOn(s.fixture.services, "probe").mockImplementation(async file => {
        const result = await probe(file);
        if (failure === "language") for (const stream of result.streams)
          if (stream.codec_type === "audio") stream.tags = { language: "spa" };
        return result;
      });
      using read = spyOn(registrations.movie.reader, "readFiles");
      const report = s.report(old.source.id);
      await s.run(report.replacements[0].acquisitionId);
      expect(read.mock.calls.some(([input]) => input.key.release === offer.key &&
        input.files.some(file => file.path === filename + ".mkv"))).toBe(true);
      if (failure === "language") expect(inspected).toHaveBeenCalledTimes(1);
      expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
      expect(await s.links()).toEqual([old.file]);
      expect(s.fixture.stats.removals).toBe(0);
    } finally { await s.close(); }
  });
}

test("unregistered tracker telemetry is not a confirmed nuke or an equal-tier publication exception", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    s.db.query("UPDATE lifecycle_transfers SET observation_json=? WHERE registration_id=?")
      .run(JSON.stringify({ state: "seeding", message: "Unregistered torrent" }), old.source.id);
    expect(s.repo.releaseHealth.currentMovieNuke(s.request.targetId)).toBeNull();
    expect(s.repo.releaseHealth.isOfferBlocked(old.offer)).toBe(false);
    expect(canReplaceConfirmedNuke(s.db, s.request.targetId, old.versionId)).toBe(false);
    const before = s.fixture.stats.snatches;
    s.fixture.addOffer("equal", 1920);
    const acquisition = queueMovieAcquisition(forMovieAdmission(s.repo), s.request.targetId, "upgrade").acquisition;
    await s.run(acquisition.id);
    expect(s.fixture.stats.snatches).toBe(before);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
  } finally { await s.close(); }
});

test("reporting a failed earlier attempt does not misidentify the successfully imported source", async () => {
  const s = await setup();
  try {
    const old = await s.initial(1280,true);
    const failed = s.repo.movies.downloads(s.request.targetId).find((entry) => entry.offer_key === "stalled-before-original")!;
    expect(failed).toBeDefined();
    expect(s.report(failed.id).replacements).toEqual([]);
    expect(s.repo.releaseHealth.currentMovieNuke(s.request.targetId)).toBeNull();
    expect(s.repo.releaseHealth.isContentFileBlocked(s.repo.movies.version(old.versionId)!.files[0].id)).toBe(false);
    expect(s.report(old.source.id).replacements).toHaveLength(1);
  } finally { await s.close(); }
});

test("a confirmed hash on another client blocks movie bytes without granting replacement", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    const file = s.repo.movies.version(old.versionId)!.files[0]!;
    const alias = s.repo.bookTorrents.reserve({ bookId: s.repo.catalog.createBook({ title: "Other", author: "Fixture" }).id,
      clientId: "another-client", infoHash: old.source.native_id, rootPath: s.root, rootToken: randomUUID(),
      layout: [{ path: old.offer.title + ".mkv", size: file.sizeBytes }] });
    const source = s.repo.reuse.reuseTorrent({ clientId: alias.client_id, nativeId: alias.info_hash })!;
    expect(s.report(source.id).replacements).toEqual([]);
    expect(s.repo.releaseHealth.isContentFileBlocked(file.id)).toBe(true);
    expect(s.repo.releaseHealth.currentMovieNuke(s.request.targetId)).toBeNull();
    s.fixture.addOffer("same-quality",1920);
    await s.run(queueMovieAcquisition(forMovieAdmission(s.repo),s.request.targetId,"upgrade").acquisition.id);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
  } finally { await s.close(); }
});

test("version source is pinned independently of mutable acquisition decisions", async () => {
  const s = await setup();
  try {
    const old = await s.initial(1280,true);
    const acquisition = s.repo.movies.acquisitions(s.request.targetId)[0];
    const failed = s.repo.movies.downloads(s.request.targetId).find((entry) => entry.offer_key === "stalled-before-original")!;
    s.repo.movies.decision(acquisition.id, { selection: { offerKey: failed.offer_key } });
    expect(s.repo.releaseHealth.versionSources(old.versionId).map((source) => source.id)).toEqual([old.source.id]);
    expect(() => s.repo.releaseHealth.bindMovieVersionSource(old.versionId, failed.id)).toThrow("another pinned source");
    expect(s.report(failed.id).replacements).toEqual([]);
    expect(s.report(old.source.id).replacements).toHaveLength(1);
  } finally { await s.close(); }
});

test("a held source outside the acquisition can block publication but cannot authorize replacement", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    const version = "movie:" + old.versionId;
    const held = s.repo.bookTorrents.reserve({ bookId: s.repo.catalog.createBook({ title: "Other", author: "Fixture" }).id,
      clientId: "other-client", infoHash: "f".repeat(40), rootPath: s.root, rootToken: randomUUID(),
      layout: [{ path: "other.m4b", size: 42 }] });
    const source = s.repo.reuse.reuseTorrent({ clientId: held.client_id, nativeId: held.info_hash })!;
    expect(s.db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?", [version]).changes).toBe(1);
    s.db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES(?,?,?)",
      [version, held.client_id, held.info_hash]);
    expect(s.repo.releaseHealth.isMovieVersionBlocked(old.versionId)).toBe(false);
    expect(s.report(source.id).replacements).toEqual([]);
    expect(s.repo.releaseHealth.versionSources(old.versionId)).toEqual([]);
    expect(s.repo.releaseHealth.isContentFileBlocked(s.repo.movies.version(old.versionId)!.files[0].id)).toBe(true);
    expect(() => canReplaceConfirmedNuke(s.db, s.request.targetId, old.versionId)).toThrow("nuked release");
  } finally { await s.close(); }
});

test("ambiguous movie lineage cannot reuse possibly nuked bytes or grant an equal-tier exception", async () => {
  const s = await setup();
  try {
    const old = await s.initial(1280,true);
    const failed = s.repo.movies.downloads(s.request.targetId).find((entry) => entry.offer_key === "stalled-before-original")!;
    // The acquisition tried both downloads but has no proved origin for this version.
    expect(s.db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?", ["movie:" + old.versionId]).changes).toBe(1);
    expect(s.repo.releaseHealth.versionSources(old.versionId)).toEqual([]);
    expect(s.report(failed.id).replacements).toEqual([]);
    expect(s.repo.releaseHealth.currentMovieNuke(s.request.targetId)).toBeNull();
    expect(s.repo.releaseHealth.isContentFileBlocked(s.repo.movies.version(old.versionId)!.files[0].id)).toBe(true);
    expect(() => canReplaceConfirmedNuke(s.db, s.request.targetId, old.versionId)).toThrow("nuked release");
  } finally { await s.close(); }
});

test("a trusted report records evidence without reviving withdrawn demand", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    s.repo.movies.withdrawRequest(s.request.requestId);
    const before = s.repo.movies.acquisitions(s.request.targetId).length;
    expect(s.report(old.source.id).replacements).toEqual([]);
    expect(s.repo.releaseHealth.evidence(old.source.id)).not.toBeNull();
    expect(s.repo.movies.acquisitions(s.request.targetId)).toHaveLength(before);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
  } finally { await s.close(); }
});

test("enqueue failure rolls back trusted evidence and report receipt rather than losing replacement intent", async () => {
  const s = await setup();
  try {
    const old = await s.initial();
    const command = { reportId: randomUUID(), sourceTorrentId: old.source.id, reason: "Confirmed defective release" };
    const before = s.repo.movies.acquisitions(s.request.targetId);
    s.db.exec(`CREATE TEMP TRIGGER reject_replacement BEFORE INSERT ON operations
      WHEN NEW.kind='acquisition' AND EXISTS (SELECT 1 FROM lifecycle_acquisitions a
        WHERE NEW.id='acquisition:'||a.id AND a.id LIKE 'movie:%' AND a.reason='recovery')
      BEGIN SELECT RAISE(ABORT,'Outbox unavailable'); END`);
    expect(() => reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(s.repo), command, s.admin.id)).toThrow("Outbox unavailable");
    expect(s.repo.movies.acquisitions(s.request.targetId)).toEqual(before);
    expect(s.repo.releaseHealth.evidence(old.source.id)).toBeNull();
    expect(s.repo.settings.getJsonState(`release-health:report:${command.reportId}`)).toBeNull();
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBe(old.versionId);
    s.db.exec("DROP TRIGGER reject_replacement");
    const retry = reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(s.repo), command, s.admin.id);
    expect(retry.replacements).toHaveLength(1);
    expect(s.repo.operations.get("acquisition:movie:"+retry.replacements[0]!.acquisitionId)?.status).toBe("ready");
  } finally { await s.close(); }
});

test("replacement policy does not use nuke evidence to waive quality or identity constraints", () => {
  const policy = { ...defaultVideoQualityPolicy, cut: "theatrical", audioLanguages: ["en"] };
  const current = fixtureFacts(1920);
  expect(accepts(videoProfile(policy), videoTerms(current), videoTerms(fixtureFacts(1920)), true)).toBe(true);
  expect(accepts(videoProfile(policy), videoTerms(current), videoTerms(fixtureFacts(1280)), true)).toBe(false);
  expect(accepts(videoProfile(policy), videoTerms(current), videoTerms({ ...current, identityVerified: false }), true)).toBe(false);
  expect(accepts(videoProfile(policy), videoTerms(current), videoTerms({ ...current, cut: "extended" }), true)).toBe(false);
  expect(accepts(videoProfile(policy), videoTerms(current), videoTerms({ ...current, audioLanguages: ["spa"] }), true)).toBe(false);
  expect(accepts(videoProfile(policy), videoTerms({ ...current, proper: true }), videoTerms(current), true)).toBe(false);
});
