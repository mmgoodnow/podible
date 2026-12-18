import { expect, spyOn, test } from "bun:test";
import * as acquisition from "@podible/engine/acquisition";
import * as activation from "@podible/engine/activation";
import * as observation from "@podible/engine/observation";
import * as parts from "@podible/engine/parts";
import { queueAudioEditionRequest } from "../../src/library/audio-editions";
import { moviesRouter } from "../../src/rpc/movies-router";
import { executeMethod } from "../../src/rpc/framework";
import { hashSessionToken } from "../../src/auth";
import { currentEffects } from "../../src/runtime/execution-effects";
import { queueTvSeasons } from "../../src/tv/acquisition-input";
import { album, tracks, workId } from "../fixtures/album";
import { fixtureMovie } from "../fixtures/movie-services";
import * as pressure from "../fixtures/pressure";
import { albumJourney, bookJourney, movieJourney, tvJourney } from "../fixtures/journeys";

const journeys = [
  { family:"book", run:bookJourney },
  { family:"movie", run:movieJourney },
  { family:"TV pack", run:tvJourney },
  { family:"synthetic album", run:albumJourney },
] as const;

type Host = Awaited<ReturnType<typeof pressure.fixture>>;

// Submit known catalog identities. The public TV selector rejects whole
// available seasons, so exercise admission below that catalog check.
async function requestAgain(f: Host, family: typeof journeys[number]["family"], userId: number, items: string[]) {
  const { repo } = f;
  switch (family) {
    case "book": {
      const bookId = Number(items[0]!.split(":")[1]);
      expect(queueAudioEditionRequest(repo, bookId, "narrated", userId).status).toBe("ready");
      break;
    }
    case "movie": {
      const token = hashSessionToken(crypto.randomUUID());
      repo.identity.createSession(userId, token, null, "browser");
      const { request } = await executeMethod(moviesRouter.routes.request, {
        repo, request:new Request("http://localhost/rpc"), startTime:Date.now(),
        session:repo.identity.getSessionByTokenHash(token),
      }, { tmdbId:fixtureMovie.tmdbId });
      expect(request.available).toBe(true);
      break;
    }
    case "TV pack": {
      const entry = repo.tv.entries()[0]!;
      const request = repo.tv.requestSeasons(userId, entry, repo.getSettings().movies.qualityPolicy, [1]);
      expect(repo.tv.missingEpisodes(request.requestId)).toEqual([]);
      expect(queueTvSeasons(repo, request.requestId)).toEqual([]);
      break;
    }
    case "synthetic album":
      expect(repo.itemJobs.request(userId, album.family, { workId, items:tracks }).jobId).toBeNull();
  }
}

function inventory(f: Host) {
  return {
    jobs:f.db.query("SELECT id FROM jobs ORDER BY id").values(),
    attempts:f.db.query("SELECT id FROM lifecycle_acquisitions ORDER BY id").values(),
    transfers:f.db.query("SELECT native_id FROM lifecycle_transfers ORDER BY id").values(),
    files:f.db.query(`SELECT item_id,version_id,file_id FROM lifecycle_publications
      JOIN lifecycle_version_files USING(item_id,version_id) WHERE status='active' ORDER BY item_id,file_id`).values(),
  };
}

function claims(f: Host, userId: number) {
  return f.db.query<{id:string; item_id:string}, [number]>(`SELECT d.id,d.item_id FROM lifecycle_demands d
    JOIN lifecycle_publications p USING(item_id) WHERE d.user_id=? AND d.withdrawn_at IS NULL
    AND p.status='active' ORDER BY d.item_id`).all(userId);
}

for (const { family, run } of journeys) test(family + ": recover a lost add and interrupted publication, verify every requested item and reuse it for shared demand", async () => {
  // Observe the production generator, including resumed turns, without driving
  // it ourselves or replacing any of the ports that perform the work.
  const stages = new Set<string>();
  const drive = acquisition.drive;
  using program = spyOn(acquisition, "drive").mockImplementation((work, observe) =>
    drive(work, stage => {
      stages.add(stage);
      observe?.(stage);
    }));
  using registration = spyOn(parts, "ensureRegistration");
  using download = spyOn(observation, "observeTransfers");
  await using f = await pressure.fixture();
  // Expire the real claim after destination proof, before promotion. Let the
  // production lease fence stop the writer and the dispatcher reclaim it.
  const prove = activation.destinationResult;
  let interrupted: readonly activation.PublicationBinding[] | undefined;
  using destination = spyOn(activation, "destinationResult").mockImplementation((bindings, evidence) => {
    const result = prove(bindings, evidence);
    if (!interrupted && result.status === "ready") {
      interrupted = result.bindings;
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [currentEffects()!.runId]);
    }
    return result;
  });
  const { nativeId, items } = await run(f);
  for (const stage of ["observe", "inspect", "claim", "publish"]) expect(stages).toContain(stage);

  // Entry into a shared program isn't enough: the shared effects must have
  // reconciled the actual transfer and verified the exact published coverage.
  const registrations = await Promise.allSettled(registration.mock.results.flatMap(r => r.type === "return" ? [r.value] : []));
  const lost = registrations.findIndex(r => r.status === "rejected" && r.reason.message === "Lost register response");
  expect(lost).toBeGreaterThanOrEqual(0);
  const { identity } = registration.mock.calls[lost]![0];
  expect(identity.nativeId).toBe(nativeId);
  const recovered = registrations.flatMap(r => r.status === "fulfilled" && r.value.existing ? [r.value.ref] : []);
  expect(recovered).toContainEqual(identity);
  const snapshots = await Promise.allSettled(download.mock.results.flatMap(r => r.type === "return" ? [r.value] : []));
  const completed = snapshots.flatMap(r => {
    if (r.status !== "fulfilled" || !r.value || typeof r.value !== "object" ||
        !("kind" in r.value) || r.value.kind !== "complete" || !("rows" in r.value) || !Array.isArray(r.value.rows)) return [];
    return r.value.rows.filter(row => row.complete).map(row => "ref" in row ? row.ref : "transfer" in row ? row.transfer : null);
  });
  expect(completed).toContainEqual(expect.objectContaining({ clientId:identity.clientId, nativeId }));
  const proofs = destination.mock.results.flatMap(result =>
    result.type === "return" && result.value.status === "ready" ? [result.value.bindings] : []);
  if (!interrupted) throw Error("Publication never reached the interruption point");
  expect(proofs[0]).toBe(interrupted);
  expect(proofs[1]).toEqual(interrupted);
  const verified = proofs.slice(1).flatMap(bindings => bindings.map(b => b.itemId));
  expect([...new Set(verified)].sort()).toEqual([...items].sort());

  const before = inventory(f);
  expect(before.transfers).toEqual([[nativeId]]);
  expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toHaveLength(1);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
  expect([...new Set(before.files.map(row => row[0]))]).toEqual([...items].sort());
  const original = claims(f, f.user.id);
  expect(original.map(row => row.item_id)).toEqual([...items].sort());
  const other = f.repo.identity.upsertUser({ provider:"local", providerUserId:"second", username:"second", isAdmin:false });
  const adds = registration.mock.calls.length;
  const polls = download.mock.calls.length;
  using network = spyOn(globalThis, "fetch");
  await requestAgain(f, family, f.user.id, items);
  expect(claims(f, f.user.id)).toEqual(original);
  expect(claims(f, other.id)).toEqual([]);
  expect(inventory(f)).toEqual(before);
  await requestAgain(f, family, other.id, items);
  await f.reopen();
  expect(claims(f, f.user.id)).toEqual(original);
  const shared = claims(f, other.id);
  expect(shared.map(row => row.item_id)).toEqual([...items].sort());
  expect(new Set([...original, ...shared].map(row => row.id)).size).toBe(2);
  expect(inventory(f)).toEqual(before);
  expect(network).not.toHaveBeenCalled();
  expect(registration).toHaveBeenCalledTimes(adds);
  expect(download).toHaveBeenCalledTimes(polls);
}, 15000);
