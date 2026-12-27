import { itemCommand } from "@podible/application/item-command";
import { seedJobPayload } from "@podible/application/reuse-command";
import { seedCommandHash } from "../../src/media/cross-seed-state";
import { expect, spyOn } from "bun:test";
import { join } from "node:path";
import * as effects from "../../src/worker/lifecycle/effects";
import { tickJob } from "../fixtures/native-worker";
import { readAcquisition } from "../../src/worker/acquisition";
import { orderedRequest } from "../../src/worker/ordered-input";
import { orderedCandidates } from "../../src/worker/ordered-selection";
import { album, albumClients, itemIds, tracks, workId } from "../fixtures/album";
import { fixture, fn, methods, policy, selectionGrant, type workerSweep } from "./application-worker-probe";

export async function orderedJobs(sweep: ReturnType<typeof workerSweep>) {
  using f = fixture();
  const { repo, host } = f;
  const clients = albumClients(f.root);
  const { services } = clients;
  host.itemServices = services;
  host.downloadNetworkAvailable = async () => clients.state.online;
  const storage = { contentRoot: join(f.root, "item-content"), downloadRoot: join(f.root, "downloads") };

  // Only the initial search supplies the copy. Reuse must consume the approved
  // mirror and the file published by this acquisition, without rediscovery.
  const discover = services.discover;
  let mirrorHash = "";
  let searches = 0;
  services.discover = async scope => {
    searches++;
    const rows = await discover(scope);
    const primary = rows.find(row => row.release.externalId === "original")!;
    const mirror = rows.find(row => row.release.externalId === "mirror-a")!;
    mirrorHash = mirror.transfer.nativeId;
    return [{ ...primary, matchingCopies: [mirror] }];
  };
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "owner", username: "owner", isAdmin: false });
  const work = await services.families[0]!.resolve(album.catalogId);
  const { jobId, requestId } = repo.itemJobs.request(user.id, album.family, work);
  const { id } = itemCommand.parse(JSON.parse(repo.jobs.getJob(jobId!)!.payload_json!));
  const version = "version:" + id;
  const demand = { workId, action: "initial", items: itemIds.map(itemId => ({
    ...tracks.find(track => track.id === itemId)!, active: null, wanted: true, files: [],
  })) };
  const task = {
    ...selectionGrant,
    phase: undefined, transaction: fn, releaseHealth: methods("isOfferBlocked"), assertOpen: fn,
    family: {
      ...policy(album.family),
      sources: methods("snapshot", "listings", "probe", "inventory", "destination"),
    },
    candidates: {
      writer: jobId, cursor: { stage: "discover", state_json: null },
      ...methods("assertPrefix", "reserve", "registration", "selection", "deferProvider"),
      source: methods("discover", "remember"),
    },
    inspection: { storage, client: { id: "fixture", files: fn } },
    assertDownload: fn, transfer: fn, staging: methods("stage", "staged"),
    publication: methods("active", "scope", "check", "snapshot", "assertEligible", "verifyWindow", "submitted",
      "retract", "publish", "verify", "commit", "cancel", "activate", "approveCopies", "notify"),
    restore: methods("pending", "verify", "finish"), exhausted: fn,
  };
  await sweep.run<{ task: Parameters<typeof orderedRequest>[0]; project: typeof orderedRequest }>(f, {
    kind: "item_lifecycle", id: jobId!, operation: readAcquisition, input: { id, workId },
    grants: { task, project: fn, register: fn },
    inspect({ task: d, project }, check, hostile) {
      expect(project).toBe(orderedRequest);
      expect(d).not.toHaveProperty("register");
      if (!("candidates" in d && "assertOpen" in d)) throw Error("Missing initial acquisition");
      const scope = Reflect.apply(d.scope, { workId: "other" }, ["other"]);
      check(scope, demand, "candidate scope");
      check(d.publication.scope(), demand, "publication scope");
      check(d.restore?.pending(), false, "pending removal");
      const offers = orderedCandidates(d.candidates, {scope: d.scope, rankings: d.rankings, history: d.history}, id, scope, d.family, d.assertOpen, () => undefined);
      check(offers.plan.history.entries, [], "prior decisions");
      const transfer = d.transfer(offers);
      check(transfer, methods("registration", "observation"), "ordered transfer");
      expect(transfer).not.toHaveProperty("register");
      if (hostile) {
        expect(() => d.rankings.save({ acquisitionId: "other" })).toThrow("Ranking belongs to a different acquisition");
        expect(() => d.publication.cancel()).toThrow("Publication must commit with its acknowledgement");
      }
    },
  });
  const file = clients.disc("original");
  expect(clients.registrations).toEqual(["original"]);
  expect(clients.published.get(version)).toEqual(itemIds.map(itemId => ({ itemId, files: [file] })));
  expect(f.db.query("SELECT item_id, version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values())
    .toEqual(itemIds.map(item => [item, version]));

  const jobs = repo.jobs.listJobsByType("torrent_reuse");
  expect(jobs).toHaveLength(1);
  const job = jobs[0]!;
  const { operationId } = seedJobPayload.parse(JSON.parse(job.payload_json!));
  const receipt = repo.crossSeed.seedReceipt(operationId)!;
  const transfer = { id: "transfer:mirror-a", clientId: "fixture", nativeId: mirrorHash };
  expect(receipt).toMatchObject({
    jobId: job.id, origin: "acquisition-search",
    command: { grant: { requestId, userId: user.id, workId, version }, offer: { transfer } },
  });
  // Only a committed, read-only add may register the approved mirror.
  // Until the worker supports that operation this probe must stay red.
  expect(receipt.commandHash).toBe(seedCommandHash(receipt.command));
  using dispatched = spyOn(effects, "execute");
  await tickJob(host, job.id);
  const adds = dispatched.mock.calls.flatMap(([action, session]) =>
    action.kind === "add" ? [{ action, intent: session.last?.effects[0] }] : []);
  expect(adds).toHaveLength(1);
  const { action, intent } = adds[0]!;
  expect(intent?.action).toEqual(action);
  expect(action).toMatchObject({
    release: "release:mirror-a", expected: { revision: mirrorHash }, placement: { client: transfer.clientId },
    access: { kind: "read-only", existing: [{ index: 0, file: file.id, revision: expect.any(String) }] },
  });
  expect(repo.crossSeed.seedReceipt(operationId)?.commandHash).toBe(receipt.commandHash);
  expect(searches).toBe(1);
  expect(clients.registrations).toEqual(["original", "mirror-a"]);
  expect(clients.records.get(transfer.id)).toMatchObject({ seedOnly: true, state: "seeding" });
  expect(repo.crossSeed.registrationOwner(transfer)).toBe(operationId);
  expect(repo.crossSeed.seedReceipt(operationId)?.outcome).toMatchObject({
    kind: "seeding", infoHash: mirrorHash, reusedBytes: 4096, downloadedBytes: 0, totalBytes: 4096,
  });
  expect(f.db.query("SELECT transfer_id, file_id, seeded_at IS NOT NULL FROM lifecycle_seed_files").values())
    .toEqual([[transfer.id, file.id, 1]]);
}
