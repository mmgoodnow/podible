import { forBookAdmission, forQueueBookSelection } from "../fixtures/inputs";
import { expect, spyOn } from "bun:test";
import bencode from "bencode";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { manualBookSource, manualSourceHash } from "../../src/library/importer";
import * as service from "../../src/library/service";
import { queueBookSelection } from "../../src/media/book-selection";
import { inspectMetainfo } from "../../src/media/metainfo";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { readAcquisition } from "../../src/worker/acquisition";
import { bookImport, bookRequest, type BookTask } from "../../src/worker/book-input";
import { workerInvoker } from "../../src/worker/invoker";
import { tickJob, type WorkerHost } from "../fixtures/native-worker";
import { model } from "../fixtures/model";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { fixture, fn, methods, policy, secret, selectionGrant, type Inspect, type workerSweep } from "./application-worker-probe";

type Sweep = ReturnType<typeof workerSweep>;
type BookGrant = { task: BookTask; project: typeof bookRequest };
const novel = { title: "A complete book", author: "Author" };
const pdf = Buffer.from("%PDF-1.4\nFixture edition.");
const media = "ebook";
const publisher = methods("active", "log", "asset", "imported", "finish", "prepare");
const managed = {
  ...methods("clientId", "download"),
  review: methods("inspect", "book", "select"),
};
const progress = {
  ...methods("active", "release", "transaction", "imported", "grant", "transfer", "wanted", "observe"),
  journal: methods("validateSubscription", "registration", "selection", "attached"),
};

function foreignRelease({ repo }: ReturnType<typeof fixture>) {
  const other = repo.catalog.createBook({ title: "Unrelated", author: "Someone" });
  return repo.bookReleases.create({
    bookId: other.id, mediaType: media, title: other.title, provider: "Other", providerGuid: null,
    infoHash: "f".repeat(40), status: "downloaded", url: "https://fixture.invalid/" + secret,
  });
}

// A signalled transfer is still waiting until admission. Observe that tick
// with the sweep's inspector, without rewriting the persisted operation.
async function observeAcquisition(host: WorkerHost, id: number, check: Inspect,
  grants: object, expected: object, inspect?: (task: BookTask) => void) {
  const invoke = workerInvoker.invoke;
  using observation = spyOn(workerInvoker, "invoke").mockImplementation((kind, operation, dependencies, input) => {
    expect(kind).toBe("acquire");
    expect(Object.is(operation, readAcquisition)).toBe(true);
    check(dependencies, grants, "book acquisition");
    check(input, expected, "book input");
    const { task, project } = dependencies as BookGrant;
    expect(project).toBe(bookRequest);
    expect(task).not.toHaveProperty("register");
    inspect?.(task);
    return invoke(kind, operation, dependencies, input);
  });
  await tickJob(host, id);
  expect(observation).toHaveBeenCalledTimes(1);
}

function offer(f: ReturnType<typeof fixture>, fixed: boolean) {
  const { repo, host, settings } = f;
  const { id: bookId } = repo.catalog.createBook(novel);
  const client = new MockBookTorrentClient(join(settings.libraryRoot, ".podible", "downloads"));
  host.bookTorrentClient = client;
  host.downloadNetworkAvailable = async () => true;
  const torrentBytes = bencode.encode({ info: {
    name: "complete.pdf", length: pdf.length, "piece length": 16384, pieces: Buffer.alloc(20),
  } });
  const infoHash = inspectMetainfo(torrentBytes).infoHash;
  const source = { provider: "Fixture", providerGuid: "novel", url: "https://fixture.invalid/novel", infoHash };
  repo.registrationCache.put({ ...source, key: torrentCacheKeyFor(source), torrentBytes });
  const part = {
    title: "A complete book Author English PDF", provider: source.provider, guid: source.providerGuid,
    url: source.url, mediaType: media, infoHash, sizeBytes: pdf.length, seeders: 4, leechers: 0, raw: {},
  } as const;
  const decisions = model([
    { primaryQuery: "A complete book Author", alternateQuery: null },
    { selections: [{ parts: [0] }], confidence: 1, reason: "Complete book" },
    { selectedIndices: [0], confidence: 1, reason: "Complete PDF" },
  ]);
  const reader = fixed ? null : repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
  if (reader) {
    repo.catalog.recordRequest(bookId, reader.id);
    host.modelProvider = decisions.provider;
  }
  return { client, decisions, part, infoHash, bookId, reader };
}

async function acquire(sweep: Sweep, fixed: boolean) {
  using f = fixture();
  const { repo, host } = f;
  const { client, decisions, part, infoHash, bookId } = offer(f, fixed);
  const foreign = foreignRelease(f);
  using search = spyOn(service, "runSearchBatch").mockResolvedValue({ results: [part], failures: [] });
  const { jobId: id } = fixed
    ? queueBookSelection(forQueueBookSelection(repo), { bookId, mediaType: media, parts: [part] })
    : service.admitBookFormats(forBookAdmission(repo), bookId, [media]);
  const { fixedSelection } = JSON.parse(repo.jobs.getJob(id)!.payload_json!);
  const request = {
    id, book_id: bookId, media, payload: {
      bookId, media: [media], ...(fixed && { fixedSelection, oneShot: true, requireResult: true }),
    },
  };
  const task = {
    family: policy("book"), ...selectionGrant,
    ...methods("active", "book", "log", "transaction", "settle", "release", "failPart"),
    progress, releaseHealth: { isOfferBlocked: fn }, generation: repo.jobs.jobExecutionGeneration(id),
    requiresDemand: !fixed, customModel: !fixed, editionPreference: "",
    files: { ...publisher, ...managed, blocked: fn, upgrade: fn, freshReview: fixed },
    ...(fixed ? { fixed: fn } : {
      ...methods("automatic", "baseline", "currentEditionHas", "assess"),
      search: {
        ...methods("assertOperationActive", "deferProvider", "onLog", "search", "select"),
        releaseInbox: { entries: fn },
      },
    }),
  };
  const grants = { task, project: fn, register: fn };
  let check!: Inspect;
  await sweep.run<BookGrant>(f, {
    kind: "acquire", id, operation: readAcquisition, status: "waiting", stage: "observe-transfer",
    input: { ...request, phase: undefined, state: { v: 1, book: bookId } },
    grants: { ...grants, task: { ...task, ...(!fixed && { pendingEditions: fn }) } },
    inspect({ task: d, project }, inspect, hostile) {
      check = inspect;
      expect(project).toBe(bookRequest);
      expect(d).not.toHaveProperty("register");
      if (!("progress" in d)) throw Error("Missing acquisition grants");
      check(Reflect.apply(d.book, { bookId: foreign.book_id }, [foreign.book_id]),
        { id: bookId, ...novel, description: null }, "pinned book");
      check(d.files.review!.book(), { id: bookId, ...novel }, "import review book");
      check(d.progress.grant(foreign.id), null, "unassigned contribution");
      check(d.files.asset(0), null, "unpublished contribution");
      if (fixed) {
        check(d.fixed!(), {
          acquisitionId: "manual-book", bookId, mediaType: media,
          selection: {
            manifestation: { label: null, language: null, editionNote: null },
            parts: [{ ...part, seeders: null, leechers: null }],
          },
        }, "fixed choice");
      } else {
        check(d.baseline!(), null, "empty edition");
        expect(d.progress.wanted()).toBe(true);
        expect([...d.pendingEditions!()]).toEqual([]);
        if (hostile) expect(() => d.search!.releaseInbox.entries([foreign.id])).toThrow("Unknown book inbox offer");
      }
      if (hostile) {
        expect(() => d.release(foreign.id)).toThrow("another request");
        expect(() => d.progress.release(foreign.id)).toThrow("another request");
        expect(() => d.progress.transfer(foreign)).toThrow("Book transfer changed");
        expect(() => d.failPart(0, foreign.id, "not ours")).toThrow("Book transfer changed");
      }
    },
  });
  expect(search).toHaveBeenCalledTimes(fixed ? 0 : 1);
  expect(decisions.calls).toHaveLength(fixed ? 0 : 2);
  expect(client.adds).toEqual([infoHash]);
  const release = repo.bookReleases.byInfoHash(infoHash)!;
  const binding = repo.bookTorrents.get(infoHash)!;
  const writer = repo.jobs.acquisitionParts.source(repo.jobs.getJob(id)!, release.id)!;
  expect(binding).toMatchObject({ book_id: bookId, releaseIds: [release.id] });
  expect(writer).toMatchObject({ infoHash, part: 0 });
  const execution = repo.operations.get(repo.jobs.getJobExecution(id)!.run_id!)!;
  const { rankingId, approved } = JSON.parse(execution.state_json!).attachment.selection;
  const { row, keyDigest } = approved.submitted[0].cache;
  const { registrationId, transferId, root_token: rootToken } = binding;
  const key = releaseOfferFromResult(part).key;
  const state = {
    v: 1, book: bookId,
    selection: { rankingId, approved: {
      position: 0, assessment: null,
      submitted: [{ part: 0, key, releaseId: release.id, cache: { row, keyDigest, infoHash } }],
    } },
    attached: { key, position: 0, parts: [{
      v: 2, release: release.id, hash: infoHash, part: 0, registration: registrationId,
      binding: { clientId: client.id, rootId: "books", rootPath: client.root, rootToken, relativePath: infoHash },
    }] },
  };
  const transfer = client.records.get(infoHash)!;
  writeFileSync(transfer.files[0]!.path, pdf);
  Object.assign(transfer.snapshot, { state: "seeding", complete: true, bytesDone: pdf.length });
  expect(repo.operations.signalTransfers("torrent:" + infoHash)).toBe(1);
  await observeAcquisition(host, id, check, grants, { ...request, phase: "transfer", state }, d => {
    if (!("progress" in d)) throw Error("Missing attached transfer");
    const facts = { book_id: bookId, media_type: media, info_hash: infoHash, status: release.status };
    check(d.release(release.id), facts, "submitted release");
    check(d.progress.release(release.id), {
      ...facts, id: release.id, provider: part.provider, title: part.title,
    }, "book import source");
    check(d.progress.grant(release.id), {
      infoHash, part: 0, manifestationId: writer.manifestationId, sequenceInManifestation: 0, approval: undefined,
      audioEditionRequestId: undefined, repairReviewJobId: undefined, userReportedIssue: false, preferAgentFirst: !fixed,
    }, "book writer grant");
    check(d.progress.transfer(release), {
      ref: { clientId: client.id, nativeId: infoHash },
      binding: {
        book_id: bookId, releaseIds: [release.id], client_id: client.id, root_id: "books", root_token: rootToken,
        root_path: client.root, relative_path: infoHash, registrationId, transferId,
      },
    }, "transfer identity");
  });
  expect(repo.jobs.getJobStatus(id)).toBe("succeeded");
  expect(repo.bookReleases.get(release.id)!.status).toBe("imported");
  expect(repo.assets.findAssetByProducer(id, 0)!.source_release_id).toBe(release.id);
  expect(repo.bookReleases.get(foreign.id)).toEqual(foreign);
  expect(client.adds).toEqual([infoHash]);
  return check;
}

async function withdraw(check: Inspect) {
  using f = fixture();
  const { repo, host } = f;
  const { client, part, infoHash, bookId, reader } = offer(f, false);
  using search = spyOn(service, "runSearchBatch").mockResolvedValue({ results: [part], failures: [] });
  const { jobId: id } = service.admitBookFormats(forBookAdmission(repo), bookId, [media]);
  const run = repo.jobs.getJobExecution(id)!.run_id!;
  const identity = { clientId: client.id, infoHash };
  using add = spyOn(client, "ensureAdded");
  client.failAddReplyOnce = true;
  await expect(tickJob(host, id)).rejects.toThrow("Lost add acknowledgment");
  expect(repo.registrations.state(identity).users).toHaveLength(1);
  expect(repo.catalog.withdrawRequest(bookId, reader!.id)).toBe(true);
  expect(repo.operations.get(run)).toMatchObject({ stage: "settle-add", status: "ready" });
  using observation = spyOn(client, "inspect");
  await observeAcquisition(host, id, check, { task: methods("validate", "pinned", "bind"), project: fn },
    { identity, admissionFormat: media });
  expect(observation).toHaveBeenCalledTimes(1);
  const ref = { clientId: client.id, nativeId: infoHash };
  check(observation.mock.calls[0]![0], ref, "settlement lookup");
  const result = observation.mock.results[0];
  if (result?.type !== "return") throw Error("Missing settlement observation");
  const observed = await result.value;
  check(observed.ref, ref, "settlement reference");
  check(observed.location, { rootId: "books", relativePath: infoHash }, "settlement location");
  expect(observed.sizeBytes).toBe(pdf.length);
  expect(await client.files(ref)).toEqual([{ index: 0, path: join(client.root, infoHash, "complete.pdf") }]);
  expect(repo.operations.get(run)).toMatchObject({ status: "cancelled", lease: null });
  expect(repo.bookReleases.byInfoHash(infoHash)).toMatchObject({ book_id: bookId, status: "cancelled" });
  expect(repo.registrations.state(identity).users).toEqual([]);
  expect(search).toHaveBeenCalledTimes(1);
  expect(add).toHaveBeenCalledTimes(1);
}

async function publish(sweep: Sweep, local: boolean) {
  using f = fixture();
  const { repo, settings } = f;
  const { id: bookId } = repo.catalog.createBook(novel);
  const foreign = foreignRelease(f);
  const basePath = join(f.root, "source");
  mkdirSync(basePath);
  mkdirSync(settings.libraryRoot);
  const path = join(basePath, "complete.pdf");
  writeFileSync(path, pdf);
  const localKey = "chosen";
  const proof = await manualBookSource(basePath, media, [path]);
  const infoHash = local ? manualSourceHash(bookId, media, localKey, proof) : "a".repeat(40);
  const provider = local ? "manual" : "Fixture";
  const release = repo.bookReleases.create({
    bookId, mediaType: media, title: novel.title, provider, providerGuid: null, infoHash, status: "downloaded",
    url: local ? basePath : "https://fixture.invalid/" + secret, reason: local ? "manual" : "initial",
  });
  const payload = local ? { ...proof, localKey } : { basePath };
  const { id } = repo.jobs.createJob({
    type: "import", bookId, releaseId: release.id, payload: { ...payload, infoHash },
  });
  await sweep.run(f, {
    kind: "import", id, operation: bookImport,
    input: {
      id, release: {
        id: release.id, book_id: bookId, media_type: media, status: "downloaded", title: novel.title,
        info_hash: infoHash, provider, ...(local && { url: basePath }),
      },
      payload: {
        ...payload, manifestationId: null, sequenceInManifestation: null,
        audioEditionRequestId: undefined, repairReviewJobId: undefined, userReportedIssue: false, preferAgentFirst: false,
      },
    },
    grants: {
      family: policy("book"), scope: fn,
      rejection: {
        ...methods("transaction", "reject", "cancel"),
        ...(!local && { demand: methods("automatic", "requested"), reacquire: fn }),
      },
      files: {
        ...publisher, ...methods("canResumeFailed", "assertEligible"),
        ...(local ? methods("selectionCurrent", "repairView") : { ...managed, freshReview: true }),
      },
    },
    inspect({ files }, check, hostile) {
      check(files.asset(0), null, "not yet published");
      expect(files.imported(release.id)).toBe(false);
      if (local) expect(files.selectionCurrent!()).toBe(true);
      else check(files.review!.book(), { id: bookId, ...novel }, "download review book");
      if (hostile) expect(() => files.imported(foreign.id)).toThrow("Unassigned book release");
    },
  });
  const asset = repo.assets.findAssetByProducer(id, 0)!;
  expect(asset).toMatchObject({ source_release_id: release.id, book_id: bookId });
  expect(repo.assets.editions(bookId).ebook).toMatchObject({ manifestation: { id: asset.manifestation_id }, published: true });
  expect(readFileSync(repo.assets.getAssetFiles(asset.id)[0]!.path)).toEqual(pdf);
  expect(repo.bookReleases.get(release.id)!.status).toBe("imported");
  expect(repo.bookReleases.get(foreign.id)).toEqual(foreign);
  expect(repo.jobs.listJobsByType("acquire")).toEqual([]);
}

export async function bookJobs(sweep: Sweep) {
  const check = await acquire(sweep, false);
  await withdraw(check);
  await acquire(sweep, true);
  await publish(sweep, false);
  await publish(sweep, true);
}
