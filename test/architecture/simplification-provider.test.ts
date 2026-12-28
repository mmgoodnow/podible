import { expect, setSystemTime, spyOn, test } from "bun:test";
import { fetchAutobrrTorrentBytes, MetainfoHttpError } from "../../src/media/metainfo-client";
import * as offers from "../../src/media/offers";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import { rememberSelectedCopies } from "../../src/media/selected-copies";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { forRememberSelectedCopies } from "../fixtures/inputs";
import { movieLibrary } from "../fixtures/movie-library";
import { fixture } from "../fixtures/pressure";
import { mirror, seedLibrary, seedPorts } from "../fixtures/seed-library";
import type { TestStores } from "../fixtures/stores";
import { release } from "./lifecycle-client";

// Each side owns its provider mocks. Run both even when one fails so the
// acquisition and reuse results are independently observable in this case.
async function independently(...checks: Array<() => Promise<void>>) {
  const errors = [];
  for (const check of checks) {
    try { await check(); } catch (error) { errors.push(error); } finally { setSystemTime(); }
  }
  if (errors.length === 1) throw errors[0];
  if (errors.length) throw new AggregateError(errors, "Provider checks failed");
}

type Status = 503 | 429 | null;
function unavailable(status: Status) {
  const transport = Object.assign(async () => {
    if (!status) throw Object.assign(new Error("private"), { code: "ECONNRESET" });
    return new Response(null, { status, headers: { "Retry-After": "120" } });
  }, { preconnect: fetch.preconnect });
  return () => fetchAutobrrTorrentBytes("https://fixture.invalid/private", transport);
}

async function resumeAtDeadline(repo: TestStores, tick: () => Promise<boolean>, id: string) {
  const due = repo.operations.get(id)!.due_ms;
  expect(repo.operations.wake(id)).toBe(true);
  expect(repo.operations.get(id)?.due_ms).toBe(due);
  setSystemTime(due - 1);
  expect(await tick()).toBe(false);
  setSystemTime(due);
}

async function holds(repo: TestStores, tick: () => Promise<boolean>, id: string, status: Status) {
  const delay = status ? 120_000 : 60_000;
  for (let turn = 0; turn < 4; turn++) {
    const before = Date.now();
    expect(await tick()).toBe(true);
    const row = repo.operations.get(id)!;
    expect(row).toMatchObject({ status: "ready", stage: "run", failures: 0, lease: null, failure: null });
    expect(row.due_ms).toBeGreaterThanOrEqual(before + delay);
    expect(row.due_ms).toBeLessThanOrEqual(Date.now() + delay);
    expect(row.state_json ?? "").not.toContain("private");
    await resumeAtDeadline(repo, tick, id);
  }
}

async function acquisitionHolds(status: Status) {
  const movie = await movieLibrary();
  try {
    using providers = movie.providers();
    movie.fixture.addOffer("selected", 1920);
    const id = "acquisition:movie:" + movie.enqueue().id;
    const fetchMovie = movie.fixture.services.fetchMetainfo;
    movie.fixture.services.fetchMetainfo = unavailable(status);
    const tick = operationDispatcher(movie.context);
    await holds(movie.repo, tick, id, status);
    expect(movie.fixture.stats.snatches).toBe(0);
    movie.fixture.services.fetchMetainfo = fetchMovie;
    await tick();
    expect(movie.fixture.stats.snatches).toBe(1);
  } finally { await movie.close(); }
}

async function reuseHolds(status: Status) {
  await using f = await fixture();
  const app = await seedLibrary(f);
  const command = app.input(mirror);
  await app.submit(command);
  using ports = seedPorts(f);
  using metainfo = spyOn(offers,"fetchReleaseMetainfo").mockImplementation(unavailable(status));
  const id = app.owner(command).id;
  await holds(f.repo, ports.tick, id, status);
  expect(app.count("linked-add")).toBe(0);
  expect(metainfo).toHaveBeenCalledTimes(4);

  metainfo.mockResolvedValue(release(f.root,mirror).meta);
  expect(await ports.tick()).toBe(true);
  expect(metainfo).toHaveBeenCalledTimes(5);
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  expect(app.subjects("seed-start")).toEqual([app.hash(mirror)]);
  expect(app.receipt(command).outcome).toMatchObject({ kind: "seeding", downloadedBytes: 0 });
  await app.assertPlayback();
}

test("S3 provider holds apply to acquisition and reuse", async () => {
  await independently(...([503, 429, null] as const).flatMap(status => [
    () => acquisitionHolds(status), () => reuseHolds(status),
  ]));
}, 30_000);

const other = "https://fixture.invalid/other";
const expired = async () => { throw new MetainfoHttpError(410, 0); };

async function acquisitionRecovery() {
  const movie = await movieLibrary();
  try {
    using providers = movie.providers();
    const { services, addOffer } = movie.fixture;
    const chosen = addOffer("2024 1080p WEB chosen", 1920);
    const id = "acquisition:movie:" + movie.enqueue().id;
    services.fetchMetainfo = async () => { throw new MetainfoHttpError(503, 120_000); };
    expect(await operationDispatcher(movie.context)()).toBe(true);
    let searches = 0;
    services.search = async () => {
      searches++;
      return { offers: [{ ...chosen, title: "Other", url: other }], warnings: [] };
    };
    const requests: string[] = [];
    services.fetchMetainfo = async offer => {
      requests.push(offer.url);
      return expired();
    };
    await resumeAtDeadline(movie.repo, operationDispatcher(movie.context), id);
    await expect(operationDispatcher(movie.context)()).rejects.toThrow("HTTP 410");
    expect(searches).toBe(1);
    expect(requests).toEqual([chosen.url]);
    expect(movie.fixture.stats.snatches).toBe(0);
  } finally { await movie.close(); }
}

async function reuseRecovery() {
  await using f = await fixture();
  const app = await seedLibrary(f);
  const input = app.input(mirror);
  const { scope, releaseId } = input;
  const copy = { ...crossSeedOffer(f.db,input), inboxId: releaseId };
  const group = rememberSelectedCopies(forRememberSelectedCopies(f.repo), scope, 1,
    { ...copy, key: "selected" }, [copy]);
  const command = crossSeedCommandSchema.parse({
    scope, operationId: input.operationId, selectionCopyId: group.copies[0]!.id,
  });
  await app.submit(command);
  using ports = seedPorts(f);
  using metainfo = spyOn(offers,"fetchReleaseMetainfo").mockImplementation(expired);
  await expect(ports.tick()).rejects.toThrow("HTTP 410");
  const original = f.repo.releaseInbox.entries([releaseId!])[0]!.result;
  const requests: string[] = [];
  metainfo.mockImplementation(async offer => {
    requests.push(offer.url);
    return release(f.root,mirror).meta;
  });
  const retry = () => f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [app.owner(command).id]);
  // Simulate corrupted retained evidence under the exact same inbox ID.
  f.db.run("UPDATE release_inbox SET payload_json=? WHERE id=?",
    [JSON.stringify({ ...original, title: "Other", url: other }), releaseId!]);
  retry();
  await expect(ports.tick()).rejects.toThrow("Release changed identity");
  expect(requests).toEqual([]);
  expect(app.count("linked-add")).toBe(0);
  f.repo.releaseInbox.ingest("retained-" + mirror.provider, [{ ...original, url: copy.url + "?fresh" }], new Date().toISOString());
  retry();
  expect(await ports.tick()).toBe(true);
  expect(requests).toEqual([copy.url + "?fresh"]);
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  expect(app.receipt(command).outcome).toMatchObject({kind:"seeding",downloadedBytes:0});
  await app.assertPlayback();
}

test("S3 recovery cannot substitute an unrelated offer", async () => {
  await independently(acquisitionRecovery, reuseRecovery);
}, 30_000);
