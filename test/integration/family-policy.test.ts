import { expect, spyOn, test } from "bun:test";
import { bookFamily } from "@podible/books/family";
import { movieFamily } from "@podible/movies/family";
import { tvFamily } from "@podible/tv/family";
import type { ItemPolicy, PolicyEvidence } from "@podible/engine/item";
import * as activation from "@podible/engine/activation";
import { currentEffects } from "../../src/runtime/execution-effects";
import { hashSessionToken } from "../../src/auth";
import { executeMethod } from "../../src/rpc/framework";
import { itemsRouter } from "../../src/rpc/items-router";
import { dispatchUntil, prepareUpgrade, type Family } from "../architecture/upgrade";
import { album, albumClients, itemIds, offer } from "../fixtures/album";
import { bookJourney, journeyClient, movieJourney, tvJourney } from "../fixtures/journeys";
import { fixture } from "../fixtures/pressure";

type Host = Awaited<ReturnType<typeof fixture>>;
const shipped = { book: bookFamily, movie: movieFamily, "TV pack": tvFamily };
const methods = ["catalog", "rank", "assess", "coverage", "publication"] as const;

function observe(policy: ItemPolicy<PolicyEvidence>) {
  const spies = methods.map(name => spyOn(policy, name));
  return {
    calls() {
      const called = methods.filter((_, i) => spies[i]!.mock.calls.length > 0);
      for (const spy of spies) spy.mockClear();
      return called;
    },
    [Symbol.dispose]() { for (const spy of spies) spy.mockRestore(); },
  };
}

// Register before submitting the request so the observed instance is the one
// in the RPC context and dispatcher, not another copy of the album fixture.
function journey(f: Host, family: Family) {
  if (family !== "synthetic album")
    return { policy: shipped[family], start: () => prepareUpgrade(f, family, false) };
  const disc = albumClients(f.root);
  const services = { itemServices: disc.services };
  return {
    policy: services.itemServices.families[0]!,
    async start() {
      const token = hashSessionToken(crypto.randomUUID());
      f.repo.identity.createSession(f.user.id, token, null, "browser");
      const ctx = { ...services, repo: f.repo, request: new Request("http://localhost/rpc"),
        startTime: Date.now(), session: f.repo.identity.getSessionByTokenHash(token) };
      const request = await executeMethod(itemsRouter.routes.request, ctx, album);
      await dispatchUntil(f, services, () => f.repo.getJobStatus(request.jobId!) === "succeeded");
      const upgrade = await executeMethod(itemsRouter.routes.upgrade, ctx, { requestId: request.requestId });
      return { services, items: itemIds, job: upgrade.jobId!, nativeId: offer("remaster").transfer.nativeId };
    },
  };
}

function active(f: Host) {
  return f.db.query<{ item_id: string; version_id: string; native_id: string }, []>(`
    SELECT p.item_id, p.version_id, t.native_id FROM lifecycle_publications p
    JOIN lifecycle_version_origins o USING(version_id)
    JOIN lifecycle_transfers t ON t.id=o.transfer_id WHERE p.status='active' ORDER BY p.item_id`).all();
}

// Exercise the request routers as well as the feed and season-promotion
// setups used below. These journeys also restart after a lost client reply.
for (const [family, request] of [["book", bookJourney], ["movie", movieJourney], ["TV pack", tvJourney]] as const) {
  test(family + ": registered policy participates in request-to-playback recovery", async () => {
    await using f = await fixture();
    using trace = observe(shipped[family]);
    // The shared journey expects a lease loss after real destination proof,
    // before promotion. Leave the proof and the production fence intact.
    const prove = activation.destinationResult;
    let interrupted = false;
    using destination = spyOn(activation, "destinationResult").mockImplementation((bindings, evidence) => {
      const result = prove(bindings, evidence);
      if (!interrupted && result.status === "ready") {
        interrupted = true;
        f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [currentEffects()!.runId]);
      }
      return result;
    });
    const { items, nativeId } = await request(f);
    expect(interrupted).toBe(true);
    const published = active(f);
    expect(published.map(row => row.item_id)).toEqual([...items].sort());
    expect(published.every(row => row.native_id === nativeId)).toBe(true);
    expect(trace.calls()).toEqual([...methods]);
  }, 15000);
}

for (const family of ["book", "movie", "TV pack", "synthetic album"] as const) {
  test(family + ": dispatcher uses registered policy on initial publication and upgrade", async () => {
    await using f = await fixture();
    const { policy, start } = journey(f, family);
    using trace = observe(policy);
    const { services, items, job, nativeId } = await start();
    const initial = trace.calls();
    const before = active(f);
    expect(before.map(row => row.item_id)).toEqual([...items].sort());
    await dispatchUntil(f, services, () => f.repo.getJobStatus(job) === "succeeded");
    const upgrade = trace.calls();
    await f.reopen();
    const after = active(f);
    expect(after.map(row => row.item_id)).toEqual([...items].sort());
    expect(after.every(row => row.native_id === nativeId && !before.some(old => old.version_id === row.version_id))).toBe(true);
    expect({ initial, upgrade }).toEqual({ initial: [...methods], upgrade: [...methods] });
  }, 15000);

  test(family + ": coverage denial prevents replacement of the active publication", async () => {
    await using f = await fixture();
    const { policy, start } = journey(f, family);
    const { services, items, job, nativeId } = await start();
    const before = active(f);
    expect(before.map(row => row.item_id)).toEqual([...items].sort());
    const versions = () => f.db.query("SELECT id FROM lifecycle_versions ORDER BY id").values();
    const prior = versions();
    const denial = "coverage denied " + crypto.randomUUID();
    const coverage = spyOn(policy, "coverage").mockImplementation(() => { throw Error(denial); });
    try {
      const client = journeyClient(services);
      const failure = await dispatchUntil(f, services, () => f.repo.getJobStatus(job) === "succeeded")
        .then(() => null, (error: unknown) => error);
      const transfer = await client.inspect({ clientId: client.id, nativeId });
      expect(transfer.complete).toBe(true);
      await f.reopen();
      expect({ denied: coverage.mock.calls.length > 0, active: active(f), versions: versions() })
        .toEqual({ denied: true, active: before, versions: prior });
      expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
      expect(f.repo.getJobStatus(job)).not.toBe("succeeded");
      expect(String(failure)).toContain(denial);
    } finally {
      coverage.mockRestore();
    }
  }, 15000);
}
