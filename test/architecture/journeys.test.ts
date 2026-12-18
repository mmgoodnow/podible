import { expect, spyOn, test } from "bun:test";
import * as acquisition from "@podible/engine/acquisition";
import * as activation from "@podible/engine/activation";
import * as observation from "@podible/engine/observation";
import * as parts from "@podible/engine/parts";
import { albumJourney, bookJourney, movieJourney, tvJourney } from "../fixtures/journeys";

const journeys = [
  { family:"book", run:bookJourney },
  { family:"movie", run:movieJourney },
  { family:"TV pack", run:tvJourney },
  { family:"synthetic album", run:albumJourney },
];

for (const { family, run } of journeys) test(family + ": recover a lost add and verify every requested item through the engine", async () => {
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
  using destination = spyOn(activation, "destinationResult");

  const { nativeId, items } = await run();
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
  const verified = destination.mock.results.flatMap(result =>
    result.type === "return" && result.value.status === "ready" ? result.value.bindings.map(b => b.itemId) : []);
  expect([...new Set(verified)].sort()).toEqual([...items].sort());
}, 15000);
