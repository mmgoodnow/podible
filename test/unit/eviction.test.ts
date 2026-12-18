import { expect, test } from "bun:test";
import { evict, type Eviction, type Restoration } from "@podible/engine/eviction";

type Location = "original" | "staged" | "absent";
type Entry = { id: string; location: Location };

function fixture(first: Location = "original", second: Location = "original") {
  const files: Entry[] = [{ id: "a", location: first }, { id: "b", location: second }];
  const state = { retired: false, prepared: false };
  const finished: string[][] = [];
  const superseded: { revision: number; evidence: Restoration }[] = [];
  const job: Eviction<Entry, Entry> = {
    files, safety: {kind: "exclusive"},
    assertCurrent() {
      if (job.supersedingRevision() !== null) throw new Error("Demand returned");
    },
    supersedingRevision: () => null,
    async retireView() { state.retired = true; },
    async revalidate() {},
    async finish(absent) { finished.push(absent); },
    supersede(evidence, revision) { superseded.push({ revision, evidence }); },
    storage: {
      async prepare() { state.prepared = true; },
      async location(file) { return file.location; },
      async stage(file) {
        expect(file.location).toBe("original");
        file.location = "staged";
      },
      async verifyStaged(file) {
        expect(file.location).toBe("staged");
        return file;
      },
      async remove(file, witness) {
        expect(witness).toBe(file);
        file.location = "absent";
      },
      async restore(file) {
        if (file.location === "absent") return "absent";
        file.location = "original";
        return "present";
      },
    },
  };
  return { job, state, finished, superseded, locations: () => files.map(file => file.location) };
}

test("interruption after staging leaves a restartable absent and staged pair", async () => {
  const f = fixture();
  await expect(evict({
    ...f.job,
    async revalidate(file) {
      if (file.id === "b" && file.location === "staged") throw new Error("Lease lost");
    },
  })).rejects.toThrow("Lease lost");
  expect(f.locations()).toEqual(["absent", "staged"]);
  expect(f.finished).toEqual([]);
  expect(f.superseded).toEqual([]);

  expect(await evict(f.job)).toBe("evicted");
  expect(f.locations()).toEqual(["absent", "absent"]);
  expect(f.finished).toEqual([["a", "b"]]);
  expect(f.superseded).toEqual([]);
});

test("demand returning after unlink restores only the surviving file", async () => {
  const f = fixture("original", "staged");
  f.job.supersedingRevision = () => f.job.files[0]!.location === "absent" ? 7 : null;
  expect(await evict(f.job)).toBe("superseded");
  expect(f.locations()).toEqual(["absent", "original"]);
  expect(f.finished).toEqual([]);
  expect(f.superseded).toEqual([{ revision: 7, evidence: { present: ["b"], absent: ["a"] } }]);
});

test("failed restoration cannot finalize a partially checked set", async () => {
  const f = fixture("staged", "staged");
  f.job.supersedingRevision = () => 8;
  const restore = f.job.storage.restore;
  f.job.storage.restore = async (file, revision) => {
    if (file.id === "b") throw new Error("Restore blocked");
    return restore(file, revision);
  };
  await expect(evict(f.job)).rejects.toThrow("Restore blocked");
  expect(f.locations()).toEqual(["original", "staged"]);
  expect(f.finished).toEqual([]);
  expect(f.superseded).toEqual([]);
});

test("unknown eviction permission leaves the view and storage untouched", async () => {
  const f = fixture();
  f.job.assertCurrent = () => { throw new Error("Permission unknown"); };
  await expect(evict(f.job)).rejects.toThrow("Permission unknown");
  expect(f.state).toEqual({ retired: false, prepared: false });
  expect(f.locations()).toEqual(["original", "original"]);
  expect(f.finished).toEqual([]);
  expect(f.superseded).toEqual([]);
});

test.each(["set", "member"] as const)("independent %s proof precedes fresh playback at both fences", async scope => {
  const f = fixture();
  const observations: string[] = [];
  f.job.safety = {
    kind: "independent", scope,
    async inventory() { observations.push("inventory"); },
    async seeds(members, current) {
      expect(current.id).toBe("a");
      expect(members.map(m => m.id)).toEqual(scope === "set" ? ["a", "b"] : ["a"]);
      observations.push("seeds");
      return {state: "verified-independent-seed-store"};
    },
    async playback() {
      observations.push("playback");
      return f.locations()[0] === "original";
    },
  };
  await expect(evict(f.job)).rejects.toThrow("post-hash");
  expect(observations).toEqual(["inventory", "seeds", "playback", "inventory", "seeds", "playback"]);
  expect(f.locations()).toEqual(["staged", "original"]);
  expect(f.finished).toEqual([]);
});
