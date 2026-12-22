import { expect, test } from "bun:test";
import { bookJobs } from "./application-worker-books";
import { orderedJobs } from "./application-worker-ordered";
import { videoJobs } from "./application-worker-video";
import { workerSweep, type Sweep } from "./application-worker-probe";
import type { SelectionGrant } from "../../src/worker/acquisition-types";

// The sweep checks the exact argument graph at workerInvoker, then lets the
// real operation run through registration, transfer and publication.
async function integrations(hostile: boolean) {
  const sweep = workerSweep(hostile);
  const seen = new Set<string>();
  const probe: Sweep = {
    ...sweep,
    async run(f, turn) {
      const { kind, input, id } = turn;
      if (kind !== "acquire" && kind !== "movie_acquire" && kind !== "tv_acquire" && kind !== "item_lifecycle")
        return sweep.run(f, turn);
      const {repo} = f;
      const {acquisitionId} = f.db.query<{acquisitionId: string}, [number]>(
        "SELECT acquisition_id AS acquisitionId FROM jobs WHERE id = ?"
      ).get(id)!;
      const own = {acquisitionId, evidence: kind};
      const foreign = {acquisitionId: "another:" + id, evidence: "unrelated"};
      const [mine, other] = repo.jobs.transaction(() => [repo.rankings.save(own), repo.rankings.save(foreign)] as const);
      const expected = repo.jobs.acquisitionScope(repo.jobs.getJob(id)!);
      let captured: SelectionGrant | undefined;
      await sweep.run(f, {
        ...turn,
        inspect(d, check, attack) {
          turn.inspect?.(d, check, attack);
          const {task:grant} = d as {task:SelectionGrant};
          expect(grant).not.toHaveProperty("register");
          const {rankings} = grant;
          expect(rankings.read(mine)).toEqual(own);
          if (attack) {
            expect(() => rankings.read(other)).toThrow("Ranking belongs to a different acquisition");
            expect(() => rankings.save(foreign)).toThrow("Ranking belongs to a different acquisition");
          }
          captured = grant;
          expect(Reflect.apply(grant.scope, {job: null}, [input])).toEqual(expected);
          expect(grant.history().entries).toEqual([]);
          seen.add(kind);
        },
      });
      if (!captured) throw Error("Missing selection grant");
      if (hostile) {
        expect(captured.scope).toThrow("exclusive ownership");
        expect(captured.history).toThrow("exclusive ownership");
        expect(() => captured!.rankings.read(mine)).toThrow("exclusive ownership");
        expect(() => captured!.rankings.save(own)).toThrow("exclusive ownership");
      }
      expect(repo.rankings.read(other)).toEqual(foreign);
    },
  };
  await bookJobs(probe);
  await videoJobs(probe);
  await orderedJobs(probe);
  expect([...seen].sort()).toEqual(["acquire", "item_lifecycle", "movie_acquire", "tv_acquire"]);
}

test("S2 workers share integration capabilities", () => integrations(false), 30_000);
test("S2 workers reject excess authority", () => integrations(true), 30_000);
