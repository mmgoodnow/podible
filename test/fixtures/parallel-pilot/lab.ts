import { operationRow } from "../operation-row";
import type { Database } from "bun:sqlite";
import { appendFileSync, writeFileSync, renameSync } from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { TestStores } from "../stores";

// Only synthetic call IDs go here. The trace survives SIGKILL independently
// of both workers, like the external provider's record of a paid request.
export function lab(root: string, fault: string) {
  const trace = (event: string) => appendFileSync(path.join(root, "calls"), event + "\n");
  const checkpoint = async (point: string) => {
    if (point !== fault) return;
    writeFileSync(path.join(root, "paused.tmp"), point);
    renameSync(path.join(root, "paused.tmp"), path.join(root, "paused"));
    for (;;) await Bun.sleep(100);
  };
  return { root, fault, trace, checkpoint };
}
export type Lab = ReturnType<typeof lab>;

export function initParts(db: Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS pilot_parts(
    run TEXT NOT NULL REFERENCES pilot_runs(id), kind TEXT NOT NULL,
    member INTEGER NOT NULL, value TEXT NOT NULL CHECK(json_valid(value)),
    PRIMARY KEY(run,kind,member)
  ) STRICT`);
}

// One owner per run. Siblings persist independently; the parent must drain
// every in-flight write before surrendering its lease on failure.
export function parts(db: Database, repo: TestStores, jobId: number, guard: () => void) {
  const id = operationRow(repo.db, jobId)!.id;
  return {
    async map<T, U>(
      kind: "probe" | "adopt" | "boundary",
      items: T[],
      key: (item: T) => number,
      width: number,
      schema: z.ZodType<U>,
      work: (item: T) => Promise<U>,
      afterBatch?: (n: number) => Promise<void>,
    ) {
      const output: U[] = [];
      for (let start = 0; start < items.length; start += width) {
        const group = items.slice(start, start + width);
        const settled = await Promise.allSettled(
          group.map(async (item) => {
            guard();
            const index = key(item);
            const saved = db
              .query<
                { value: string },
                [string, string, number]
              >("SELECT value FROM pilot_parts WHERE run=? AND kind=? AND member=?")
              .get(id, kind, index);
            if (saved) return schema.parse(JSON.parse(saved.value));
            const value = schema.parse(await work(item));
            repo.jobs.transaction(() => {
              guard();
              db.run("INSERT INTO pilot_parts VALUES(?,?,?,?)", [id, kind, index, JSON.stringify(value)]);
            });
            return value;
          }),
        );
        for (const result of settled) {
          if (result.status === "rejected") throw result.reason;
          output.push(result.value);
        }
        await afterBatch?.(output.length);
      }
      return output;
    },
    clear(kind: "probe" | "adopt" | "boundary") {
      guard();
      db.run("DELETE FROM pilot_parts WHERE run=? AND kind=?", [id, kind]);
    },
  };
}
export type Parts = ReturnType<typeof parts>;
