import type { Database } from "bun:sqlite";
import { z } from "zod";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { dbSql, typedAll, typedGet, typedRun } from "./typed";

const commandKind = z.enum(["enqueue", "cancel", "retry"]);

// Both workers read execution links. Only an unconverted database can write
// journal commands or assign an owner token. Recheck under the writer lock.
export class JobLinks {
  constructor(private db: Database, private guard: () => void, private converted: () => boolean) {}

  private journalWrite<T>(fn: SyncTransactionCallback<T>) {
    return immediateTransaction(this.db, () => {
      this.guard();
      this.assertJournal();
    }, fn);
  }

  assertJournal() {
    if (this.converted() || this.db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='operation_cutover'").get())
      throw new Error("Cannot modify journal ownership after cutover");
  }

  link(jobId: number) {
    return typedGet(this.db, dbSql.selectFrom("job_executions").select(["run_id", "owner_token"]).where("job_id", "=", jobId));
  }

  generation(jobId: number) {
    return typedGet(this.db, dbSql.selectFrom("jobs").select("execution_generation").where("id", "=", jobId))?.execution_generation ?? null;
  }

  commands() {
    return typedAll(this.db, dbSql.selectFrom("job_commands").selectAll().orderBy("id"))
      .map(row => ({ ...row, kind: commandKind.parse(row.kind) }));
  }

  has(jobId: number, kind?: z.infer<typeof commandKind>) {
    let query = dbSql.selectFrom("job_commands").select("id").where("job_id", "=", jobId);
    if (kind) query = query.where("kind", "=", kind);
    return !!typedGet(this.db, query.limit(1));
  }

  private current(jobId: number) {
    return dbSql.selectFrom("job_commands as c").innerJoin("jobs as j", "j.id", "c.job_id")
      .select("c.id").where("c.job_id", "=", jobId).whereRef("c.generation", "=", "j.execution_generation");
  }

  cancelling(jobId: number) {
    return !!typedGet(this.db, this.current(jobId).where("c.kind", "=", "cancel").limit(1));
  }

  acknowledge(id: number) {
    this.journalWrite(() => typedRun(this.db, dbSql.deleteFrom("job_commands").where("id", "=", id)));
  }

  attach(jobId: number, runId: string, generation: number) {
    this.journalWrite(() => {
      if (this.generation(jobId) !== generation) return;
      typedRun(this.db, dbSql.insertInto("job_executions").values({ job_id: jobId, run_id: runId })
        .onConflict(oc => oc.column("job_id").doNothing()));
    });
  }

  own(jobId: number, runId: string, token: string, eligible: () => boolean) {
    return this.journalWrite(() => {
      if (!eligible() || this.cancelling(jobId)) return false;
      return !!typedRun(this.db, dbSql.updateTable("job_executions").set({ owner_token: token })
        .where("job_id", "=", jobId).where("run_id", "=", runId)).changes;
    });
  }

  private command(jobId: number, kind: z.infer<typeof commandKind>, payload: unknown = null) {
    const generation = this.generation(jobId);
    if (generation === null) throw new Error(`Job ${jobId} not found`);
    typedRun(this.db, dbSql.insertInto("job_commands").values({
      job_id: jobId, kind, generation, run_id: this.link(jobId)?.run_id ?? null,
      payload_json: JSON.stringify(payload), created_at: new Date().toISOString(),
    }));
  }

  enqueue(jobId: number, notBefore: string | null) {
    this.journalWrite(() => this.command(jobId, "enqueue", { notBefore }));
  }

  private release(jobId: number) {
    typedRun(this.db, dbSql.updateTable("job_executions").set({ owner_token: null }).where("job_id", "=", jobId));
  }

  cancel(jobId: number, reason: string | null) {
    this.journalWrite(() => {
      if (!this.cancelling(jobId)) this.command(jobId, "cancel", { reason });
      this.release(jobId);
    });
  }

  retry(jobId: number, cancelled: boolean) {
    this.journalWrite(() => {
      const cancelling = this.cancelling(jobId);
      if (!cancelling && typedGet(this.db, this.current(jobId).where(eb => eb.or([
        eb("c.kind", "=", "retry"),
        eb.and([eb("c.kind", "=", "enqueue"), eb.not(eb.exists(
          eb.selectFrom("job_executions as e").select("e.job_id").whereRef("e.job_id", "=", "c.job_id")))]),
      ])).limit(1))) return;
      this.release(jobId);
      if (!cancelled && !cancelling) return this.command(jobId, "retry");
      typedRun(this.db, dbSql.deleteFrom("job_executions").where("job_id", "=", jobId));
      typedRun(this.db, dbSql.updateTable("jobs").set(eb => ({
        execution_generation: eb("execution_generation", "+", 1),
      })).where("id", "=", jobId));
      this.command(jobId, "enqueue");
    });
  }
}

export type JobCommand = ReturnType<JobLinks["commands"]>[number];
