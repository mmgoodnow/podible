import { dbSql, typedAll } from "@podible/database";
import { assignPart } from "@podible/engine/parts";
import { ChoiceStore } from "@podible/lifecycle/coordination";
import { LifecycleStore } from "@podible/lifecycle/store";
import { destinationApproval, placeDestination } from "@podible/lifecycle/contributions";
import { writerDestination, requireDestination } from "./writer-destinations";

type Order = {id:string;writer:number};

export class AcquisitionParts extends ChoiceStore {
  protected readonly assignment = assignPart;

  // A failed slot assignment must roll back the source and consumer together.
  attachSource(input:Parameters<LifecycleStore["attach"]>[0],position:number,ordered?:Order,phase?:"settle-add") {
    this.writing();
    this.db.transaction(() => {
      new LifecycleStore(this.db).attach(input,phase);
      if (ordered) this.bind({...ordered,position,offer:input.release.id,release:input.release.id,transfer:input.transfer.id});
    })();
  }

  place(job:Parameters<typeof writerDestination>[1],releaseId:number,part:number,edition:number,reference:string) {
    this.writing();
    const source = this.destination(job,part);
    if (!source || source.releaseId !== releaseId || job.type !== "acquire")
      throw Error("Book writer changed before placement");
    const version = "book:"+edition;
    placeDestination(this.db,job.id,source.contributionId,version,reference);
    this.pinCoordinator(version,job.id,job.id);
    if (this.source(job,releaseId)?.manifestationId !== edition) throw Error("Book placement mismatch");
  }

  source(job:Parameters<typeof writerDestination>[1], releaseId:number) {
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_contributions").select("part").where("job_id", "=", job.id)
      .where("release_id", "=", "book:" + releaseId).where("purpose", "!=", "history").limit(2));
    if (rows.length !== 1) return null;
    const {part} = rows[0]!;
    const grant = this.destination(job,part);
    if (!grant || grant.releaseId !== releaseId) return null;
    const pending = job.type === "acquire" && grant.manifestationId === null;
    const approval = pending && grant.transfer
      ? destinationApproval(this.db,job.id,grant.contributionId) : undefined;
    if (pending && !approval) return null;
    return {...grant,part,approval};
  }

  destination(job:Parameters<typeof writerDestination>[1], part=0) {
    return writerDestination(this.db,job,part);
  }

  requireDestination(job:Parameters<typeof requireDestination>[1]) {
    return requireDestination(this.db,job);
  }
}
