import { assignPart, completeParts, type PartOutput } from "@podible/engine/parts";
import { ChoiceStore } from "@podible/lifecycle/coordination";
import { fileManifest, InventoryStore, LifecycleStore, provenFiles, ReleaseStore } from "@podible/lifecycle/store";
import { approveDestination, contributionOffer, destinationApproval, placeDestination } from "@podible/lifecycle/contributions";
import { cancelledExecution, executionJoin } from "../execution-link";
import { assignDestination, writerDestination, requireDestination, selfRequest } from "./writer-destinations";

type BookPart = {id:string|null;writer:number;position:number;offer:string;releaseId:number;transfer:string};
type Destination = Parameters<typeof assignDestination>[2];
type Order = {id:string;writer:number};

export class AcquisitionParts extends ChoiceStore {
  protected readonly assignment = assignPart;

  requestedParts(request:number, version:number) {
    const parts:Record<number,{releaseId:number;writer:number}> = {};
    const rows = this.db.query<{position:number;releaseId:number;writer:number;type:string;key:string|null},[number,string]>(`
      SELECT d.position,b.id AS releaseId,j.id AS writer,j.type,j.dedupe_key AS key
      FROM lifecycle_contributions d JOIN jobs j ON j.id=d.job_id
      JOIN book_offers b ON 'book:'||b.id=d.release_id AND b.book_id=j.book_id AND b.media_type='audio'
      JOIN lifecycle_release_sources s ON s.release_id=d.release_id AND s.acquisition_id=d.acquisition_id
      WHERE d.version_id=?2 AND ((d.requested_by=?1 AND d.purpose='specific'
        AND j.acquisition_id=d.acquisition_id AND j.release_id=b.id)
        OR (j.id=?1 AND ${selfRequest})) ORDER BY j.id`).all(request,"book:"+version);
    for (const {position,type,key,...writer} of rows) {
      const prior = parts[position];
      if (prior ? type !== "import" || key !== "download:"+prior.writer+":import" || prior.releaseId !== writer.releaseId
                : type !== "download" && type !== "acquire") throw Error("Conflicting part writers");
      parts[position] = writer;
    }
    if (new Set(Object.values(parts).map(part => part.writer)).size > 1)
      throw Error("Conflicting part writers");
    return parts;
  }

  private cancelled(writer:number) {
    return !!this.db.query(`SELECT 1 FROM jobs j ${executionJoin}
      WHERE j.id=? AND ${cancelledExecution(this.db)}`).get(writer);
  }

  // The source proof and its ordered slot are one commit. A failed slot
  // assignment must not leave a consumer behind on an interrupted add.
  private contribute(position:number, ordered:Order|undefined,
    record:()=>{offer:string;release:string;transfer:string}, coordinator?:Order) {
    this.writing();
    this.db.transaction(() => {
      const source = record();
      if (ordered) this.bind({...ordered,position,...source});
      if (coordinator) this.pinCoordinator(coordinator.id,coordinator.writer,coordinator.writer);
    })();
  }

  attachSource(input:Parameters<LifecycleStore["attach"]>[0],position:number,ordered?:Order,phase?:"settle-add") {
    this.contribute(position,ordered,() => {
      new LifecycleStore(this.db).attach(input,phase);
      return {offer:input.release.id,release:input.release.id,transfer:input.transfer.id};
    });
  }

  assignSource({writer,position,releaseId,id,offer,transfer}:BookPart,destination:Destination,candidate?:unknown) {
    const group = id && this.get(id);
    const owner = id ? {id,writer} : undefined;
    this.contribute(position,group ? owner : undefined,() => {
      const release = "book:"+releaseId;
      // A fallback restarts its slot numbering, not the writer's output numbering.
      const next = this.db.query<{part:number},[number,string]>(`
        SELECT coalesce(max(part)+1,0) AS part FROM lifecycle_contributions WHERE job_id=?
        HAVING count(*) FILTER (WHERE release_id=? AND purpose<>'history')=0`).get(writer,release);
      if (!next || id !== (destination.manifestationId == null ? null : "book:"+destination.manifestationId) ||
          (id === null) !== !!candidate ||
          (group ? group.version !== id || group.owner !== writer || destination.sequenceInManifestation !== position : position !== 0) ||
          !offer || !assignDestination(this.db,writer,destination,next.part,releaseId))
        throw Error("Unbound contribution");
      const registered = this.db.query<{contribution:number;acquisition:string;key:string;shared:number},[number,number,string,string]>(`
        SELECT d.id AS contribution,d.acquisition_id AS acquisition,${contributionOffer} AS key,EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers x
          WHERE x.transfer_id=d.transfer_id AND x.acquisition_id<>d.acquisition_id) AS shared
        FROM lifecycle_contributions d WHERE d.job_id=? AND d.part=? AND d.transfer_id=? AND d.release_id=?`)
        .get(writer,next.part,transfer,release);
      if (!registered) throw Error("Unbound contribution");
      if (registered.key !== offer) {
        if (!registered.shared || this.db.query(`SELECT 1 FROM lifecycle_source_pairs
          WHERE acquisition_id=? AND transfer_id=? AND release_id GLOB 'offer:*'`).get(registered.acquisition,transfer))
          throw Error("Unbound contribution");
        const releases = new ReleaseStore(this.db);
        releases.reserve("offer:"+offer);
        releases.attach(registered.acquisition,"offer:"+offer);
        new InventoryStore(this.db).pair(registered.acquisition,transfer,"offer:"+offer);
      }
      if (id === null) approveDestination(this.db,writer,registered.contribution,candidate);
      return {offer,release,transfer};
    },destination.sequenceInManifestation === 0 ? owner : undefined);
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
    const rows = this.db.query<{part:number},[number,string]>(`
      SELECT part FROM lifecycle_contributions WHERE job_id=? AND release_id=? AND purpose<>'history'
      LIMIT 2`).all(job.id,"book:"+releaseId);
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

  private singleWriter(version:string, writer:number, origin:{release:string;transfer:string}) {
    if (!writer) return null;
    // Only the version's own acquisition can supply a lone output. Never
    // treat a surviving member of an ordered choice as a singleton.
    // The owner can have discarded an earlier multipart offer.
    const authorized = this.db.query(`
      SELECT 1
      FROM lifecycle_versions v JOIN jobs j ON j.id=?2
      WHERE v.id=?1
        AND ((j.acquisition_id=v.acquisition_id AND (j.type IN ('item_lifecycle','torrent_reuse')
          OR (j.type IN ('download','import') AND 'book:'||j.release_id=?3)))
          OR (j.type='acquire' AND j.acquisition_id=v.coordinator_id
          AND EXISTS (SELECT 1 FROM lifecycle_contributions d WHERE d.version_id=v.id AND d.job_id=j.id
            AND d.position=0 AND d.acquisition_id=v.acquisition_id AND d.release_id=?3 AND d.transfer_id=?4)))
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts p JOIN lifecycle_choices c ON c.id=p.choice_id
          WHERE p.writer_job_id=j.id AND c.owner_job_id IS NOT j.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=v.id OR id=v.id)
    `).get(version,writer,origin.release,origin.transfer);
    return authorized ? {id:version,writer,release:origin.release,transfer:origin.transfer} : null;
  }

  // A local re-import grants no registration rights. Prove the job, the
  // release and the entire file set. Even one managed edge rules it out.
  localOutput(version:string, output:PartOutput) {
    if (!output.files.length || !output.nativeId || new Set(output.files).size !== output.files.length) return null;
    const files = this.db.query<{file:string},[string,number,string,string]>(`
      SELECT s.file_id AS file FROM lifecycle_versions v
      JOIN jobs j USING(acquisition_id)
      JOIN lifecycle_release_sources r ON r.acquisition_id=v.acquisition_id AND r.release_id='book:'||j.release_id
      JOIN lifecycle_file_sources s ON s.version_id=v.id AND s.acquisition_id=r.acquisition_id AND s.part=r.part
      WHERE v.id=?1 AND j.id=?2 AND r.release_id=?3 AND v.file_manifest=${fileManifest}
        AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=v.id OR id=v.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=j.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=j.acquisition_id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_version_origins WHERE version_id=v.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_transfers WHERE native_id=?4)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_version_files f LEFT JOIN lifecycle_file_sources x USING(version_id,item_id,file_id)
          WHERE f.version_id=v.id AND (x.acquisition_id IS NOT r.acquisition_id OR x.part IS NOT r.part))
      ORDER BY s.file_id`).all(version,output.writer,output.release,output.nativeId);
    const expected = new Set(output.files);
    if (files.length !== expected.size || !files.every(row => expected.delete(row.file))) return null;
    return {id:version,local:output};
  }

  proof(version:string, outputs:readonly PartOutput[]) {
    if (!outputs.length || outputs.some(output => this.cancelled(output.writer))) return null;
    const rows = this.db.query<{choiceId:string|null;file:string;release:string;transfer:string;nativeId:string;clientId:string},[string]>(`
      SELECT o.choice_id AS choiceId,o.file_id AS file,o.release_id AS release,o.transfer_id AS transfer,
        o.native_id AS nativeId,o.client_id AS clientId
      FROM (${provenFiles}) o
      WHERE o.version_id=? AND (o.choice_id IS NOT NULL OR o.acquisition_id=o.version_acquisition_id)
      ORDER BY o.item_id,o.sequence,o.file_id`).all(version);
    const row = rows[0];
    if (!row) return null;
    const choice = row.choiceId === null ? this.singleWriter(version,outputs[0]!.writer,row) : this.get(row.choiceId);
    if (!choice || ("version" in choice && choice.version !== version)) return null;
    const origins = rows.map(({choiceId,...origin}) => origin);
    return completeParts(choice,outputs,origins) ? {...choice,origins} : null;
  }
}
