import { assignPart, completeParts, resumeParts, type PartOutput } from "@podible/engine/parts";
import { ChoiceStore } from "@podible/lifecycle/coordination";
import { fileManifest, provenFiles } from "@podible/lifecycle/store";
import { cancelledExecution, executionJoin } from "../execution-link";
import { assignDestination, writerDestination, requireDestination } from "./writer-destinations";

export class AcquisitionParts extends ChoiceStore {
  protected readonly assignment = assignPart;

  requestedParts(request:number, version:number) {
    const parts:Record<number,{releaseId:number;writer:number}> = {};
    const rows = this.db.query<{position:number;releaseId:number;writer:number;type:string;key:string|null},[number,string]>(`
      SELECT d.position,j.release_id AS releaseId,j.id AS writer,j.type,j.dedupe_key AS key
      FROM lifecycle_contributions d JOIN jobs j ON j.id=d.job_id AND j.acquisition_id=d.acquisition_id
      WHERE d.requested_by=? AND d.version_id=? AND d.purpose='specific'
        AND d.acquisition_id='book:'||j.release_id ORDER BY j.id`).all(request,"book:"+version);
    for (const {position,type,key,...writer} of rows) {
      const prior = parts[position];
      if (prior ? type !== "import" || key !== "download:"+prior.writer+":import" || prior.releaseId !== writer.releaseId
                : type !== "download") throw Error("Conflicting part writers");
      parts[position] = writer;
    }
    return parts;
  }

  protected cancelled(writer:number) {
    return !!this.db.query(`SELECT 1 FROM jobs j ${executionJoin}
      WHERE j.id=? AND ${cancelledExecution(this.db)}`).get(writer);
  }

  assignSource(binding:{id:string;writer:number;position:number;offer:string;releaseId:number;transfer:string},
    destination:Parameters<typeof assignDestination>[2]) {
    this.writing();
    const {writer,position,releaseId,id} = binding;
    this.db.transaction(() => {
      if (id !== "book:"+destination.manifestationId ||
          !assignDestination(this.db,writer,destination,position,releaseId))
        throw Error("Unbound contribution");
      this.bind({...binding,release:"book:"+releaseId});
      if (!position) this.pinCoordinator(id,writer,writer);
    })();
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
    // An inline writer can have discarded an earlier multipart offer.
    const authorized = this.db.query(`
      SELECT 1
      FROM lifecycle_versions v JOIN jobs j USING(acquisition_id)
      WHERE v.id=?1 AND j.id=?2
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=j.id AND role<>'inline')
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=v.id OR id=v.id)
    `).get(version,writer);
    return authorized ? {id:version,writer,release:origin.release,transfer:origin.transfer} : null;
  }

  // A local re-import grants no registration rights. Prove the job, the
  // release and the entire file set. Even one managed edge rules it out.
  localOutput(version:string, output:PartOutput) {
    if (!output.files.length || !output.nativeId || new Set(output.files).size !== output.files.length) return null;
    const files = this.db.query<{file:string},[string,number,string,string]>(`
      SELECT s.file_id AS file FROM lifecycle_versions v
      JOIN jobs j USING(acquisition_id)
      JOIN lifecycle_acquisition_releases r USING(acquisition_id)
      JOIN lifecycle_file_sources s ON s.version_id=v.id AND s.acquisition_id=v.acquisition_id
      WHERE v.id=?1 AND j.id=?2 AND r.release_id=?3 AND v.file_manifest=${fileManifest}
        AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=v.id OR id=v.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=j.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=j.acquisition_id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_version_transfers WHERE version_id=v.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_transfers WHERE native_id=?4)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_version_files f LEFT JOIN lifecycle_file_sources x USING(version_id,item_id,file_id)
          WHERE f.version_id=v.id AND x.acquisition_id IS NOT v.acquisition_id)
      ORDER BY s.file_id`).all(version,output.writer,output.release,output.nativeId);
    const expected = new Set(output.files);
    if (files.length !== expected.size || !files.every(row => expected.delete(row.file))) return null;
    return {id:version,local:output};
  }

  proof(version:string, role:"inline"|"delegate", outputs:readonly PartOutput[]) {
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
    return completeParts(choice,role,outputs,origins) ? {...choice,origins} : null;
  }

  assertPrefix(id:string,writer:number,parts:readonly {release:string;transfer:string}[],through:number) {
    const group = this.get(id);
    const owner = {id:writer,state:"live" as const,outstanding:true};
    if (!group || !resumeParts(group,parts.map((part,i) => ({
      offer:part.release, source:i <= through ? {...part,writer:owner} : undefined,
    })),{writer,through}))
      throw new Error("Mismatched selection checkpoint");
  }
}
