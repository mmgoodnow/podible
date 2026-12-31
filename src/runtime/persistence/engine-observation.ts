import { fileLocations } from "../../media/file-locations";
import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import { appendEvent, clearTarget } from "@podible/lifecycle/engine-commit";
import { awaitingEffect, transferObservation, lastDecision } from "@podible/lifecycle/engine-decision";
import { torrentLocation } from "@podible/lifecycle/registration";
import type { Action, Event, LayoutObservation } from "@podible/engine/values/engine";
import { boundTransfer, fileBindings } from "../../db/lifecycle/file-locations";
import type { LibraryStore } from "../../db/library-store";
import { readOnlyView } from "../../media/file-views";
import { rootIds, type RootId } from "../../media/managed-roots";
import { recoveryDigest } from "../../media/recovery-filesystem";
import type { MissingLink } from "../../media/seed-layout-evidence";
import type { TorrentClient, TorrentSnapshot } from "../../media/torrent-client";
import { withRegistrationLock } from "../../media/torrent-use";
import { controlTransfer } from "../../media/transfer-controls";
import type { TransferView } from "../../media/transfer-observation";

export type TransferScan = {
  active():void;
  log(message:string):void;
  cursor():string;
  saveCursor(next:string):void;
  connect(root:RootId):{root:string;rootId:RootId;client:Pick<TorrentClient,"inspect"|"id"> & TransferView["client"]};
  reuse(operation:string):Promise<TransferView|undefined>;
};

type Scan=TransferScan & Pick<LibraryStore,"transaction"> & {
  execute(session:NonNullable<Awaited<ReturnType<typeof observationSession>>>):Promise<unknown>;
};

// One immutable set of bindings per registration. Validate all members
// together before changing any of them, including on a replay.
function managedView(db:Database,id:string,connect:Scan["connect"]):TransferView|undefined {
  function capture() {
    const rows=fileBindings(db,[],[id]);
    if (!rows.length || rows.length>5000) return;
    const first=rows[0]!;
    const transfer=boundTransfer(db,first);
    if (!transfer) return;
    const locate=fileLocations(db);
    const missing:MissingLink[]=[];
    const paths=[];
    for (const row of rows) {
      const f=locate(row);
      if (!f?.projection || !f.source || !f.identity || f.observation.presence!=="present" ||
          f.status!=="idle" || f.projection.presence==="unknown") return;
      const link=readOnlyView({path:f.object,size:row.size,identity:f.identity},f.source);
      if (f.projection.presence==="missing") missing.push(link);
      else link.verify();
      paths.push([row,f.projection.id,f.observation.revision]);
    }
    return {first,transfer,missing,revision:recoveryDigest([transfer.registration,paths])};
  }
  const initial=capture();
  if (!initial) return;
  const {first,transfer,revision}=initial;
  const location=torrentLocation(JSON.parse(first.location));
  const root=rootIds.find(r=>r===location.rootId);
  if (!root) return;
  const io=connect(root);
  const {client}=io;
  if (io.rootId!==root || io.root!==transfer.placement.root || client.id!==first.clientId) return;
  const ref={clientId:first.clientId,nativeId:first.infoHash};
  const fresh=()=>{
    const latest=capture();
    if (!latest || latest.revision!==revision) throw Error("Changed registration or file bindings");
    return latest.missing;
  };
  return {
    ref,client,revision,read:()=>client.inspect(ref),blocked:()=>false,
    identity(row) {
      if (row.registrationDigest!==transfer.registration || row.ref.nativeId!==ref.nativeId ||
          row.ref.clientId!==ref.clientId || row.location.rootId!==root ||
          row.location.relativePath!==location.relativePath) throw Error("Changed registration");
      fresh();
    },
    authorize(row) { if (!row.seedOnly) throw Error("Unprotected registration"); },
    async layout(absent) {
      const missing=fresh();
      if (!absent && missing.length) throw Error("Incomplete protected layout");
      absent?.push(...missing);
    },
  };
}

function verified(row:TorrentSnapshot) {
  return row.complete && row.sizeBytes!==null && row.verifiedBytes===row.sizeBytes && row.uncheckedBytes===0 &&
    !row.integrityError && row.errorKind!=="storage" && row.errorKind!=="unknown";
}

async function observationSession(db:Database,scan:Pick<Scan,"active"|"transaction">,id:string,view:TransferView) {
  const {client,ref,revision}=view;
  const target="transfer-layout:"+id;
  const latest=()=>lastDecision(db,target);
  let previous=latest();
  const current=()=>{
    scan.active();
    if (latest()?.turn!==previous?.turn) throw Error("Stale transfer observation");
  };
  const append=(event:Event)=>{
    current();
    const state=event.kind==="layout-observed" ? transferObservation(event) : previous!.state;
    if (!state) return false;
    appendEvent(db,{id:crypto.randomUUID(),at:new Date().toISOString(),event},{target,state});
    previous=latest();
    return true;
  };
  const base={kind:"layout-observed" as const,target:id,revision,removable:!!view.removeMismatch,
    repairable:!!(client.quiesce && client.recheck && client.resumeSeedOnly)};
  const absent={...base,missing:false,blocked:false,protected:false,mismatch:false,verified:false};
  const inspect=async():Promise<LayoutObservation>=>{
    if (view.removing) return {...absent,state:"inactive",removing:true};
    const missing:MissingLink[]=[];
    await view.layout(missing);
    const row=await view.read();
    current();
    view.identity(row);
    if (missing.length && row.seedOnly) view.authorize(row);
    return {...base,missing:!!missing.length,state:row.state,verified:verified(row),protected:!!row.seedOnly,
      mismatch:row.integrityError==="piece-mismatch",blocked:view.blocked(),removing:false};
  };
  const perform=async(action:Action):Promise<LayoutObservation>=>{
    current();
    if (action.kind==="observe-transfer") return inspect();
    if (action.kind==="remove-registration" && view.removeMismatch) {
      await view.removeMismatch();
      return {...absent,state:"absent",removing:false};
    }
    // A link may disappear again after a committed check or resume. Feed
    // the new evidence back instead of replaying a now unsafe instruction.
    if (action.kind==="recheck-transfer" || action.kind==="resume-transfer") {
      const missing:MissingLink[]=[];
      await view.layout(missing);
      if (missing.length) return inspect();
    }
    const row=await view.read();
    if (action.kind!=="stop-transfer" && (!row.seedOnly || row.state==="downloading" || view.blocked() ||
        action.kind==="resume-transfer" && !verified(row))) return inspect();
    const guard=(seen:TorrentSnapshot)=>{
      current();
      view.identity(seen);
      if (action.kind==="stop-transfer") return;
      view.authorize(seen);
      if (!seen.seedOnly || seen.state==="downloading" || view.blocked()) throw Error("Changed seed protection");
      if (action.kind==="resume-transfer" && !verified(seen)) throw Error("Missing piece verification");
    };
    guard(row);
    if (action.kind==="stop-transfer") {
      if (row.state!=="inactive") await controlTransfer(client,"quiesce",ref,guard);
    } else if (action.kind==="repair-view") {
      if (row.state!=="inactive") return inspect();
      const missing:MissingLink[]=[];
      await view.layout(missing);
      scan.transaction(()=>{
        guard(row);
        for (const link of missing) link.restore();
      });
    } else if (action.kind==="recheck-transfer") {
      await view.layout();
      if (row.state!=="checking") await controlTransfer(client,"recheck",ref,guard);
    } else if (action.kind==="resume-transfer") {
      await view.layout();
      if (row.state==="inactive") await controlTransfer(client,"resumeSeedOnly",ref,guard);
    } else throw Error("Unexpected transfer action");
    return inspect();
  };

  const same=previous?.state.guards[0].revision===revision;
  const wake=same && previous?.last && previous.state.wakes[0];
  if (wake) {
    const observed=await inspect();
    const prior=previous!.state.receipts.at(-1)?.result;
    // Checking can take hours. Keep the pending wake across identical samples.
    if (prior && recoveryDigest(observed)===recoveryDigest(prior)) return;
    scan.transaction(()=>append({kind:"due",wake,signal:"transfer"}));
  } else if (!same || (previous?.last && !awaitingEffect(previous.last))) {
    const row=await inspect();
    if (!scan.transaction(()=>append(row))) return;
  }
  return {
    read() {
      current();
      previous=latest();
      if (!previous) throw Error("Lost transfer observation");
      return previous;
    },
    check:current,append,project(){},
    observe:async (action:Action)=>({result:await perform(action)}),
    finish() {
      scan.transaction(()=>clearTarget(db,target,previous!.turn));
      return {to:"done" as const};
    },
  };
}

export async function observeRegisteredTransfers(db:Database,scan:Scan) {
  scan.active();
  const rows=typedAll(db,sql<{id:string;clientId:string;infoHash:string;operation:string|null}>`
    SELECT t.id,t.client_id AS clientId,t.native_id AS infoHash,p.operation_id AS operation
    FROM lifecycle_transfers t LEFT JOIN lifecycle_reuse_plans p
      ON p.value_json->>'$.torrentId'=t.registration_id AND p.value_json->>'$.status'<>'removed'
    WHERE t.registration_id IS NOT NULL AND t.id>${scan.cursor()} ORDER BY t.id LIMIT 25`);
  for (const {id,clientId,infoHash,operation} of rows) {
    scan.active();
    try {
      await withRegistrationLock({clientId,infoHash},async()=>{
        const view=operation ? await scan.reuse(operation) : managedView(db,id,scan.connect);
        if (view?.ref.clientId!==clientId || view.ref.nativeId!==infoHash) return;
        const session=await observationSession(db,scan,id,view);
        if (session) await scan.execute(session);
      });
    } catch (error) {
      scan.active();
      if (error instanceof Error && error.name==="SQLiteError") throw error;
      scan.log("[stewardship] Transfer retained for ownership, layout or client reconciliation.");
    }
  }
  scan.active();
  scan.saveCursor(rows.length===25?rows.at(-1)!.id:"");
}
