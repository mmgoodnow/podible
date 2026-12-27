import { expect } from "bun:test";
import { join } from "node:path";
import { mkdir, copyFile, readdir } from "node:fs/promises";
import { Database } from "bun:sqlite";
import { calls } from "./lifecycle-client";

export async function worker(root:string,mode:string,clock?:number) {
  const child=Bun.spawn([process.execPath,join(import.meta.dir,"lifecycle-worker.ts"),root,mode,
    ...(clock===undefined ? [] : [String(clock)])],
    {stdout:"pipe",stderr:"pipe",timeout:20000});
  const [code,stderr,stdout]=await Promise.all([child.exited,new Response(child.stderr).text(),new Response(child.stdout).text()]);
  if(code!==0 && child.signalCode!=="SIGKILL") throw Error(stderr+" "+stdout);
  return child.signalCode;
}
export const query=(db:Database,sql:string)=>db.query(sql).values();
export const ownership=(db:Database)=>Object.fromEntries([
  "lifecycle_transfers","lifecycle_versions","lifecycle_publications","lifecycle_files",
  "lifecycle_source_pairs","lifecycle_version_files",
].map(table=>[table,db.query("SELECT * FROM "+table).all()]));

export async function stoppedCopy(db:Database,root:string,tag:string,clock?:number) {
  const stopped=join(root,tag);
  await mkdir(stopped);
  for (const file of await readdir(root))
    if (file==="catalog-enabled" || file==="offerings.json" || /\.(m4b|mkv|epub)$/.test(file))
      await copyFile(join(root,file),join(stopped,file));
  db.run("VACUUM INTO ?",[join(stopped,"app.sqlite")]);
  const stopDb=new Database(join(stopped,"app.sqlite"));
  const changes=(d:Database)=>({
    ownership:ownership(d),
    acquisitions:query(d,"SELECT id,reason FROM lifecycle_acquisitions ORDER BY id"),
    deliveries:query(d,"SELECT * FROM lifecycle_engine_deliveries ORDER BY acquisition_id,release_id"),
    arrivals:query(d,"SELECT id,feed_id,payload_json FROM release_inbox ORDER BY id"),
    library:query(d,"SELECT event_id,event,decision FROM lifecycle_engine_events WHERE acquisition_id IS NULL ORDER BY id"),
    notices:query(d,"SELECT * FROM app_state WHERE key LIKE 'notifications:delivery:v1:%' ORDER BY key"),
    decisions:query(d,"SELECT decision FROM lifecycle_engine_events WHERE decision IS NOT NULL ORDER BY acquisition_id,turn"),
  });
  const initial=changes(stopDb);
  await worker(stopped,"stop",clock);
  expect(changes(stopDb), "Intake cannot authorize an effect before step").toEqual(initial);
  stopDb.close();
  return calls(stopped);
}
