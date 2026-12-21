import { existsSync,readFileSync,writeFileSync } from "node:fs";
import { join } from "node:path";
import { bindCatalogs } from "../../src/runtime/family-host";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { albumIntegrations,offer } from "./album";
import { orderedAlbumPolicy } from "./album-family";

export function orderedAlbum(root:string) {
  return bindCatalogs(orderedInstallation(root));
}

export function orderedInstallation(root:string) {
  const {clients,policy,records,downloads,sealed,manifestNames} =
    albumIntegrations(root,()=>existsSync(join(root,"complete.cue")),orderedAlbumPolicy);
  // Simulate an external daemon that outlives its caller. A second seal
  // cannot replace the first daemon receipt.
  const receipt = join(root,"daemon.json");
  const {id,nativeId} = offer("original").transfer;
  if (existsSync(receipt)) {
    const {row,path,name} = JSON.parse(readFileSync(receipt,"utf8"));
    records.set(id,row);
    downloads.set(nativeId,path);
    manifestNames.set(nativeId,name);
    sealed.add(nativeId);
  }
  const {client,publisher} = clients;
  const seal = client.sealDownload!;
  client.sealDownload = async ref => {
    await seal(ref);
    writeFileSync(receipt,JSON.stringify({row:records.get(id),path:downloads.get(nativeId),name:manifestNames.get(nativeId)}),{flag:"wx"});
  };
  const publish = publisher.publish;
  publisher.publish = async (version,rows)=>{
    await publish(version,rows);
    writeFileSync(join(root,"published.json"),JSON.stringify(rows),{flag:"wx"});
  };
  return linkFamilies([...productionFamilies, orderedRegistration(policy)], clients);
}
