import { existsSync,writeFileSync } from "node:fs";
import { join } from "node:path";
import { albumClients,tracks } from "./album";

// A ready cue sheet identifies both tracks on the same physical file.
export function orderedAlbum(root:string) {
  const {services} = albumClients(root);
  const family = services.families[0]!;
  family.position = id=>tracks.findIndex(track=>track.id===id);
  const coverage = family.coverage;
  family.coverage = (scope,files)=>{
    const matches = coverage(scope,files);
    return existsSync(join(root,"complete.cue")) ? matches : matches.slice(0,1);
  };
  const publish = services.publish;
  services.publish = async (version,rows)=>{
    await publish(version,rows);
    writeFileSync(join(root,"published.json"),JSON.stringify(rows),{flag:"wx"});
  };
  return services;
}
