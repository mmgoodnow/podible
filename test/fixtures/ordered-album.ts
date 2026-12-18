import { existsSync,writeFileSync } from "node:fs";
import { join } from "node:path";
import { albumClients } from "./album";
import { coverage, position } from "./album-family";

// A ready cue sheet identifies both tracks on the same physical file.
export function orderedAlbum(root:string) {
  const {services} = albumClients(root);
  const family = services.families[0]!;
  family.position = position;
  family.coverage = (scope, files) => coverage(existsSync(join(root, "complete.cue")), scope, files);
  const publish = services.publish;
  services.publish = async (version,rows)=>{
    await publish(version,rows);
    writeFileSync(join(root,"published.json"),JSON.stringify(rows),{flag:"wx"});
  };
  return services;
}
