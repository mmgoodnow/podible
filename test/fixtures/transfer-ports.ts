import { spyOn } from "bun:test";
import * as lifecycle from "../../src/worker/lifecycle/providers";

// Keep the production storage roots, search and tracker client. Labs use
// their private daemon, while browser tests can supply local metainfo too.
export function transferPorts(client:lifecycle.Providers["client"], metainfo?:lifecycle.Providers["metainfo"]) {
  const create=lifecycle.providers;
  if ("mock" in create) throw Error("Bind transfer providers in one fixture scope");
  return spyOn(lifecycle,"providers").mockImplementation((...args)=>{
    const {rootId,root,contentRoot,search,metainfo:fetch}=create(...args);
    return {rootId,root,contentRoot,search,metainfo:metainfo ?? fetch,client};
  });
}
