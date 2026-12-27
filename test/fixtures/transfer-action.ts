import { mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execute } from "../../src/worker/lifecycle/effects";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { at, boundary, journal, offer } from "./lifecycle-feed";

// Drive the same RSS reading, metadata retrieval, file reading and reducer as
// a worker, stopping at its first authorized add. Rebuild state for every I/O.
export async function transferAction(shared?:{root:string;client:MockBookTorrentClient}) {
  const root = shared?.root ?? await realpath(await mkdtemp(join(tmpdir(),"transfer-action-")));
  const client = shared?.client ?? new MockBookTorrentClient(root,"transmission:" + crypto.randomUUID());
  const host: typeof boundary = {...boundary, io:{...boundary.io,root,client}};
  const feed = journal(host);
  try {
    await feed.observe([offer(shared ? 2 : 1)]);
    await feed.reply();
    await feed.reply();
    const intent = (await feed.reply()).effects[0]!;
    const add = intent.action;
    if (add.kind !== "add") throw Error("Expected a reserved add");
    const ref = {clientId:client.id,nativeId:add.expected.revision};
    const location = {rootId:host.io.rootId,relativePath:add.placement.target};
    const send = () => execute(add,feed.session(),host);
    function lost() {
      feed.append({kind:"receipt",receipt:{intent:intent.id,at,result:{kind:"unknown",reason:"uncertain-effect"}}});
      const action = feed.decide().effects[0]!.action;
      if (action.kind !== "reconcile" || action.original !== intent.id) throw Error("Expected original add reconciliation");
    }
    return {root,client,feed,host,ref,location,add,send,lost, async [Symbol.asyncDispose]() {
      if (!shared) await rm(root,{recursive:true,force:true});
    }};
  } catch(error) {
    if (!shared) await rm(root,{recursive:true,force:true});
    throw error;
  }
}
