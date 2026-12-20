import { prepareBookDownload } from "../../src/media/book-torrents";
import { submitDownloads } from "../../src/media/transfer-manager";

import { inspectMetainfo } from "../../src/media/metainfo";

type Args<T> = Parameters<typeof prepareBookDownload<T>>;

export async function registerBookDownload<T>(repo: Args<T>[0] & Parameters<typeof submitDownloads>[0], settings:Args<T>[1],id:number,bytes:Uint8Array,
  options:Args<T>[4],commit:Args<T>[5],media:Args<T>[6]) {
  const {results} = await submitDownloads(repo,{
    parts:[{bytes,metadata:inspectMetainfo(bytes)}], rejected:() => false,
    prepare:part => prepareBookDownload(repo,settings,id,part,options,commit,media),
  });
  return results[0]!;
}
