import { defaultSettings } from "@podible/application/settings";
import { prepareBookStorage } from "../../src/library/book-storage";
import { validateDirectory } from "../../src/media/book-torrents";
import { initializeManagedContent } from "../../src/media/library-view";
import { downloadLocation } from "../../src/worker/lifecycle/providers";
import { prepareCanonicalDownload } from "../../src/media/canonical-download";
import { inspectMetainfo } from "../../src/media/metainfo";
import type { TorrentClient } from "../../src/media/torrent-client";
import type { TestStores } from "./stores";

// Set up historical custody for storage, import and control tests. No
// selection, retry, submission callback or acquisition is involved.
export async function bookFiles(repo: TestStores, root: string, bookId: number, metainfo: Uint8Array,
  client: TorrentClient) {
  const metadata = inspectMetainfo(metainfo);
  const contentRoot = await prepareBookStorage(root);
  const {root:rootPath} = downloadLocation(defaultSettings({libraryRoot:root}), "ebook");
  const binding = repo.bookTorrents.reserve({
    rootPath,rootToken:await initializeManagedContent(rootPath), bookId, clientId:client.id, infoHash:metadata.infoHash,
    layout:client.capabilities.canonicalDownloads ? "canonical" : metadata.files,
  });
  const sourceRoot = await validateDirectory(binding,true);
  if (client.capabilities.canonicalDownloads) {
    await prepareCanonicalDownload({contentRoot,sourceRoot,clientId:client.id,metainfo,allowCreate:true});
  }
  return {binding,ref:{clientId:client.id,nativeId:metadata.infoHash},
    location:{rootId:binding.root_id,relativePath:binding.relative_path}};
}

export async function storedBookTorrent(repo: TestStores, root: string, bookId: number, metainfo: Uint8Array,
  client: TorrentClient) {
  const {binding,location} = await bookFiles(repo,root,bookId,metainfo,client);
  await client.ensureAdded({metainfo,location});
  return binding;
}
