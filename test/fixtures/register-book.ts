import { prepareBookDownload } from "../../src/media/book-torrents";
import { submitDownloads } from "../../src/media/transfer-manager";

export async function registerBookDownload<T>(...args:Parameters<typeof prepareBookDownload<T>>) {
  const {results} = await submitDownloads(args[0],{
    parts:[args], prepare:part => prepareBookDownload(...part), rejected:() => false,
  });
  return results[0]!;
}
