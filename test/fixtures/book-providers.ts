import { spyOn } from "bun:test";
import { inspectMetainfo } from "../../src/media/metainfo";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import * as lifecycle from "../../src/worker/lifecycle/providers";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import type { MockBookTorrentClient } from "../mocks/book-torrents";

export function bookTorrent(title: string, filename: string, bytes: Buffer) {
  return bookOffer(title, bookTorrentMetainfo(filename, bytes));
}

export function bookOffer(title: string, torrentBytes: Uint8Array) {
  const {infoHash, size} = inspectMetainfo(torrentBytes);
  return {title, torrentBytes, infoHash, sizeBytes:size, provider:"Fixture",
    providerGuid:infoHash, url:"https://fixture.invalid/"+infoHash};
}

export function bookProviders(client: MockBookTorrentClient, parts: () => readonly ReturnType<typeof bookTorrent>[]) {
  let searches = 0;
  const provider: typeof lifecycle.providers = (settings, format) => {
    const location = lifecycle.downloadLocation(settings, format);
    if (location.rootId !== "books" || location.root !== client.root) throw Error("Unexpected book library");
    return {
      ...location, client,
      async search(query) {
        if (!query.trim()) throw Error("Unexpected empty book search");
        searches++;
        return { offers:parts().map(({torrentBytes,providerGuid,...part},i) => releaseOfferFromResult({
          ...part, guid:providerGuid, mediaType:location.media, seeders:10-i, leechers:0, raw:{},
        })) };
      },
      async metainfo(offer) {
        const part = parts().find(part => part.url === offer.url);
        if (!part || offer.infoHash && offer.infoHash !== part.infoHash) throw Error("Unexpected book release");
        return part.torrentBytes;
      },
    };
  };
  function ports() {
    if ("mock" in lifecycle.providers) throw Error("Bind mixed providers in a single fixture scope");
    return spyOn(lifecycle,"providers").mockImplementation(provider);
  }
  return { provider, ports, get searches(){return searches;} };
}
