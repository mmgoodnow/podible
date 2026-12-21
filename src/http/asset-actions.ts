import type { LifecycleStore } from "@podible/lifecycle/store";
import type { BookAssets } from "../library/book-assets";
import type { BookCatalog } from "../library/book-catalog";
import { currentTranscriptPath } from "../library/chapter-analysis";
import { buildManifestationChapters, streamAudioManifestation, streamExtension } from "../library/media";

type Playback = Parameters<typeof streamAudioManifestation>[1];
type Usage = { itemJobs: { store: Pick<LifecycleStore, "accessed"> } };

function playbackReads({ assets, chapters }: Playback): Playback {
  return {
    assets: { getManifestationWithContainers: assets.getManifestationWithContainers.bind(assets) },
    chapters: { transcript: chapters.transcript.bind(chapters), analysis: chapters.analysis.bind(chapters) },
  };
}

export function bindAssetIndex({ assets }: { assets: Pick<BookAssets, "listAssetsByBook" | "getAssetFiles"> }) {
  return (bookId: number) => assets.listAssetsByBook(bookId).map(asset => ({
    ...asset, files: assets.getAssetFiles(asset.id), stream_ext: streamExtension(asset),
  }));
}

export function bindStream(source: Playback & Usage & { catalog: Pick<BookCatalog, "getBookRow"> }) {
  const reads = playbackReads(source);
  const { catalog, itemJobs: { store } } = source;
  return async (request: Request, id: number) => {
    const target = reads.assets.getManifestationWithContainers(id);
    if (!target) return null;
    const { manifestation, containers } = target;
    const cover = catalog.getBookRow(manifestation.book_id)?.cover_path;
    const response = await streamAudioManifestation(request, reads, manifestation, containers, cover);
    if (request.method === "GET" && response.ok && response.body)
      store.accessed("audio:" + manifestation.book_id, "book:" + id);
    return response;
  };
}

export function bindChapters(source: Parameters<typeof buildManifestationChapters>[0]) {
  const reads = playbackReads(source);
  return async (id: number) => {
    const target = reads.assets.getManifestationWithContainers(id);
    return target && buildManifestationChapters(reads, target.manifestation, target.containers);
  };
}

export function bindTranscript({ assets, chapters }: Parameters<typeof currentTranscriptPath>[0]) {
  const reads = {
    assets: { getManifestationWithContainers: assets.getManifestationWithContainers.bind(assets) },
    chapters: { transcript: chapters.transcript.bind(chapters) },
  };
  return (id: number) => currentTranscriptPath(reads, id);
}

export function bindEbook({ assets, itemJobs: { store } }: Usage & {
  assets: Pick<BookAssets, "getAssetWithFiles" | "editions">;
}) {
  return async (id: number, download: boolean) => {
    const target = assets.getAssetWithFiles(id);
    if (!target) return null;
    const { asset: { book_id, manifestation_id, mime }, files: [first] } = target;
    if ((mime !== "application/epub+zip" && mime !== "application/pdf") ||
        !assets.editions(book_id).options.some(option => option.manifestation.kind === "ebook" &&
          option.containers.some(asset => asset.id === id)) || !first) return null;
    const file = Bun.file(first.path);
    if (!(await file.exists())) return null;
    if (download && manifestation_id && file.size) store.accessed("ebook:" + book_id, "book:" + manifestation_id);
    const name = (first.identity_path ?? first.source_path ?? first.path).split("/").pop() ?? `book-${id}`;
    return { file, mime, name };
  };
}
