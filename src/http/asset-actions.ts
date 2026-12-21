import type { LifecycleStore } from "@podible/lifecycle/store";
import type { BookAssets } from "../library/book-assets";
import type { BookCatalog } from "../library/book-catalog";
import { currentTranscriptPath } from "../library/chapter-analysis";
import { buildManifestationChapters, streamAudioManifestation, streamExtension } from "../library/media";

type Playback = Parameters<typeof streamAudioManifestation>[1];
type Accessed = LifecycleStore["accessed"];

export function bindAssetIndex({ assets }: { assets: Pick<BookAssets, "listAssetsByBook" | "getAssetFiles"> }) {
  return (bookId: number) => assets.listAssetsByBook(bookId).map(asset => ({
    id: asset.id, book_id: asset.book_id, kind: asset.kind, mime: asset.mime,
    total_size: asset.total_size, duration_ms: asset.duration_ms, stream_ext: streamExtension(asset),
    source_release_id: asset.source_release_id, manifestation_id: asset.manifestation_id,
    sequence_in_manifestation: asset.sequence_in_manifestation, created_at: asset.created_at, updated_at: asset.updated_at,
    files: assets.getAssetFiles(asset.id).map(({ id, asset_id, size, start, end, duration_ms, title, updated_at }) =>
      ({ id, asset_id, size, start, end, duration_ms, title, updated_at })),
  }));
}

export function bindStream(reads: Playback, getBookRow: BookCatalog["getBookRow"], accessed: Accessed) {
  return async (request: Request, id: number) => {
    const target = reads.assets.getManifestationWithContainers(id);
    if (!target) return null;
    const { manifestation, containers } = target;
    const cover = getBookRow(manifestation.book_id)?.cover_path;
    const response = await streamAudioManifestation(request, reads, manifestation, containers, cover);
    if (request.method === "GET" && response.ok && response.body)
      accessed("audio:" + manifestation.book_id, "book:" + id);
    return response;
  };
}

export function bindChapters(reads: Parameters<typeof buildManifestationChapters>[0]) {
  return async (id: number) => {
    const target = reads.assets.getManifestationWithContainers(id);
    return target && buildManifestationChapters(reads, target.manifestation, target.containers);
  };
}

export function bindTranscript({ assets, chapters }: Parameters<typeof currentTranscriptPath>[0]) {
  const reads = { assets, chapters: { transcript: chapters.transcript } };
  return (id: number) => currentTranscriptPath(reads, id);
}

export function bindEbook(assets: Pick<BookAssets, "getAssetWithFiles" | "editions">, accessed: Accessed) {
  return async (id: number, download: boolean) => {
    const target = assets.getAssetWithFiles(id);
    if (!target) return null;
    const { asset: { book_id, manifestation_id, mime }, files: [first] } = target;
    if ((mime !== "application/epub+zip" && mime !== "application/pdf") ||
        !assets.editions(book_id).options.some(option => option.manifestation.kind === "ebook" &&
          option.containers.some(asset => asset.id === id)) || !first) return null;
    const file = Bun.file(first.path);
    if (!(await file.exists())) return null;
    if (download && manifestation_id && file.size) accessed("ebook:" + book_id, "book:" + manifestation_id);
    const name = (first.identity_path ?? first.source_path ?? first.path).split("/").pop() ?? `book-${id}`;
    return { file, mime, name };
  };
}
