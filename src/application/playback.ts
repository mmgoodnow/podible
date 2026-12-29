import { createHash } from "node:crypto";
import { recordingKey } from "@podible/books/performance";
import type { AssetRow, ManifestationRow } from "../app-types";
import { streamExtension } from "../library/stream-extension";

type Edition = { manifestation: ManifestationRow; containers: AssetRow[] };
export type PlaybackReads = {
  recording?(id: number): unknown;
  assets: { editions(id: number): { audio: Edition | null; options: Edition[]; ebookAsset: AssetRow | null } };
  chapters: { transcript(id: number): { status: string; transcript_path: string | null } | null };
};

export type LibraryPlayback = import("zod").output<typeof import("../book-contracts").libraryPlaybackSchema>;

export function ebookPlayback(asset: Pick<AssetRow, "id" | "mime" | "total_size">, origin: string) {
  return {
    assetId: asset.id,
    downloadUrl: new URL(`/ebook/${asset.id}`, origin).href,
    mimeType: asset.mime,
    sizeBytes: asset.total_size,
  };
}

export function buildLibraryPlayback(reads: PlaybackReads, origin: string, bookId: number): LibraryPlayback {
  const { audio: audioChoice, options: audioCandidates, ebookAsset } = reads.assets.editions(bookId);
  const buildAudioOption = (candidate: Edition) => {
    if (candidate.manifestation.kind !== "audio" || candidate.containers.length === 0) return null;
    const primaryAudio = candidate.containers[0];
    const transcript = reads.chapters.transcript(candidate.manifestation.id);
    const key = recordingKey(reads.recording?.(candidate.manifestation.id));
    return {
      manifestationId: candidate.manifestation.id,
      ...(key && { recordingKey: key }),
      label: candidate.manifestation.label,
      editionNote: candidate.manifestation.edition_note,
      streamUrl: `${origin}/stream/m/${candidate.manifestation.id}.${streamExtension(primaryAudio)}`,
      chaptersUrl: `${origin}/chapters/m/${candidate.manifestation.id}.json`,
      transcriptUrl: transcript?.status === "succeeded" && transcript.transcript_path
        ? `${origin}/transcripts/m/${candidate.manifestation.id}.json`
        : null,
      mimeType: primaryAudio.mime,
      durationMs: candidate.manifestation.duration_ms ?? primaryAudio.duration_ms,
      sizeBytes: candidate.manifestation.total_size || primaryAudio.total_size,
    };
  };
  const audioOptions = audioCandidates.map(buildAudioOption).filter(option => option !== null);
  const audio = audioChoice ? (audioOptions.find((option) => option.manifestationId === audioChoice.manifestation.id) ?? null) : null;

  return { audio, audioOptions, ebook: ebookAsset ? ebookPlayback(ebookAsset, origin) : null };
}

export function uniqueManualInfoHash(bookId: number, mediaType: "audio" | "ebook", sourcePath: string): string {
  return createHash("sha1")
    .update(`manual:${bookId}:${mediaType}:${sourcePath}:${Date.now()}:${Math.random()}`)
    .digest("hex");
}
