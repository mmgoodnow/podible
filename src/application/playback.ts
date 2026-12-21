import { createHash } from "node:crypto";
import type { AssetRow, LibraryBook, ManifestationRow } from "../app-types";
import { streamExtension } from "../library/stream-extension";

type Edition = { manifestation: ManifestationRow; containers: AssetRow[] };
export type PlaybackReads = {
  assets: { editions(id: number): { audio: Edition | null; options: Edition[]; ebookAsset: AssetRow | null } };
  chapters: { transcript(id: number): { status: string; transcript_path: string | null } | null };
};

export type LibraryPlaybackAudio = {
  manifestationId: number;
  label: string | null;
  editionNote: string | null;
  streamUrl: string;
  chaptersUrl: string;
  transcriptUrl: string | null;
  mimeType: string;
  durationMs: number | null;
  sizeBytes: number;
};

export type LibraryPlayback = {
  audio: LibraryPlaybackAudio | null;
  audioOptions: LibraryPlaybackAudio[];
  ebook: {
    assetId: number;
    downloadUrl: string;
    mimeType: string;
    sizeBytes: number;
  } | null;
};

export type LibraryBookWithPlayback = LibraryBook & {
  playback: LibraryPlayback;
};

export function buildLibraryPlayback(reads: PlaybackReads, origin: string, bookId: number): LibraryPlayback {
  const { audio: audioChoice, options: audioCandidates, ebookAsset } = reads.assets.editions(bookId);
  const buildAudioOption = (candidate: (typeof audioCandidates)[number]): LibraryPlaybackAudio | null => {
    if (candidate.manifestation.kind !== "audio" || candidate.containers.length === 0) return null;
    const primaryAudio = candidate.containers[0];
    const transcript = reads.chapters.transcript(candidate.manifestation.id);
    return {
      manifestationId: candidate.manifestation.id,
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
  const audioOptions = audioCandidates.map(buildAudioOption).filter((option): option is LibraryPlaybackAudio => option !== null);
  const audio = audioChoice ? (audioOptions.find((option) => option.manifestationId === audioChoice.manifestation.id) ?? null) : null;

  const ebook = ebookAsset
    ? {
        assetId: ebookAsset.id,
        downloadUrl: `${origin}/ebook/${ebookAsset.id}`,
        mimeType: ebookAsset.mime,
        sizeBytes: ebookAsset.total_size,
      }
    : null;

  return { audio, audioOptions, ebook };
}

export function enrichLibraryBookPlayback(reads: PlaybackReads, origin: string, book: LibraryBook): LibraryBookWithPlayback {
  return {
    ...book,
    playback: buildLibraryPlayback(reads, origin, book.id),
  };
}

export function uniqueManualInfoHash(bookId: number, mediaType: "audio" | "ebook", sourcePath: string): string {
  return createHash("sha1")
    .update(`manual:${bookId}:${mediaType}:${sourcePath}:${Date.now()}:${Math.random()}`)
    .digest("hex");
}
