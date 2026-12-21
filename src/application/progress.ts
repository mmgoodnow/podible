import { downloadRemainingBytes } from "../media/download-lifecycle";
import { computeDownloadFraction, pseudoProgressForMediaStatus, pseudoProgressForRelease } from "../library/progress";
import type { DownloadView as Download, LibraryBook } from "../app-types";

type Reading = { bytesDone: number | null; sizeBytes: number | null; bytesPerSecond: number | null };
type Snapshot = Omit<Reading, "bytesPerSecond"> & { downloadBytesPerSecond: number | null; seedOnly?: boolean };
type Part = { row: { registration_id: number | null; media_type: string | null }; snapshot: Snapshot | null };

export function distinctReadings(parts: Part[]) {
  const readings = new Map<number, Reading>();
  for (const { row, snapshot } of parts) {
    if (!snapshot || row.registration_id === null) return [];
    readings.set(row.registration_id, {
      bytesDone: snapshot.bytesDone, sizeBytes: snapshot.sizeBytes, bytesPerSecond: snapshot.downloadBytesPerSecond,
    });
  }
  return [...readings.values()];
}

type DownloadProgress = {
  bytesDone: number | null;
  sizeBytes: number | null;
  leftBytes: number | null;
  downRate: number | null;
  fraction: number | null;
  percent: number | null;
};

export type DownloadRpcView = Download & {
  fullPseudoProgress: number;
  downloadProgress?: DownloadProgress;
};

export async function enrichDownload(
  download: Download,
  inspect: ((hash: string) => Promise<Snapshot>) | null
): Promise<DownloadRpcView> {
  if (!download.current || download.registration_id === null || !["running","queued"].includes(download.job_status) ||
      download.release_status !== "downloading" || !download.info_hash || !inspect) {
    return {
      ...download,
      fullPseudoProgress: pseudoProgressForRelease(download.release_status),
    };
  }

  try {
    const state = await inspect(download.info_hash);
    if (state.seedOnly) return {...download,fullPseudoProgress:pseudoProgressForRelease(download.release_status)};
    const fraction = computeDownloadFraction({
      bytesDone: state.bytesDone,
      sizeBytes: state.sizeBytes,
      leftBytes: downloadRemainingBytes(state),
    });
    return {
      ...download,
      fullPseudoProgress: pseudoProgressForRelease(download.release_status, fraction),
      downloadProgress: {
        bytesDone: state.bytesDone,
        sizeBytes: state.sizeBytes,
        leftBytes: downloadRemainingBytes(state),
        downRate: state.downloadBytesPerSecond,
        fraction,
        percent: fraction === null ? null : Math.round(fraction * 100),
      },
    };
  } catch {
    return {
      ...download,
      fullPseudoProgress: pseudoProgressForRelease(download.release_status),
    };
  }
}

function mediaPseudoProgress(status: LibraryBook["audioStatus"] | LibraryBook["ebookStatus"], fraction?: number | null): number {
  if (status === "downloading") {
    return pseudoProgressForRelease("downloading", fraction);
  }
  return pseudoProgressForMediaStatus(status);
}

export async function enrichLibraryBookProgress(
  book: LibraryBook,
  readTransfers: (id: number) => Promise<Part[] | null>
): Promise<LibraryBook> {
  if (book.audioStatus !== "downloading" && book.ebookStatus !== "downloading") return book;
  const parts = await readTransfers(book.id);
  if (!parts) return book;
  const fraction = (media: "audio" | "ebook") => {
    let done = 0, size = 0;
    for (const reading of distinctReadings(parts.filter(({row}) => row.media_type === media))) {
      const {bytesDone,sizeBytes} = reading;
      if (bytesDone === null || sizeBytes === null) return null;
      done += bytesDone;
      size += sizeBytes;
    }
    return size && Number.isSafeInteger(size) ? done / size : null;
  };
  const liveBookProgress =
    (mediaPseudoProgress(book.audioStatus, fraction("audio")) + mediaPseudoProgress(book.ebookStatus, fraction("ebook"))) / 2;

  if (liveBookProgress === book.fullPseudoProgress) {
    return book;
  }
  return {
    ...book,
    fullPseudoProgress: liveBookProgress,
  };
}
