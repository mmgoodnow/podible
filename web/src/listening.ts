type Recording = { manifestationId: number; recordingKey?: string };

export function listeningKey(userId: number, bookId: number, audio: Recording) {
  return `podible:listen:v1:${userId}:${bookId}:${audio.recordingKey ?? "m"+audio.manifestationId}`;
}

// Store elapsed seconds. A completion remains a useful bookmark when the
// next part arrives later, even though the previous end is no longer final.
export function resumeAt(key: string, duration = Infinity, storage?: Pick<Storage, "getItem">) {
  try {
    const seconds = Number((storage ?? localStorage).getItem(key));
    return Number.isFinite(seconds) && seconds > 0 && seconds < duration ? seconds : 0;
  } catch { return 0; }
}

export function savePosition(key: string, seconds: number, storage?: Pick<Storage, "setItem">) {
  if (!Number.isFinite(seconds) || seconds < 0) return;
  try { (storage ?? localStorage).setItem(key, String(seconds)); }
  catch { /* Storage restrictions must never interrupt playback. */ }
}
