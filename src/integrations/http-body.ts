type ReadOptions = {
  signal?: AbortSignal;
  overflow?: () => Error;
};

// Count actual bytes, not Content-Length. Aborting a pending read can look
// like EOF, so check the signal again before accepting a complete body.
export async function* boundedChunks(body: ReadableStream<Uint8Array>, limit: number,
  { signal, overflow }: ReadOptions = {}) {
  const reader = body.getReader();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal?.addEventListener("abort", cancel, { once: true });
  let complete = false;
  try {
    signal?.throwIfAborted();
    for (;;) {
      const part = await reader.read();
      signal?.throwIfAborted();
      if (part.done) {
        complete = true;
        return;
      }
      limit -= part.value.byteLength;
      if (limit < 0) throw overflow?.() ?? new Error("Response exceeded byte limit");
      if (part.value.byteLength) yield part.value;
    }
  } finally {
    signal?.removeEventListener("abort", cancel);
    // Never let an uncooperative producer delay a deadline or mask a read error.
    if (!complete) cancel();
    reader.releaseLock();
  }
}

export async function boundedBytes(body: ReadableStream<Uint8Array>, limit: number, options?: ReadOptions) {
  const chunks: Uint8Array[] = [];
  for await (const chunk of boundedChunks(body, limit, options)) chunks.push(chunk);
  return Buffer.concat(chunks);
}
