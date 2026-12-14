const unsafeText = /\b(?:https?|ftp|file):\/\/[^\s"<>]+|\bmagnet:\?[^\s"<>]+|\bsk-[\w-]{8,}|\bbearer\s+[\w.-]{8,}|\b(?:passkey|api[_-]?key|token|password|authorization|secret)\s*[:=]\s*[^\s"<>]+/gi;
export function modelEvidenceText(value: string, limit = 512): string {
  return value.replace(unsafeText, "[redacted]").replace(/[\x00-\x1f\x7f]/g, " ").slice(0, limit);
}

export function modelEvidencePage<T, R>(values: readonly T[], offset: number, limit: number, project: (value: T) => R) {
  const items: R[] = [];
  let bytes = 0;
  for (const value of values.slice(offset, offset + limit)) {
    const item = project(value), size = Buffer.byteLength(JSON.stringify(item)) + 1;
    if (size > 12_000) throw new Error("Evidence record exceeds tool response budget; narrow the evidence projection");
    if (bytes + size > 12_000) break;
    items.push(item);
    bytes += size;
  }
  return { total: values.length, offset, nextOffset: offset + items.length < values.length ? offset + items.length : null, items };
}
