import { z } from "zod";
import { boundedBytes } from "../integrations/http-body";

export const plexId = z.union([z.number().int().positive().safe(), z.string().regex(/^[1-9]\d*$/)])
  .transform(String).refine(value => Number.isSafeInteger(Number(value)));
const count = z.number().int().nonnegative().safe();
const history = z.object({
  historyKey: z.string().regex(/^\/status\/sessions\/history\/[1-9]\d*$/),
  ratingKey: plexId, librarySectionID: plexId, type: z.string(), accountID: plexId,
  viewedAt: z.number().int().positive().safe(),
});
const pageSize = 200, maxBytes = 2 * 1024 ** 2;
const historyPath = "status/sessions/history/all";
const sort = "viewedAt:desc,accountID";
type Query = Record<string, string>;

export function plexBase(url: string) {
  const base = new URL(url.replace(/\/+$/, "") + "/");
  if (!["http:", "https:"].includes(base.protocol) || base.username || base.password || base.search || base.hash)
    throw new Error("Invalid Plex configuration");
  return base;
}

// One budget per observation, including authority, pagination rechecks and live playback.
export function plexHistory(base: URL, token: string, options: {
  fetcher: (url: URL, init: RequestInit) => Promise<Response>;
  product: string;
  remaining(): number;
  now(): number;
  maxRows: number;
  maxEvents: number;
  requests?: number;
  bytes?: number;
  unavailable?(response: Response): void;
}) {
  let requests = options.requests ?? Infinity, bytes = options.bytes ?? Infinity;
  const seen = new Set<string>();

  async function get(route: string, query: Query = {}) {
    const remaining = Math.min(5000, options.remaining());
    if (--requests < 0 || remaining <= 0) throw new Error("Plex observation budget exhausted");
    const url = new URL(route, base);
    url.search = new URLSearchParams(query).toString();
    const controller = new AbortController();
    const { signal } = controller;
    // Race the entire request: a provider may ignore the signal before headers arrive.
    let timer: ReturnType<typeof setTimeout>;
    const expiry = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        controller.abort();
        reject(new Error("Plex request timed out"));
      }, remaining);
    });
    async function request(): Promise<unknown> {
      const response = await options.fetcher(url, {
        method: "GET", redirect: "error", signal,
        headers: { Accept: "application/json", "X-Plex-Token": token, "X-Plex-Product": options.product },
      });
      if (signal.aborted || !response.ok || !response.body || Number(response.headers.get("content-length")) > maxBytes) {
        void response.body?.cancel().catch(() => {});
        if (!signal.aborted && !response.ok) options.unavailable?.(response);
        throw new Error("Plex request unavailable");
      }
      const body = await boundedBytes(response.body, Math.min(maxBytes, bytes), { signal });
      bytes -= body.byteLength;
      return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
    }
    try { return await Promise.race([request(), expiry]); }
    finally { clearTimeout(timer!); }
  }

  async function page<T>(route: string, query: Query, start: number, schema: z.ZodType<T>, maxRows: number) {
    const body = z.object({ MediaContainer: z.object({
      size: count, offset: count, totalSize: count, Metadata: z.array(schema).max(pageSize).default([]),
    }) }).parse(await get(route, { ...query,
      "X-Plex-Container-Start": String(start), "X-Plex-Container-Size": String(pageSize),
    })).MediaContainer;
    if (body.offset !== start || body.size !== body.Metadata.length || body.totalSize > maxRows ||
        body.size !== Math.min(pageSize, Math.max(0, body.totalSize - start))) throw new Error("Incomplete Plex page");
    return body;
  }

  async function all<T>(route: string, query: Query, schema: z.ZodType<T>, key: (item: T) => string) {
    const read = (start: number) => page(route, query, start, schema, options.maxRows);
    const first = await read(0), items = [...first.Metadata];
    for (let start = pageSize; start < first.totalSize; start += pageSize) {
      const next = await read(start);
      if (next.totalSize !== first.totalSize) throw new Error("Plex collection changed during pagination");
      items.push(...next.Metadata);
    }
    if (new Set(items.map(key)).size !== items.length) throw new Error("Repeated Plex page or identity");
    const again = await read(0);
    if (again.totalSize !== first.totalSize || JSON.stringify(again.Metadata) !== JSON.stringify(first.Metadata))
      throw new Error("Plex collection changed during observation");
    return items;
  }

  return {
    all,
    async global() {
      // Only multiple account IDs prove global scope. This page is never a play count.
      const witness = await page(historyPath, { sort }, 0, history, Infinity);
      return new Set(witness.Metadata.map(row => row.accountID)).size > 1;
    },
    async section(id: string, type: "movie" | "show") {
      const sections = z.object({ MediaContainer: z.object({ size: count,
        Directory: z.array(z.object({ key: plexId, type: z.string() })).max(100) }) }).parse(await get("library/sections")).MediaContainer;
      if (sections.size !== sections.Directory.length || !sections.Directory.some(row => row.key === id && row.type === type))
        throw new Error("Configured Plex section is unavailable");
    },
    async events(item: { ratingKey: string; librarySectionID: string; type: "movie" | "episode" }) {
      const rows = await all(historyPath, { metadataItemID: item.ratingKey, sort }, history, row => row.historyKey);
      for (const row of rows) {
        const time = row.viewedAt * 1000;
        if (row.ratingKey !== item.ratingKey || row.librarySectionID !== item.librarySectionID || row.type !== item.type ||
            time > options.now() + 300_000 || !Number.isFinite(new Date(time).getTime()) ||
            seen.has(row.historyKey) || seen.size >= options.maxEvents) throw new Error("Ambiguous Plex history");
        seen.add(row.historyKey);
      }
      return rows;
    },
    async sessions<T>(schema: z.ZodType<T>) {
      const sessions = z.object({ MediaContainer: z.object({ size: count,
        Metadata: z.array(schema).max(1000).default([]) }) }).parse(await get("status/sessions")).MediaContainer;
      if (sessions.size !== sessions.Metadata.length) throw new Error("Incomplete Plex session observation");
      return sessions.Metadata;
    },
  };
}
