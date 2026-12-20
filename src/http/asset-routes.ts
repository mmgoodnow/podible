import { Hono } from "hono";
import { createHash } from "node:crypto";
import { stat } from "node:fs/promises";
import { currentTranscriptPath } from "../library/chapter-analysis";

import {
  buildManifestationChapters,
  streamAudioManifestation,
  streamExtension,
} from "../library/media";
import type { Access } from "../runtime/store-ports";
import { requireAuthenticatedRequest, type HttpEnv } from "./middleware";
import { jsonResponse, parseId } from "./route-helpers";

type CoverRead = { readonly catalog: Pick<Access<"catalog">["catalog"], "getBookRow"> };
type ReaderAccess = { readonly itemJobs: {
  readonly store: Pick<Access<"itemJobs">["itemJobs"]["store"], "accessed">;
} };
type AssetIndex = { readonly assets: Pick<Access<"assets">["assets"], "listAssetsByBook" | "getAssetFiles"> };
type EbookRead = ReaderAccess & {
  readonly assets: Pick<Access<"assets">["assets"], "getAssetWithFiles" | "editions">;
};
type StreamRead = ReaderAccess & CoverRead & Parameters<typeof streamAudioManifestation>[1];

function contentDispositionAttachment(filename: string): string {
  const fallback = filename
    .normalize("NFKD")
    .replace(/[^\x20-\x7E]+/g, "")
    .replace(/[\\"]/g, "_")
    .trim() || "download";
  return `attachment; filename="${fallback}"; filename*=UTF-8''${encodeURIComponent(filename)}`;
}

export function createAssetsIndexRoutes(repo: AssetIndex): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/", (c) => {
    const bookId = parseId(c.req.query("bookId") ?? "");
    const assets = repo.assets.listAssetsByBook(bookId).map((asset) => ({
      ...asset,
      files: repo.assets.getAssetFiles(asset.id),
      stream_ext: streamExtension(asset),
    }));
    return c.json({ assets });
  });
  return app;
}

export function createStreamRoutes(repo: StreamRead): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/m/:idPart", async (c) => {
    const manifestationId = parseId(c.req.param("idPart").split(".")[0] ?? "");
    const target = repo.assets.getManifestationWithContainers(manifestationId);
    if (!target) {
      return c.notFound();
    }
    const book = repo.catalog.getBookRow(target.manifestation.book_id);
    const response = await streamAudioManifestation(c.req.raw, repo, target.manifestation, target.containers, book?.cover_path);
    if (c.req.method === "GET" && response.ok && response.body)
      repo.itemJobs.store.accessed("audio:"+target.manifestation.book_id,"book:"+manifestationId);
    return response;
  });
  return app;
}

export function createChaptersRoutes(repo: Access<"assets"> & Parameters<typeof buildManifestationChapters>[0]): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/m/:idPart", async (c) => {
    const manifestationId = parseId(c.req.param("idPart").replace(/\.json$/i, ""));
    const target = repo.assets.getManifestationWithContainers(manifestationId);
    if (!target) {
      return c.json({ error: "not_found" }, 404);
    }
    const chapters = await buildManifestationChapters(repo, target.manifestation, target.containers);
    if (!chapters) {
      return c.json({ error: "not_found" }, 404);
    }
    return jsonResponse(c.req.raw, chapters);
  });
  return app;
}

export function createTranscriptsRoutes(repo: Parameters<typeof currentTranscriptPath>[0]): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/m/:idPart", async (c) => {
    const manifestationId = parseId(c.req.param("idPart").replace(/\.json$/i, ""));
    const current = await currentTranscriptPath(repo, manifestationId);
    if (!current) return c.json({ error: "not_found" }, 404);
    const file = Bun.file(current);
    if (!(await file.exists())) {
      return c.json({ error: "not_found" }, 404);
    }
    return new Response(file, {
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store",
      },
    });
  });
  return app;
}

export function createCoverRoutes(repo: CoverRead): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", async (c, next) => {
    await next();
    if (!c.res.headers.has("Cache-Control")) c.res.headers.set("Cache-Control", "no-store");
  });
  app.use("*", requireAuthenticatedRequest);
  app.get("/:idPart", async (c) => {
    const bookId = parseId(c.req.param("idPart").replace(/\.jpg$/i, ""));
    const book = repo.catalog.getBookRow(bookId);
    if (!book?.cover_path) {
      return c.notFound();
    }
    const url = new URL(c.req.url);
    const versions = url.searchParams.getAll("v");
    if (versions.length && (versions.length !== 1 || versions[0] !== book.updated_at)) {
      url.searchParams.set("v", book.updated_at);
      return new Response(null, { status: 307, headers: {
        Location: `${url.pathname}${url.search}`, "Cache-Control": "no-store",
      } });
    }
    const metadata = await stat(book.cover_path, { bigint: true }).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT" || error.code === "ENOTDIR") return null;
      throw error;
    });
    if (!metadata?.isFile()) {
      return c.notFound();
    }
    // Metadata is a weak validator, not a digest of image bytes. Never read the body for 304.
    const etag = `W/"${createHash("sha256").update(JSON.stringify([
      book.id, book.cover_path, book.updated_at, String(metadata.dev), String(metadata.ino),
      String(metadata.size), String(metadata.mtimeNs), String(metadata.ctimeNs),
    ])).digest("hex")}"`;
    const headers = {
      "Content-Type": book.cover_path.toLowerCase().endsWith(".png") ? "image/png" : "image/jpeg",
      "Cache-Control": versions.length ? "private, max-age=86400, must-revalidate" : "private, no-cache",
      Vary: "Cookie, Authorization", ETag: etag,
    };
    const condition = c.req.header("If-None-Match");
    if (condition?.trim() === "*" || condition?.split(",").some((tag) => tag.trim().replace(/^W\//, "") === etag.slice(2))) {
      return new Response(null, { status: 304, headers });
    }
    return new Response(Bun.file(book.cover_path), { headers });
  });
  return app;
}

export function createEbookRoutes(repo: EbookRead): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/:assetId", async (c) => {
    const assetId = parseId(c.req.param("assetId"));
    const target = repo.assets.getAssetWithFiles(assetId);
    if (!target || (target.asset.mime !== "application/epub+zip" && target.asset.mime !== "application/pdf") ||
        !repo.assets.editions(target.asset.book_id).options.some(option => option.manifestation.kind === "ebook" &&
          option.containers.some(asset => asset.id === assetId))) {
      return c.notFound();
    }
    const first = target.files[0];
    if (!first) {
      return c.notFound();
    }
    const file = Bun.file(first.path);
    if (!(await file.exists())) {
      return c.notFound();
    }
    if (c.req.method === "GET" && target.asset.manifestation_id && file.size)
      repo.itemJobs.store.accessed("ebook:"+target.asset.book_id,"book:"+target.asset.manifestation_id);
    return new Response(file, {
      headers: {
        "Content-Type": target.asset.mime,
        "Content-Disposition": contentDispositionAttachment((first.identity_path ?? first.source_path ?? first.path).split("/").pop() ?? `book-${assetId}`),
      },
    });
  });
  return app;
}
