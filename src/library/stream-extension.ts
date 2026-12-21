import type { AssetRow } from "../app-types";

function extensionForMime(mime: string): string {
  if (mime === "audio/mp4") return "m4a";
  if (mime === "audio/mpeg") return "mp3";
  if (mime === "application/epub+zip") return "epub";
  if (mime === "application/pdf") return "pdf";
  return "bin";
}

export function streamExtension(asset: AssetRow): string {
  return extensionForMime(asset.mime);
}

export function streamExtensionForManifestation(containers: Array<{ asset: AssetRow }>): string {
  const primary = containers[0]?.asset;
  return primary ? streamExtension(primary) : "bin";
}
