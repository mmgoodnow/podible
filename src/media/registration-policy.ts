import type { Access } from "../runtime/store-ports";
import { inspectMetainfo } from "./metainfo";

export function registrationPolicy({ trackerAnnounces, transferMetrics }: Access<"trackerAnnounces" | "transferMetrics">) {
  return {
    inspect: inspectMetainfo,
    beforeFetch: (provider: string, bytes: Uint8Array) => trackerAnnounces.initialize(provider, bytes),
    stored(key: string, provider: string | null, bytes: Uint8Array, at: string, url: string, fetched: boolean) {
      transferMetrics.learnMetainfo(bytes, provider, at, url);
      if (!fetched || !provider) return bytes;
      trackerAnnounces.recordFetch(provider, key, bytes);
      return trackerAnnounces.currentMetainfo(provider, bytes);
    },
  };
}
