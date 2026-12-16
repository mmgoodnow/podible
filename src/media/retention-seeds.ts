import { z } from "zod";
import { privateTransmissionConnection } from "./managed-transmission";
import { transmissionState, type TransmissionRpc } from "./transmission-client";
import { settledSeed } from "@podible/engine/observation";

export type SeedReader = { clientId: string; rpc: Pick<TransmissionRpc, "call"> };

const count = z.number().int().nonnegative().safe();
const torrent = z.object({
  hashString: z.string().regex(/^[a-f0-9]{40}$/i), downloadDir: z.string(), labels: z.array(z.string()).max(100),
  leftUntilDone: count, secondsSeeding: count.nullish(), error: count, status: count,
  files: z.array(z.object({ name: z.string().min(1), length: count, bytesCompleted: count })).min(1).max(1000),
});

export function seedReader(reader: SeedReader | null = privateTransmissionConnection()) {
  if (!reader || !/^transmission:[a-f0-9-]{36}$/.test(reader.clientId)) throw new Error("Private identity unavailable");
  return reader;
}

/** A surviving seed needs one complete, owned daemon record. This alone is
 * never permission to remove a file: callers still prove independent bytes. */
export async function observeSeedRecords(reader: SeedReader, ids: string[], deadline = performance.now() + 5000) {
  const unique = [...new Set(ids)];
  const remaining = Math.min(5000, deadline - performance.now());
  if (!unique.length || unique.length > 100 || unique.some(id => !/^[a-f0-9]{40}$/.test(id)) || !(remaining > 0))
    throw new Error("Invalid seed request");
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const expires = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error("Seed observation deadline")), remaining);
    });
    const result = await Promise.race([reader.rpc.call("torrent-get", {
      ids: unique, fields: ["hashString", "downloadDir", "labels", "files", "leftUntilDone", "secondsSeeding", "error", "status"],
    }), expires]);
    const rows = z.array(torrent).max(unique.length).parse(result.torrents);
    return (id: string, directory: string, label: "Podible Movies" | "Podible TV") => {
      const matches = rows.filter(row => row.hashString.toLowerCase() === id);
      const row = matches[0];
      if (!unique.includes(id) || matches.length !== 1 || !row || !row.labels.includes(label) ||
          row.downloadDir !== directory || row.error !== 0 || !settledSeed(transmissionState(row.status), row.leftUntilDone === 0) ||
          (label === "Podible TV" && row.files.length > 500) ||
          new Set(row.files.map(file => file.name)).size !== row.files.length ||
          row.files.some(file => file.bytesCompleted !== file.length))
        throw new Error("Seed identity or completeness not verified");
      return row;
    };
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}
