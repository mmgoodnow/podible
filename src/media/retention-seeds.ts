import { promises as fs } from "node:fs";
import path from "node:path";
import type { seedDownload } from "./retention";
import { inspectRetentionFile, retentionDigest, sameRetentionDigestFile, type PhysicalFile, type RetentionHashBudget } from "./retention-filesystem";
import { recoveryContained, recoveryDirectory } from "./recovery-filesystem";
import { z } from "zod";
import { privateTransmissionConnection } from "./managed-transmission";
import { transmissionState, type TransmissionRpc } from "./transmission-client";
import { settledSeed } from "@podible/engine/observation";

export type SeedReader = { clientId: string; rpc: Pick<TransmissionRpc, "call"> };
export type SeedObservation = () => {
  clientId: string;
  observe(ids: string[], deadline?: number): ReturnType<typeof observeSeedRecords>;
};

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
    return (id: string, directory: string, label: "Podible Movies" | "Podible TV" | "Podible Books") => {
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

type MemberProof = { fileId: string; bindingId: number; memberName: string; sha256: string };
type Binding = ReturnType<typeof seedDownload>;
type SeedPolicy = {
  rootId: string; label: "Podible Movies" | "Podible TV" | "Podible Books"; maxBindings: number; maxObjects: number;
  obligationId(binding: Binding): string;
};

export const movieSeeds: SeedPolicy = {
  rootId: "movies", label: "Podible Movies", maxBindings: 100, maxObjects: 400,
  obligationId: d => d.clientId + ":" + d.nativeId,
};

export async function observeIndependentSeeds(policy: SeedPolicy, input: {
  root: string; objects: readonly PhysicalFile[]; downloads: Binding[];
  budget?: RetentionHashBudget; transmission?: SeedReader | null; seedObservation?: SeedObservation;
  memberProofs?: MemberProof[];
  onVerifiedMembers?: (proofs: MemberProof[]) => void;
  retainIdentity?: (path:string, stat:import("node:fs").BigIntStats) => void;
}) {
  const obligations = input.downloads.slice(0, policy.maxBindings).map(download => ({
    id: policy.obligationId(download), remainingSeedableCopies: null as number | null,
    verifiedSecondsSeeded: null as number | null, requiredSecondsSeeded: null, otherRequirements: "unknown" as const,
  }));
  const unknown = () => ({ state: "last-copy-or-unknown" as const,
    obligations: obligations.map(o => ({ ...o, remainingSeedableCopies: o.remainingSeedableCopies === 0 ? 0 : null })) });
  try {
    const reader = input.seedObservation?.() ?? seedReader(input.transmission);
    if (!input.objects.length || input.objects.length > policy.maxObjects ||
        !input.downloads.length || input.downloads.length > policy.maxBindings) return unknown();
    const root = path.join(input.root, "downloads");
    if (!recoveryDirectory(root) || await fs.realpath(root) !== root) return unknown();
    if (input.downloads.some((download) => download.clientId !== reader.clientId || !/^[a-f0-9]{40}$/.test(download.nativeId) ||
        !download.fileIds.length || download.fileIds.some((id) => !input.objects.some((object) => object.id === id)))) return unknown();
    const hashes = new Map<string, string>();
    for (const object of input.objects) {
      if (!object.id || hashes.has(object.id)) return unknown();
      const proof = object.sha256 ?? await retentionDigest(object.canonicalPath, input.budget);
      if (!/^[a-f0-9]{64}$/.test(proof)) return unknown();
      hashes.set(object.id, proof);
    }
    const ids = input.downloads.map(d => d.nativeId);
    const lookup = "observe" in reader ? await reader.observe(ids, input.budget?.deadline)
      : await observeSeedRecords(reader, ids, input.budget?.deadline);
    const covered = new Set<string>(), verified: MemberProof[] = [];
    for (const [index, download] of input.downloads.entries()) {
      const location = z.object({ rootId: z.literal(policy.rootId), relativePath: z.string() }).strict().parse(JSON.parse(download.locationJson));
      const directory = recoveryContained(root, location.relativePath);
      if (!recoveryDirectory(directory)) return unknown();
      const torrent = lookup(download.nativeId, directory, policy.label);
      obligations[index]!.verifiedSecondsSeeded = torrent.secondsSeeding ?? null;
      const matchesForBinding = new Set<string>();
      const proofs = input.memberProofs?.filter((proof) => proof.bindingId === download.id && download.fileIds.includes(proof.fileId));
      if (proofs && download.fileIds.some((id) => !proofs.some((proof) => proof.fileId === id && proof.sha256 === hashes.get(id)))) return unknown();
      const requestedMembers = proofs ? new Set(proofs.map((proof) => proof.memberName)) : null;
      if (requestedMembers && [...requestedMembers].some((name) => !torrent.files.some((file) => file.name === name))) return unknown();
      // Audit discovers exact members once; execution never rehashes the whole pack per object.
      for (const file of torrent.files.filter((file) => !requestedMembers || requestedMembers.has(file.name))) {
        const found = await inspectRetentionFile(root, { relativePath: `${location.relativePath}/${file.name}` });
        if (!found || found.stat.size !== BigInt(file.length) || input.objects.some((object) => object.device === String(found.stat.dev) && object.inode === String(found.stat.ino))) {
          obligations[index]!.remainingSeedableCopies = 0;
          return unknown();
        }
        if (!input.objects.some((object) => object.sizeBytes === file.length)) continue;
        const hash = await retentionDigest(found.path, input.budget);
        const after = await inspectRetentionFile(root, { relativePath: `${location.relativePath}/${file.name}` });
        if (!after || !sameRetentionDigestFile(found.stat, after.stat)) return unknown();
        for (const id of download.fileIds) if (!matchesForBinding.has(id) && hashes.get(id) === hash && (!proofs || proofs.some((proof) => proof.fileId === id && proof.memberName === file.name && proof.sha256 === hash))) {
          matchesForBinding.add(id);
          verified.push({ fileId: id, bindingId: download.id, memberName: file.name, sha256: hash });
          input.retainIdentity?.(found.path,after.stat);
        }
      }
      if (download.fileIds.some((id) => !matchesForBinding.has(id))) return unknown();
      obligations[index]!.remainingSeedableCopies = 1;
      for (const id of matchesForBinding) covered.add(id);
    }
    if (input.objects.some((object) => !covered.has(object.id!))) return unknown();
    input.onVerifiedMembers?.(verified);
    return { state: "verified-independent-seed-store" as const, obligations };
  } catch { return unknown(); }
}
