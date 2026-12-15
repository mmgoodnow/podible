import { promises as fs } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { PhysicalFile } from "./retention-service";
import type { TvRetentionAudit, TvRetentionInventory, TvRetentionSeedProof } from "./tv-retention-types";
import { inspectRetentionFile, retentionDigest, sameRetentionDigestFile, type RetentionHashBudget } from "./retention-filesystem";
import { recoveryContained, recoveryDirectory } from "./recovery-filesystem";
import { observeSeedRecords, seedReader, type SeedReader } from "./retention-seeds";

export type TvRetentionTransmission = SeedReader;

export async function observeTvRetentionSeeds(input: {
  root: string; objects: PhysicalFile[]; downloads: TvRetentionInventory["downloads"];
  budget: RetentionHashBudget; transmission?: TvRetentionTransmission | null;
  memberProofs?: TvRetentionSeedProof[];
  onVerifiedMembers?: (proofs: TvRetentionSeedProof[]) => void;
}): Promise<TvRetentionAudit["seeding"]> {
  const obligations: TvRetentionAudit["seeding"]["obligations"] = input.downloads.slice(0, 20).map((download) => ({
    id: createHash("sha256").update(JSON.stringify([download.id, download.clientId, download.nativeId])).digest("hex"),
    remainingSeedableCopies: null, verifiedSecondsSeeded: null, requiredSecondsSeeded: null, otherRequirements: "unknown",
  }));
  const unknown = (): TvRetentionAudit["seeding"] => ({ state: "last-copy-or-unknown", obligations: obligations.map((o) => ({ ...o, remainingSeedableCopies: null })) });
  try {
    const reader = seedReader(input.transmission);
    if (!input.objects.length || input.objects.length > 20 ||
        !input.downloads.length || input.downloads.length > 20) return unknown();
    const root = path.join(input.root, "downloads");
    if (!recoveryDirectory(root) || await fs.realpath(root) !== root) return unknown();
    if (input.downloads.some((download) => download.clientId !== reader.clientId || !/^[a-f0-9]{40}$/.test(download.nativeId) ||
        !download.fileIds.length || download.fileIds.some((id) => !input.objects.some((object) => object.id === id)))) return unknown();
    const hashes = new Map<string, string>();
    for (const object of input.objects) {
      const proof = object.sha256 ?? await retentionDigest(object.canonicalPath, input.budget);
      if (!/^[a-f0-9]{64}$/.test(proof)) return unknown();
      hashes.set(object.id!, proof);
    }
    const lookup = await observeSeedRecords(reader, input.downloads.map(d => d.nativeId), input.budget.deadline);
    const covered = new Set<string>(), verified: TvRetentionSeedProof[] = [];
    for (const [index, download] of input.downloads.entries()) {
      const location = z.object({ rootId: z.literal("tv"), relativePath: z.string() }).strict().parse(JSON.parse(download.locationJson));
      const directory = recoveryContained(root, location.relativePath);
      if (!recoveryDirectory(directory)) return unknown();
      const torrent = lookup(download.nativeId, directory, "Podible TV");
      obligations[index]!.verifiedSecondsSeeded = torrent.secondsSeeding ?? null;
      const matchesForBinding = new Set<string>();
      const proofs = input.memberProofs?.filter((proof) => proof.bindingId === download.id && download.fileIds.includes(proof.fileId));
      if (proofs && download.fileIds.some((id) => !proofs.some((proof) => proof.fileId === id && proof.sha256 === hashes.get(id)))) return unknown();
      const requestedMembers = proofs ? new Set(proofs.map((proof) => proof.memberName)) : null;
      if (requestedMembers && [...requestedMembers].some((name) => !torrent.files.some((file) => file.name === name))) return unknown();
      // Audit discovers exact members once; execution never rehashes the whole pack per object.
      for (const file of torrent.files.filter((file) => !requestedMembers || requestedMembers.has(file.name))) {
        const found = await inspectRetentionFile(root, { relativePath: `${location.relativePath}/${file.name}` });
        if (!found || found.stat.size !== BigInt(file.length) || input.objects.some((object) => object.device === String(found.stat.dev) && object.inode === String(found.stat.ino))) return unknown();
        if (!input.objects.some((object) => object.sizeBytes === file.length)) continue;
        const hash = await retentionDigest(found.path, input.budget);
        const after = await inspectRetentionFile(root, { relativePath: `${location.relativePath}/${file.name}` });
        if (!after || !sameRetentionDigestFile(found.stat, after.stat)) return unknown();
        for (const id of download.fileIds) if (!matchesForBinding.has(id) && hashes.get(id) === hash && (!proofs || proofs.some((proof) => proof.fileId === id && proof.memberName === file.name && proof.sha256 === hash))) {
          matchesForBinding.add(id);
          verified.push({ fileId: id, bindingId: download.id, memberName: file.name, sha256: hash });
        }
      }
      if (download.fileIds.some((id) => !matchesForBinding.has(id))) return unknown();
      obligations[index]!.remainingSeedableCopies = 1;
      for (const id of matchesForBinding) covered.add(id);
    }
    if (input.objects.some((object) => !covered.has(object.id!))) return unknown();
    input.onVerifiedMembers?.(verified);
    return { state: "verified-independent-seed-store", obligations };
  } catch { return unknown(); }
}
