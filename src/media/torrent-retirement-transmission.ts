import { managedRoots } from "./formats";
import { z } from "zod";
import { readTransmissionIdentity } from "./managed-transmission";
import { completeTransmissionSeed, TransmissionRpc } from "./transmission-client";
import { boundedStewardshipFetch } from "./torrent-stewardship";
import { allTrackerRetirementEvidence, knownTrackerSet, retirementDigest } from "./torrent-retirement-evidence";
import { permitsRemoval, type RemovalObligation, type RemovalProof } from "@podible/engine/retirement";
import type { RetirementBinding } from "./torrent-retirement-types";

const count = z.number().int().nonnegative().safe();
const rowSchema = z.object({
  id: z.number().int().positive().safe(), hashString: z.string(), downloadDir: z.string(), labels: z.array(z.string()).max(100),
  status: z.number().int().min(0).max(6), leftUntilDone: count, secondsSeeding: count,
  totalSize: z.number().int().positive().safe(), sizeWhenDone: count, haveValid: count, haveUnchecked: count,
  error: z.number().int().min(0).max(3), trackerStats: z.unknown(),
  files: z.array(z.object({ name: z.string().min(1), length: count, bytesCompleted: count })).min(1).max(256).optional(),
  fileStats: z.array(z.object({ wanted: z.boolean() })).min(1).max(256).optional(),
});
export type RetirementDaemonSnapshot = {
  clientId: string; identityDigest: string; sessionDigest: string;
  record: z.infer<typeof rowSchema> | null;
};
/** Only raised before entering the transport that may send a remove. */
export class RemovalNotSent extends Error {}
export type DaemonBinding = Pick<RetirementBinding,"clientId"|"directory"|"hash"|"bindingDigest"> &
  ({ owner:string } | Pick<RetirementBinding,"media">);
export interface RetirementDaemon<B extends DaemonBinding = RetirementBinding> {
  readonly clientId: string;
  read(binding: B, includeFiles?: boolean): Promise<RetirementDaemonSnapshot>;
  /** Single, conditional, record-only command. No automatic session renegotiation/retry. */
  removeRecord(binding: B, expected: RetirementDaemonSnapshot,
    obligation: RemovalObligation, beforeSend: (proof: RemovalProof) => void,
    validateCandidate?: (snapshot: RetirementDaemonSnapshot) => void | Promise<void>): Promise<void>;
}
// The daemon must re-read before dispatch. A refused send is distinct
// from a lost acknowledgement, which keeps the durable claim in place.
export function removalDispatch<B extends DaemonBinding,T>(
  daemon:RetirementDaemon<B>, binding:B, snapshot:RetirementDaemonSnapshot, obligation:RemovalObligation,
  validate?: (intent:T, fresh:RetirementDaemonSnapshot)=>Promise<void>,
) {
  return {
    notSent:(error:unknown) => error instanceof RemovalNotSent,
    remove:(intent:T, authorize:(proof:RemovalProof)=>boolean) => daemon.removeRecord(binding,snapshot,obligation,
      proof => {
        if (!authorize(proof)) throw Error("Final registration evidence changed");
      },validate && (fresh => validate(intent,fresh))),
  };
}

export function validateDaemonBinding(binding: DaemonBinding, snapshot: RetirementDaemonSnapshot) {
  const row = snapshot.record;
  const owner = "owner" in binding ? binding.owner : managedRoots[binding.media].label;
  if (snapshot.clientId !== binding.clientId || !row || row.hashString.toLowerCase() !== binding.hash ||
      row.downloadDir !== binding.directory || !owner.trim() || !row.labels.includes(owner))
    throw new Error("Private daemon record no longer matches the exact binding");
  return row;
}
export function completeDaemonRecord(binding: DaemonBinding, snapshot: RetirementDaemonSnapshot) {
  const row = validateDaemonBinding(binding, snapshot);
  if (!completeTransmissionSeed(row) || !count.safeParse(row.secondsSeeding).success)
    throw new Error("Daemon record is not fully complete with a known actual seed counter");
  return row;
}
export function eligibleDaemonRecord(binding: DaemonBinding, snapshot: RetirementDaemonSnapshot, now: number) {
  const row = completeDaemonRecord(binding, snapshot);
  const trackers = allTrackerRetirementEvidence(row.trackerStats, now);
  if (!trackers) throw new Error("Not every current tracker explicitly reports unregistration");
  return { row, trackers };
}
export function daemonRemovalProof(binding: DaemonBinding, snapshot: RetirementDaemonSnapshot, now: number): RemovalProof | null {
  const row = completeDaemonRecord(binding,snapshot);
  const trackers = knownTrackerSet(row.trackerStats,now);
  if (!trackers) return null;
  const registration = retirementDigest([binding.bindingDigest,snapshot.clientId,snapshot.identityDigest,
    snapshot.sessionDigest,row.id,row.totalSize,row.labels.includes("Podible Seed Only")]);
  return {registration,trackers:trackers.trackerSetDigest,announcedAt:trackers.trackers.map(t => t.announcedAt),
    seedSeconds:row.secondsSeeding};
}
/** Existing credentials, fixed loopback URL, no file deletion capability. Never used without the required writer fence. */
export function privateRetirementDaemon(options: {
  readIdentity?: typeof readTransmissionIdentity; fetcher?: typeof fetch; now?: () => number;
} = {}): RetirementDaemon {
  const identityReader = options.readIdentity ?? readTransmissionIdentity;
  const identity = identityReader();
  return transmissionRetirementDaemon(`transmission:${identity.id}`, {
    readIdentity:identityReader, fetcher:options.fetcher ?? boundedStewardshipFetch, now:options.now,
  },identity);
}

export function transmissionRetirementDaemon(clientId:string, options: {
  readIdentity:()=>{username:string;password:string}; fetcher:typeof fetch; now?:()=>number;
}, identity = options.readIdentity()):RetirementDaemon<DaemonBinding> {
  const identityReader = options.readIdentity;
  const identityDigest = retirementDigest(identity);
  const {fetcher} = options;
  const url = "http://127.0.0.1:9091/transmission/rpc";
  const rpc = new TransmissionRpc({ url, username: identity.username, password: identity.password, fetcher, timeoutMs: 5000 });
  const currentIdentity = () => {
    if (retirementDigest(identityReader()) !== identityDigest) throw new Error("Private daemon identity changed");
  };
  async function session() {
    currentIdentity();
    const value = await rpc.call("session-get", { fields: ["session-id"] });
    return z.string().min(16).max(256).parse(value["session-id"]);
  }
  async function read(binding: DaemonBinding, includeFiles = false): Promise<RetirementDaemonSnapshot> {
    if (binding.clientId !== clientId) throw new Error("Foreign private daemon binding");
    const before = await session();
    const data = await rpc.call("torrent-get", { ids: [binding.hash], fields: [
      "id", "hashString", "downloadDir", "labels", "status", "leftUntilDone", "secondsSeeding", "totalSize",
      "sizeWhenDone", "haveValid", "haveUnchecked", "error", "trackerStats", ...(includeFiles ? ["files", "fileStats"] : []),
    ] });
    const rows = z.array(rowSchema).max(1).parse(data.torrents);
    const after = await session(); currentIdentity();
    if (before !== after) throw new Error("Private daemon session changed during observation");
    const snapshot = { clientId, identityDigest, sessionDigest: retirementDigest(after), record: rows[0] ?? null };
    if (snapshot.record) validateDaemonBinding(binding, snapshot);
    return snapshot;
  }
  return {
    clientId, read,
    async removeRecord(binding, expected, obligation, beforeSend, validateCandidate) {
      let token, id;
      try {
        const fresh = await read(binding, !!validateCandidate);
        if (validateCandidate) await validateCandidate(fresh);
        token = await session();
        if (retirementDigest(token) !== expected.sessionDigest) throw new Error("Private daemon session changed");
        const now = (options.now ?? Date.now)();
        if (obligation === "confirmed-unregistered-orphan") {
          eligibleDaemonRecord(binding,expected,now);
          eligibleDaemonRecord(binding,fresh,now);
        }
        const prior = daemonRemovalProof(binding,expected,now);
        const proof = daemonRemovalProof(binding,fresh,now);
        if (!prior || !permitsRemoval(proof,prior,0,obligation))
          throw new Error("Private daemon evidence changed before record-only removal");
        id = fresh.record!.id;
        currentIdentity();
        beforeSend(proof);
      } catch (cause) {
        throw new RemovalNotSent("Record-only removal refused before dispatch", {cause});
      }
      // A 409 is NOT retried. Numeric IDs are scoped to this pinned daemon session.
      const response = await fetcher(url, { method: "POST", redirect: "error", signal: AbortSignal.timeout(5000),
        headers: { "Content-Type": "application/json", "X-Transmission-Session-Id": token,
          Authorization: `Basic ${Buffer.from(`${identity.username}:${identity.password}`).toString("base64")}` },
        body: JSON.stringify({ method: "torrent-remove", arguments: { ids: [id], "delete-local-data": false } }),
      });
      if (!response.ok) { void response.body?.cancel().catch(() => {}); throw new Error("Record-only removal acknowledgement is unavailable"); }
      const result = z.object({ result: z.literal("success") }).safeParse(await response.json());
      if (!result.success) throw new Error("Record-only removal acknowledgement is unavailable");
    },
  };
}
