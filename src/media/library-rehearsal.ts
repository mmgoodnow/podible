import type { Access } from "../runtime/store-ports";
import { randomUUID } from "node:crypto";
import { linkSync, lstatSync, mkdirSync, realpathSync, unlinkSync } from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import { migrationSourceSchema, readMigrationInventory } from "./library-migration";

const id = z.number().int().positive().safe();
const count = z.number().int().nonnegative().safe();
const maxFiles = 250, batchSize = 8, maxRehearsals = 40;
const recentKey = "library-rehearsal:recent";
const operationKey = (operationId: string) => `library-rehearsal:${operationId}`;
const extension = /^(?:\.mkv|\.mp4|\.m4v|\.avi|\.mov|\.ts)$/i;
type Source = z.infer<typeof migrationSourceSchema>;
const directory = z.string().min(1).max(4096);
export const rehearsalInput = z.object({ source: migrationSourceSchema, sourceId: id, catalogId: id, sourceRoot: directory }).strict();
export const rehearsalAdvanceInput = z.object({ id: z.string().uuid(), action: z.enum(["stage", "roll-back"]) }).strict();
const phase = z.enum(["planned", "staging", "staged", "rolling-back", "rolled-back"]);
const identity = z.object({ device: z.string(), inode: z.string() });
const fileIdentity = identity.extend({ bytes: id, changed: z.string() });
const coordinate = z.object({ season: count, episode: count });
const file = z.object({ sourcePath: directory, name: z.string().regex(/^\d+\.(?:mkv|mp4|m4v|avi|mov|ts)$/),
  identity: fileIdentity, episodes: z.array(coordinate) });
export const rehearsalState = z.object({ id: z.string().uuid(), source: migrationSourceSchema, title: z.string(),
  phase, total: id, processed: count, bytes: count, updatedAt: z.string(), issue: z.string().nullable() });
export const rehearsalStatusResult = z.object({ rehearsal: rehearsalState.nullable() });
const operation = rehearsalState.extend({
  sourceRoot: directory, sourceDirectory: identity, destination: directory, destinationDirectory: identity,
  files: z.array(file).min(1).max(maxFiles), stageCursor: count, rollbackCursor: count,
});
type Operation = z.infer<typeof operation>;
type ManifestFile = z.infer<typeof file>;
type AdvanceInput = z.infer<typeof rehearsalAdvanceInput>;
const list = z.array(z.string().uuid()).max(maxRehearsals);
const boundTitle = z.object({ id, title: z.string(), path: directory, tmdbId: id.optional(), tvdbId: id.optional() });
const boundFile = z.object({ id, movieId: id.optional(), seriesId: id.optional(), relativePath: directory, size: id });
const boundEpisode = z.object({ id, seriesId: id, episodeFileId: count, seasonNumber: count, episodeNumber: count });

class Blocked extends Error {}
const fail = (message: string): never => { throw new Blocked(message); };
function safeCall<T>(perform: () => T): T {
  try { return perform(); }
  catch (error) {
    if (error instanceof Blocked) throw error;
    throw new Error("The rehearsal could not inspect the selected storage. Check paths and access.");
  }
}
const inside = (root: string, child: string) => child.startsWith(root + path.sep);
const same = (expected: z.infer<typeof identity>, actual: z.infer<typeof identity>) =>
  expected.device === actual.device && expected.inode === actual.inode;
const objectIdentity = (stat: { dev: bigint; ino: bigint }) => ({ device: String(stat.dev), inode: String(stat.ino) });
function dir(root: string) {
  if (!path.isAbsolute(root) || path.normalize(root) !== root || path.dirname(root) === root || realpathSync(root) !== root)
    fail("Use an absolute directory visible to Podible, without parent traversal or symlinks.");
  const stat = lstatSync(root, { bigint: true });
  if (!stat.isDirectory()) fail("A rehearsal root is not a directory.");
  return objectIdentity(stat);
}
function regular(name: string) {
  // lstat also distinguishes a broken symlink from an absent file.
  const stat = lstatSync(name, { bigint: true, throwIfNoEntry: false });
  if (!stat) return null;
  const bytes = Number(stat.size);
  if (!stat.isFile() || realpathSync(name) !== name || !id.safeParse(bytes).success)
    fail("A selected path is not a regular file at its expected location.");
  return { ...objectIdentity(stat), bytes, changed: String(stat.mtimeNs) };
}
function sameFile(a: ManifestFile["identity"], b: ManifestFile["identity"] | null) {
  return !!b && same(a, b) && a.bytes === b.bytes && a.changed === b.changed;
}
function privateDirectory(name: string) {
  try { mkdirSync(name, { mode: 0o700 }); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error; }
  dir(name);
  const stat = lstatSync(name);
  if ((stat.mode & 0o077) !== 0 || (process.getuid && stat.uid !== process.getuid()))
    fail("The rehearsal directory is not private to Podible.");
}
type RehearsalChanges = Access<"transaction" | "getSettings" | "getJsonState" | "setJsonState">;

function read(repo: Access<"getJsonState">, operationId: string) {
  const value = repo.getJsonState(operationKey(operationId));
  return value === null ? null : operation.parse(value);
}
function ids(repo: Access<"getJsonState">) { return list.parse(repo.getJsonState(recentKey) ?? []); }
const result = (op: Operation | null) => ({ rehearsal: op ? rehearsalState.parse(op) : null });
export function rehearsalStatus(repo: Access<"getJsonState">) {
  const latest = ids(repo).at(-1);
  return result(latest ? read(repo, latest) : null);
}

function sourceName(source: Source) { return source === "radarr" ? "Radarr" : "Sonarr"; }
export async function prepareRehearsal(repo: RehearsalChanges, settings: AppSettings, input: z.infer<typeof rehearsalInput>,
  options: { fetcher?: typeof fetch; label?: (title: string) => string } = {}) {
  const { source, sourceId, catalogId, sourceRoot } = rehearsalInput.parse(input);
  const destination = settings.storageRoot;
  const opts = { fetcher: options.fetcher };
  if (!destination) throw new Error("Configure the single library root in Storage first.");
  if (sourceRoot === destination || inside(sourceRoot, destination) || inside(destination, sourceRoot))
    throw new Error("Choose a legacy media directory separate from the managed library root.");
  const active = rehearsalStatus(repo).rehearsal;
  if (active && active.phase !== "rolled-back") throw new Error("Roll back the current rehearsal before preparing another.");
  const movie = source === "radarr";
  const [title, providerFiles, episodes] = await Promise.all([
    readMigrationInventory(settings, source, `${movie ? "movie" : "series"}/${sourceId}`, boundTitle, opts),
    readMigrationInventory(settings, source, movie ? `moviefile?movieId=${sourceId}` : `episodefile?seriesId=${sourceId}`,
      z.array(boundFile).max(maxFiles), opts),
    movie ? [] : readMigrationInventory(settings, source, `episode?seriesId=${sourceId}`, z.array(boundEpisode).max(5000), opts),
  ]);
  if (title.id !== sourceId || (movie ? title.tmdbId : title.tvdbId) !== catalogId)
    throw new Error(`${sourceName(source)} changed the title's identity. Scan again before staging.`);
  if (!providerFiles.length || (movie && providerFiles.length !== 1)) throw new Error("This rehearsal needs one unambiguous movie file or a bounded TV file inventory.");
  if (new Set(providerFiles.map(item => item.id)).size !== providerFiles.length)
    throw new Error("The source returned duplicate file records.");
  const byFile = new Map<number, ManifestFile["episodes"]>();
  const coordinateSet = new Set<string>();
  for (const episode of episodes) {
    if (episode.seriesId !== sourceId) throw new Error("The source returned an episode from another series.");
    if (!episode.episodeFileId) continue;
    const k = `${episode.seasonNumber}:${episode.episodeNumber}`;
    if (coordinateSet.has(k) || !providerFiles.some(item => item.id === episode.episodeFileId))
      throw new Error("This series has ambiguous or stale episode-file coverage.");
    coordinateSet.add(k);
    const members = byFile.get(episode.episodeFileId) ?? [];
    members.push({ season: episode.seasonNumber, episode: episode.episodeNumber });
    byFile.set(episode.episodeFileId, members);
  }
  const checked = safeCall(() => {
    const sourceDirectory = dir(sourceRoot), destinationDirectory = dir(destination);
    if (!inside(sourceRoot,title.path)) fail("The title directory is outside the legacy root you approved.");
    dir(title.path);
    const paths = new Set<string>();
    const files = providerFiles.map(item => {
      if ((movie ? item.movieId : item.seriesId) !== sourceId) fail("The source returned a file owned by another title.");
      if (path.isAbsolute(item.relativePath) || item.relativePath.split("/").some(part => !part || part === "." || part === ".."))
        fail("A provider file path is not safely relative to its title.");
      const sourcePath = path.join(title.path,item.relativePath);
      const suffix = path.extname(sourcePath).toLowerCase(), snapshot = regular(sourcePath);
      if (!snapshot || snapshot.bytes !== item.size || !extension.test(suffix))
        return fail("A provider file is missing, has a size mismatch, or is not a supported media file.");
      if (snapshot.device !== destinationDirectory.device)
        fail("This title is on another filesystem. The rehearsal does not copy media or move the source.");
      if (paths.has(sourcePath)) fail("The source returned the same file path more than once.");
      paths.add(sourcePath);
      const members = byFile.get(item.id) ?? [];
      if (!movie && !members.length) fail("An episode file has no verified Sonarr numbering.");
      return { sourcePath, name: `${item.id}${suffix}`, identity: snapshot, episodes: members };
    });
    return { files, sourceDirectory, destinationDirectory };
  });
  const op = operation.parse({ ...checked, id: randomUUID(), title: options.label?.(title.title) ?? title.title.slice(0,300),
    source, sourceRoot, destination, phase: "planned", total: checked.files.length, processed: 0,
    bytes: checked.files.reduce((sum,file) => sum + file.identity.bytes,0), updatedAt: new Date().toISOString(),
    issue: null, stageCursor: 0, rollbackCursor: 0 });
  return repo.transaction(() => {
    const history = ids(repo), latest = history.at(-1);
    if (latest && read(repo, latest)?.phase !== "rolled-back") throw new Error("Another rehearsal was prepared first.");
    if (history.length >= maxRehearsals) throw new Error("The retained rehearsal history is full.");
    if (repo.getSettings().storageRoot !== destination) throw new Error("The managed root changed. Prepare a new rehearsal.");
    repo.setJsonState(operationKey(op.id), op);
    repo.setJsonState(recentKey, [...history, op.id]);
    return result(op);
  });
}

export function advanceRehearsal(repo: RehearsalChanges, input: AdvanceInput) {
  const { id: operationId, action } = rehearsalAdvanceInput.parse(input);
  return repo.transaction(() => {
    const op = read(repo, operationId);
    if (!op || ids(repo).at(-1) !== operationId) throw new Error("This is not the current rehearsal.");
    if (op.phase === "rolled-back" || (op.phase === "staged" && action === "stage")) return result(op);
    if (op.phase === "rolling-back" && action === "stage") throw new Error("Finish rolling back before staging again.");
    // The manifest was committed before any effects. Existing links are rechecked after an interrupted batch.
    const rollback = action === "roll-back";
    op.phase = rollback ? "rolling-back" : "staging";
    op.issue = null;
    try {
      const managed = repo.getSettings().storageRoot;
      if (managed !== op.destination || !same(op.destinationDirectory, dir(op.destination)))
        fail("The managed root or mount changed. No links will be changed on this mount.");
      if (!rollback && !same(op.sourceDirectory, dir(op.sourceRoot)))
        fail("The approved legacy directory changed. Roll back and prepare again.");
      const base = path.join(op.destination, ".podible-migration"), stage = path.join(base, op.id);
      if (!rollback || lstatSync(stage, { throwIfNoEntry: false })) {
        privateDirectory(base);
        privateDirectory(stage);
        const retained = path.join(stage, "retained");
        if (rollback) privateDirectory(retained);
        const cursor = rollback ? "rollbackCursor" : "stageCursor";
        for (const item of op.files.slice(op[cursor],op[cursor] + batchSize)) {
          const staged = path.join(stage,item.name);
          const existing = regular(staged);
          if (rollback) {
            if (existing) {
              if (!same(item.identity, existing)) fail("An unexpected file occupies the rehearsal directory. It was left alone.");
              const backup = path.join(retained,item.name);
              const prior = regular(backup);
              if (!prior) linkSync(staged,backup);
              const saved = regular(backup);
              if (!saved || !same(existing,saved)) fail("A retained link could not be verified. The staged link was left alone.");
              unlinkSync(staged);
            }
          } else {
            if (!inside(op.sourceRoot,item.sourcePath) || !sameFile(item.identity,regular(item.sourcePath)))
              fail("A source file changed since the plan. Roll back and rescan before using this title.");
            if (!existing) linkSync(item.sourcePath,staged);
            if (!sameFile(item.identity,regular(staged)))
              fail("The staged file did not match the saved source identity. No source file was changed.");
          }
          op[cursor]++;
        }
      } else op.rollbackCursor = op.files.length;
      const processed = rollback ? op.rollbackCursor : op.stageCursor;
      if (processed === op.total) op.phase = rollback ? "rolled-back" : "staged";
    } catch (error) {
      op.issue = error instanceof Blocked ? error.message : "The rehearsal could not verify or create a link. Check the mount and directory access.";
    }
    op.processed = rollback ? op.rollbackCursor : op.stageCursor;
    op.updatedAt = new Date().toISOString();
    repo.setJsonState(operationKey(op.id),op);
    return result(op);
  });
}
