import { albumUpgrade } from "../fixtures/album-upgrade";
import { join, resolve } from "node:path";
import { writeFile } from "node:fs/promises";
import * as openLibrary from "../../src/library/openlibrary";
import { calls, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { book, scenario } from "./lifecycle-library";
import { fixtureMovie } from "../fixtures/movie-services";
import { paperback } from "../fixtures/paperback";
import { expect, spyOn } from "bun:test";
import { albumRequest } from "../fixtures/album-family/lifecycle";
import { readFileSync } from "node:fs";
import { videoClock, videoProviders } from "../fixtures/video-providers";
import type { JourneyServices } from "../fixtures/journeys";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { fixture } from "../fixtures/pressure";

type Host = Awaited<ReturnType<typeof fixture>>;
export type Family = "book" | "movie" | "TV pack" | "synthetic album";

export async function dispatchUntil(f: Host, {bookTorrentClient, ...services}: JourneyServices, done: () => boolean) {
  using ports = services.movieServices || services.tvServices
    ? videoProviders({ movie: services.movieServices, tv: services.tvServices, entry: () => f.repo.tv.entries()[0]! })
    : undefined;
  using clock = (ports || bookTorrentClient) && videoClock(f.db);
  const tick = operationDispatcher({ ...f.context, ...services, downloadNetworkAvailable:async () => true });
  for (let turn = 0; turn < 40; turn++) {
    if (done()) return;
    if (clock) clock.advance();
    else {
      f.repo.operations.signalTransfers();
      f.db.run("UPDATE operations SET due_ms=0 WHERE status IN ('ready','waiting')");
    }
    if (!await tick()) break;
  }
  if (!done()) throw Error(JSON.stringify(f.db.query("SELECT id, kind, status, stage, failure FROM operations").all()));
}

export function active(f: Host) {
  return f.db.query<{ item_id: string; version_id: string; native_id: string }, []>(`
    SELECT p.item_id, p.version_id, t.native_id FROM lifecycle_publications p
    JOIN lifecycle_file_sources s USING(item_id,version_id)
    JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
    JOIN lifecycle_transfers t ON t.id=o.transfer_id WHERE p.status='active' ORDER BY p.item_id`).all();
}

// Run the same boundary check after a real request and worker restart. The
// book and video upgrades enter through RSS, the extra catalog through RPC.
export async function prepareUpgrade(f: Host, family: Family) {
  const ordered = family === "synthetic album";
  const app = await scenario(f, "reader-boundary", ordered);
  const { root } = f;
  const video = (title: string, media: "movie" | "tv", file: string): Offering =>
    ({ title, media, file, path: title + ".mkv" });
  let previous: Offering[];
  let next: Offering;
  let request: () => Promise<unknown>;
  if (family === "book") {
    const name = "Low Tide Reed English Edition 1 Translated by Robin";
    await writeFile(join(root, "original.pdf"), paperback());
    previous = [{ media: "ebook", file: "original.pdf", title: name + " PDF", path: name + ".pdf" }];
    next = { media: "ebook", file: "book.epub", title: name + " EPUB", path: name + ".epub" };
    request = () => app.rpc("library.create", { openLibraryKey: book.openLibraryKey });
  } else if (family === "movie") {
    previous = [video("A Fixture Film 2024 WEB 720p", "movie", "small.mkv")];
    next = video("A Fixture Film 2024 1080p", "movie", "video.mkv");
    request = () => app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
  } else if (family === "TV pack") {
    previous = [1, 2, 3].map(index => video("A Work S01E0" + index + " 720p", "tv", "small.mkv"));
    next = { media: "tv", title: "A Work S01 1080p", path: "A Work S01 1080p", file: "",
      members: [3, 1, 2].map(index => ({ path: "A Work S01E0" + index + " 1080p.mkv", file: "S01E0"+index+".mkv" })) };
    request = () => app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1] });
  } else {
    const { original, upgrade } = await albumUpgrade(root, app);
    previous = [original];
    next = upgrade;
    request = () => app.rpc("items.request", albumRequest);
  }
  await app.present(previous);
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...book, identifiers: { openlibrary: book.openLibraryKey }, series: [],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  const requested = await request();
  await app.run("baseline");
  const sources = previous.map(row => sourceRow(root, row).infoHash!);
  const before = active(f);
  const subjects = before.filter(row => sources.includes(row.native_id));
  expect(subjects.map(row => row.native_id).sort()).toEqual([...sources].sort());
  // A pack can list episodes out of order. Give each a distinct payload so
  // both the simulated destination and our final byte check detect swaps.
  for (const member of next.members ?? []) {
    const result=Bun.spawnSync(["ffmpeg","-nostdin","-v","error","-i",join(root,"video.mkv"),
      "-c","copy","-metadata","title="+member.path,join(root,member.file)]);
    if (result.exitCode!==0) throw Error(result.stderr.toString());
  }
  await app.present([...previous.map(row => ({...row, visible: false})), { ...next, visible: ordered }]);
  if (ordered) {
    const { requestId } = requested as { requestId: number };
    await app.rpc("items.upgrade", { requestId });
  } else {
    await presentFeed(root, next.media, [next]);
    await app.rpc("indexerFeeds.sync", {});
  }
  const nativeId = sourceRow(root, next).infoHash!;
  const copies = () => f.db.query<{item:string; path:string},[]>(
    `SELECT p.item_id AS item,f.path FROM lifecycle_publications p JOIN lifecycle_version_files v USING(item_id,version_id)
      JOIN lifecycle_files f ON f.id=v.file_id WHERE p.status='active' ORDER BY p.item_id`).all()
    .filter(row=>subjects.some(s=>s.item_id===row.item));
  const base = family==="movie" ? f.contentRoot : family==="TV pack" ? join(f.settings.tv.managedRoot,"objects") : f.settings.libraryRoot;
  const original = copies().map(row=>resolve(base,row.path));
  const bytes = original.map(path=>readFileSync(path));
  expect(original).toHaveLength(subjects.length);
  const sends = () => calls(root).filter(row=>row.kind==="add-request" && row.subject===nativeId);
  const upgrade = () => {
    const rows=f.db.query<{id:string; status:string},[]>(
      "SELECT id,status FROM lifecycle_acquisitions WHERE reason='upgrade'").all();
    expect(rows).toHaveLength(1);
    return rows[0]!;
  };
  const priorVersions = f.db.query("SELECT id FROM lifecycle_versions").values().length;
  function verify() {
    expect(sends()).toHaveLength(1);
    expect(upgrade().status).toBe("finished");
    expect(f.repo.operations.get("acquisition:"+upgrade().id)?.status).toBe("done");
    const now=active(f);
    expect(now.map(row=>row.item_id)).toEqual(before.map(row=>row.item_id));
    const upgraded=now.filter(row=>subjects.some(s=>s.item_id===row.item_id));
    expect(new Set(upgraded.map(row=>row.version_id)).size).toBe(1);
    for(const old of before) {
      const row=now.find(row=>row.item_id===old.item_id)!;
      if(subjects.includes(old)) {
        expect(row.native_id).toBe(nativeId);
        expect(row.version_id).not.toBe(old.version_id);
      } else expect(row).toEqual(old);
    }
    expect(original.map(path=>readFileSync(path))).toEqual(bytes);
    const expected=subjects.map(row=>{
      const index=sources.indexOf(row.native_id);
      const file=next.members ? "S01E0"+(index+1)+".mkv" : next.file;
      return readFileSync(join(root,file));
    });
    expect(copies().map(row=>readFileSync(resolve(base,row.path)))).toEqual(expected);
    expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toHaveLength(priorVersions+1);
    expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged'").all()).toEqual([]);
    expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  }
  return {before,subjects,nativeId,app,sends,verify,upgrade};
}
