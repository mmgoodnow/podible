import { videoClock } from "../fixtures/video-providers";
import { forMovieRequestView, forRecoveryService } from "../fixtures/inputs";
import { test, expect } from "bun:test";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { promises as fs } from "node:fs";
import { movieLibrary } from "../fixtures/movie-library";
import { fixtureMovie } from "../fixtures/movie-services";
import { movieRequestView } from "../../src/movies/service";
import { movieRoots } from "../../src/movies/acquisition-input";
import { movieViewEntries } from "../../src/movies/publication";
import { RecoveryService } from "../../src/media/recovery";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

test("repair rebuilds a view without downloading and only invalidates on confirmed file loss",async()=>{
  const s=await movieLibrary();
  try {
    using ports = s.providers();
    using clock = videoClock(s.db);
    const {repo,fixture,request}=s;
    fixture.addOffer("original",1280);
    s.enqueue();
    const tick=operationDispatcher(s.context);
    await tick();
    clock.advance();
    await tick();
    const ready=()=>movieRequestView(forMovieRequestView(repo),request.requestId).available;
    expect(ready()).toBe(true);
    const roots=movieRoots(s.root,repo.settings.ensureSettings().movies.plexViewPath);
    const entry=movieViewEntries(repo.movies,roots)[0]!;
    const link=join(roots.viewRoot,entry.relativePath);
    // A catalog correction must not redirect recovery to a freshly rendered name.
    repo.movies.upsertMovie({...fixtureMovie,title:"Corrected Movie Title"});
    const recovery=new RecoveryService(forRecoveryService(repo));
    const key={namespace:"movie-target" as const,id:String(request.targetId)};
    const preview=()=>recovery.preview({targets:[key]}).resources[0]!;
    const command=(action:"repair-view"|"queue-acquisition")=>({operationId:randomUUID(),targets:[{key,action,expectedRevision:preview().revision}]});
    await fs.unlink(link);
    // A missing symlink is repairable. Missing or conflicting authority
    // for its destination must never authorize a new link by guessing.
    expect(preview().action).toBe("repair-view");
    for (const damage of [
      "DELETE FROM video_playback_links",
      "UPDATE video_playback_links SET relative_path='other.mkv'",
      "DELETE FROM lifecycle_playback_records",
      "UPDATE lifecycle_playback_records SET seal='corrupt'",
    ]) {
      s.db.exec("SAVEPOINT evidence");
      try {
        expect(s.db.run(damage).changes).toBe(1);
        expect(preview().action).toBe("blocked");
      } finally { s.db.exec("ROLLBACK TO evidence; RELEASE evidence"); }
    }
    const restore=command("repair-view");
    await fs.rename(roots.contentRoot,roots.contentRoot+".offline");
    expect(preview()).toMatchObject({mount:{state:"unavailable"},canonical:{state:"unknown"}});
    expect(recovery.recover(restore).results[0]!.status).toBe("blocked");
    expect(repo.movies.acquisitions(request.targetId)).toHaveLength(1);
    await fs.rename(roots.contentRoot+".offline",roots.contentRoot);
    expect(recovery.recover(command("repair-view")).results[0]!.status).toBe("repaired");
    expect(await fs.realpath(link)).toBe(entry.contentPath);
    expect(repo.movies.acquisitions(request.targetId)).toHaveLength(1);
    await fs.unlink(entry.contentPath);
    expect(preview().canonical.state).toBe("missing");
    const replace=command("queue-acquisition");
    const result=recovery.recover(replace);
    expect(result.results[0]!.status).toBe("queued");
    expect(ready()).toBe(false);
    expect(recovery.recover(replace)).toEqual(result);
    expect(repo.movies.acquisitions(request.targetId)).toHaveLength(2);
    expect(fixture.stats).toMatchObject({snatches:1,removals:0,rechecks:0});
  } finally {await s.close();}
});
