import { expect, test } from "bun:test";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";
import { calls } from "../architecture/lifecycle-client";
import { worker } from "../architecture/lifecycle-probes";

test("a lost movie or season add waits for the original folder across restarts", async () => {
  for (const kind of ["movie","tv"]) {
    await using f = await fixture();
    const app = await scenario(f, "uncertain-" + kind);
    if (kind === "movie") await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
    else {
      const entry = app.tv.entry();
      entry.episodes = entry.episodes.filter(ep => ["tvdb:7001","tvdb:7002"].includes(ep.key));
      app.tv.setEntry(entry);
      await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
    }

    // Kill the worker after Transmission accepts the bytes but before it can
    // save the reply. A new process must check the original registration.
    await app.run("crash");
    const accepted = calls(f.root).filter(call => call.kind === "accepted");
    expect(accepted).toHaveLength(1);
    const hash = accepted[0]!.subject;
    const searches = app.count("search");
    const path = join(f.root, hash + ".json");
    const saved = await readFile(path,"utf8");
    const registration = JSON.parse(saved);
    registration.location.relativePath = "unrelated";
    await writeFile(path,JSON.stringify(registration));
    await expect(worker(f.root,"finish")).rejects.toThrow("Transfer identity or destination mismatch");
    expect(calls(f.root).filter(c => c.kind === "inspect-client").map(c => c.subject)).toEqual([hash]);
    expect(app.count("add-request")).toBe(1);
    expect(app.active()).toEqual([]);
    await writeFile(path,saved);
    f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquisition'");
    await app.run();
    expect(app.sql("SELECT status FROM operations WHERE kind='acquisition'")).toEqual([["done"]]);
    expect(app.active().length).toBeGreaterThan(0);
    expect(app.count("search")).toBe(searches);
    expect(app.count("add-request")).toBe(1);
  }
}, 40_000);
