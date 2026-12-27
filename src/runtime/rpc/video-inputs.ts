import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import type { LibraryStore } from "../../db/library-store";
import { movieRequestView } from "../../movies/service";
import { retention } from "../persistence/lifecycle";
import { movies, tv, videoProgress } from "../persistence/video";

export function movieViews(db: Database) {
  const film = movies(db);
  const reads = {
    progress: (id:number) => videoProgress(db, "movie", [id]).get(id),
    movies: methods(film, "requestById", "movie", "acquisitions", "events", "downloads"),
  };
  return (binding: FamilyIdentity<"movie">, ids: number[]) => {
    const available = film.availabilityForRequests(ids, binding);
    const movies = { ...reads.movies, target: (id: number) => available.get(id) ?? null };
    return ids.map(id => movieRequestView({ ...reads, movies }, id));
  };
}

export function withdrawal(db: Database, jobs: LibraryStore) {
  const beforeWrite = jobs.writeFence(db);
  return {
    ...methods(jobs, "transaction", "schedule", "withdrawWork"),
    retention: methods(retention(db, beforeWrite), "get", "withdraw"),
    movies: methods(movies(db, beforeWrite), "requestById", "withdrawRequest", "openJobs"),
    tv: methods(tv(db, beforeWrite), "requestById", "withdrawRequest", "openJobs"),
  };
}
