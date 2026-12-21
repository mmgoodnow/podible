import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import type { JobStore } from "../../db/job-store";
import { movieRequestView } from "../../movies/service";
import { retention } from "../persistence/lifecycle";
import { movies, tv } from "../persistence/video";

export function movieViews(db: Database, jobs: JobStore) {
  const film = movies(db);
  const reads = {
    getJob: jobs.getJob.bind(jobs),
    movies: methods(film, "requestById", "movie", "acquisitions", "events", "downloads"),
  };
  return (binding: FamilyIdentity<"movie">, ids: number[]) => {
    const available = film.availabilityForRequests(ids, binding);
    const movies = { ...reads.movies, target: (id: number) => available.get(id) ?? null };
    return ids.map(id => movieRequestView({ ...reads, movies }, id));
  };
}

export function withdrawal(db: Database, jobs: JobStore) {
  const beforeWrite = jobs.writeFence(db);
  return {
    ...methods(jobs, "transaction", "createJob", "withdrawWork"),
    retention: methods(retention(db, beforeWrite), "get", "withdraw"),
    movies: methods(movies(db, beforeWrite), "requestById", "withdrawRequest", "openJobs"),
    tv: methods(tv(db, beforeWrite), "requestById", "withdrawRequest", "openJobs"),
  };
}
