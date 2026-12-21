import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { movieRequestView } from "../../movies/service";
import { retention } from "../persistence/lifecycle";
import { movies, tv } from "../persistence/video";

export function movieView(db: Database, jobs: JobStore) {
  const film = movies(db);
  const reads = {
    getJob: jobs.getJob.bind(jobs),
    movies: {
      requestById: film.requestById.bind(film),
      target: film.target.bind(film),
      movie: film.movie.bind(film),
      version: film.version.bind(film),
      acquisitions: film.acquisitions.bind(film),
      events: film.events.bind(film),
      downloads: film.downloads.bind(film),
    },
  };
  return (id: number) => movieRequestView(reads, id);
}

export function withdrawal(db: Database, jobs: JobStore) {
  const beforeWrite = jobs.writeFence(db);
  const film = movies(db, beforeWrite);
  const shows = tv(db, beforeWrite);
  const presence = retention(db, beforeWrite);
  return {
    transaction: jobs.transaction.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    withdrawWork: jobs.withdrawWork.bind(jobs),
    retention: { get: presence.get.bind(presence), withdraw: presence.withdraw.bind(presence) },
    movies: {
      requestById: film.requestById.bind(film),
      withdrawRequest: film.withdrawRequest.bind(film),
      openJobs: film.openJobs.bind(film),
    },
    tv: {
      requestById: shows.requestById.bind(shows),
      withdrawRequest: shows.withdrawRequest.bind(shows),
      openJobs: shows.openJobs.bind(shows),
    },
  };
}
