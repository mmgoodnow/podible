import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { ScreenIssuesRepo } from "../../issues/repo";
import { MovieRepo } from "../../movies/repo";
import { MovieSeerrRepo } from "../../movies/seerr-repo";
import { MovieShadowRepo } from "../../movies/shadow-repo";
import { TvRepo } from "../../tv/repo";
import { TvShadowRepo } from "../../tv/shadow-repo";

export function movies(db: Database, beforeWrite: () => void = () => {}) {
  return new MovieRepo(db, beforeWrite);
}

export function movieSeerr(db: Database, beforeWrite: () => void = () => {}) {
  return new MovieSeerrRepo(db, beforeWrite);
}

export function screenIssues(db: Database, beforeWrite: () => void = () => {}) {
  return new ScreenIssuesRepo(db, beforeWrite);
}

export function tv(db: Database, beforeWrite: () => void = () => {}) {
  return new TvRepo(db, beforeWrite);
}

export function movieShadow(db: Database, jobs: JobStore) {
  return new MovieShadowRepo(db, jobs.writeFence(db), jobs.getJob.bind(jobs));
}

export function tvShadow(db: Database, jobs: JobStore) {
  return new TvShadowRepo(db, jobs.writeFence(db), jobs.getJob.bind(jobs));
}
