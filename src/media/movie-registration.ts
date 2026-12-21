import { builtinIdentities } from "@podible/application/formats";
import { movieFamily } from "@podible/movies/family";
import { register } from "./registration";

export const movieInput = register(builtinIdentities[1], movieFamily, repo => repo.movies.hasTargets());
export const movies = movieInput.descriptor;
