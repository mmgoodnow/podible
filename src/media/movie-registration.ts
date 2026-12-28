import { builtinIdentities } from "@podible/application/formats";
import { register } from "./registration";

export const movieInput = register(builtinIdentities[1], repo => repo.movies.hasTargets());
export const movies = movieInput.descriptor;
