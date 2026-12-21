import { builtinIdentities } from "@podible/application/formats";
import { tvFamily } from "@podible/tv/family";
import { register } from "./registration";

export const tvInput = register(builtinIdentities[2], tvFamily, repo => repo.tv.hasTargets());
export const series = tvInput.descriptor;
