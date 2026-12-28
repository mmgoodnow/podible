import { builtinIdentities } from "@podible/application/formats";
import { register } from "./registration";

export const tvInput = register(builtinIdentities[2], repo => repo.tv.hasTargets());
export const series = tvInput.descriptor;
