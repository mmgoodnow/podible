import { builtinIdentities } from "@podible/application/formats";
import { register } from "./registration";

export const bookInput = register(builtinIdentities[0], repo => repo.catalog.hasBooks());
export const books = bookInput.descriptor;
