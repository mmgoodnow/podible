import { builtinIdentities } from "@podible/application/formats";
import { bookFamily } from "@podible/books/family";
import { register } from "./registration";

export const bookInput = register(builtinIdentities[0], bookFamily, repo => repo.catalog.hasBooks());
export const books = bookInput.descriptor;
export { segment } from "@podible/books/family";
