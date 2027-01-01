import { words } from "../engine/values/reading";
import { languages } from "./book-titles";

const normalize = (text: string) => words(text.replaceAll("&", " and "));

// A stem must retain all distinctive words in order. Never accept a prefix,
// drop a sequel number, or treat a bare digit as a recording version.
function spellsTitle(stem: string, name: string, archive: boolean, surname?: string) {
  const full = normalize(name);
  const title = full.replace(/^(?:the|a|an) /, "");
  for (const spelling of new Set([full, title])) {
    const compact = spelling.replaceAll(" ", "");
    if (compact.length < 6) continue;
    if (stem === compact) return true;
    if (/ version \d+$/.test(spelling) && stem === compact.replace(/version(\d+)$/, "ver$1")) return true;
    if (!archive) continue;
    // An appended surname corroborates a title. It does not establish the
    // full author or narrator credit, so do not manufacture one.
    if (surname && stem === compact + surname) return true;
  }
  // Archive filenames sometimes drop connecting words. Require a long
  // match with at least one word on each side of every omission.
  const tokens = title.split(" ");
  const content = tokens.filter((t,i) =>
    !i || i === tokens.length-1 || !/^(?:a|an|the|from|of|on|in)$/.test(t));
  return archive && content.length >= 2 && stem.length >= 12 && stem === content.join("");
}

// A catalog and a release that independently print the full title can
// explain a shortened archive stem. Keep meaningful edition qualifiers.
function archiveTitle(name: string, release?: string) {
  if (!release) return;
  const omitArticle = (s: string) => normalize(s).replace(/^(?:the|a|an) /, "");
  if (omitArticle(name) !== omitArticle(release)) return;
  const [main, subtitle] = name.split(/\s*(?::|; or\b)\s*/i,2);
  if (!main || !subtitle || !omitArticle(main).includes(" ") || omitArticle(main).length < 11) return;
  if (/\d|\b(?:[ivxlcdm]+|book|part|vol|volume|edition|version|sequel|translation|revised|abridged|unabridged|dramati[sz]ed|series|trilogy)\b/.test(words(name.slice(main.length)))) return;
  return main;
}

export function expandStem(filename: string, names: readonly string[], authors: readonly string[], release?: string): string {
  const archive = /_librivox\.(?:m4b|mp3)$/i.test(filename);
  const family = authors.length === 1 ? words(authors[0]).split(" ").at(-1) : undefined;
  const surname = family && family.length >= 4 ? family : undefined;

  // A part can touch the title. Preserve the marker and any later evidence.
  const end = archive
    ? filename.search(/part\d+(?=[_. -])|[ ._-](?=part[ ._-]*\d|\d+kb(?:ps)?[ ._-]|librivox\.)/i)
    : filename.search(/part\d+(?=[_. -])| (?=part[ ._-]*\d)|[._-]/i);
  if (end < 6) return filename;
  const raw = filename.slice(0, end);
  const stems = [raw];
  if (archive) {
    // LibriVox uses [reader initials_]YYMM and sometimes a .poem tag.
    // Only accept this convention in marked archive files. Preserve language,
    // performance, part designations and Roman sequel numbers.
    const date = /_\d{2}(?:0[1-9]|1[0-2])(?:\.poem)?$/i.exec(raw);
    if (date) {
      const base = raw.slice(0, date.index);
      stems.push(base);
      const initials = /_([a-z]{2})$/i.exec(base)?.[1].toLowerCase();
      if (initials && !/^(?:[ivxlcdm]+|ga|pt)$/.test(initials) && !languages.some(([,code]) => code === initials))
        stems.push(base.slice(0,-3));
    }
  }
  const spellings = stems.map(s => normalize(s).replaceAll(" ", ""));
  const matches = names.filter(name => {
    if (spellings.some(s => spellsTitle(s, name, archive, surname))) return true;
    const main = archive && archiveTitle(name, release);
    return main && spellings.some(s => spellsTitle(s, main, true, surname));
  });
  if (matches.length !== 1) return filename;
  const suffix = filename.slice(raw.trimEnd().length);
  return matches[0] + (/^part/i.test(suffix) ? " " : "") + suffix;
}
