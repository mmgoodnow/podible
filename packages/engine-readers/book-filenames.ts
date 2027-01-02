import type { Alias, FileInput, FileReading, Span } from "../engine/values/evidence";
import { words } from "../engine/values/reading";
import { sequenceFiles } from "./book-parts";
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

// A delimited ISBN-13 is packaging metadata. A bare number, even a
// thirteen-digit one, can be part of the title or a series position.
export function ebookLabel(filename:string) {
  return filename.replace(/[ _-](97[89]\d{10})(?=\.(?:pdf|epub)$)/i,(suffix,isbn:string)=>{
    const sum = [...isbn].reduce((n,digit,i)=>n+Number(digit)*(i%2 ? 3 : 1),0);
    return sum%10===0 ? "" : suffix;
  }).replace(/\s+\(v\d+\.\d+(?:\.\d+)?\)(?=\s*(?:\((?:pdf|epub)\))?\.(?:pdf|epub)$)/i,"");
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

// Also recognize an isolated typo as a question, never an identity.
function nearSpelling(a:string,b:string) {
  if (a.length<9 || b.length<9 || Math.abs(a.length-b.length)>1) return false;
  let i=0;
  while (i<a.length && a[i]===b[i]) i++;
  if (i===b.length || i===a.length) return false;
  if (a.length!==b.length) return a.length>b.length ? a.slice(i+1)===b.slice(i) : a.slice(i)===b.slice(i+1);
  return a.slice(i+1)===b.slice(i+1) ||
    (a[i]===b[i+1] && a[i+1]===b[i] && a.slice(i+2)===b.slice(i+2));
}

// Ask only about one shortened spelling shared by the whole release. The
// reader retains every part number. No model can supply or rewrite a path.
export function question(input:FileInput, result:FileReading): Alias | undefined {
  const [group] = input.catalog.groups;
  if (!input.listing || input.catalog.groups.length!==1 || group.subjects.length!==1 ||
      group.ambiguousNames?.length || result.bundles.length || result.conflicts.length ||
      result.unresolved.length!==input.files.length || result.unresolved.some(r=>r.reason!=="unknown-title")) return;
  const spans: Span[]=[];
  const order = input.files.length>1 ? sequenceFiles(input.files) : undefined;
  if (order==="inconsistent-parts") return;
  let spelling:string | undefined;
  for (const file of input.files) {
    const base=file.path.split(/[\\/]/).pop()!;
    const name=/^([a-z]{4,72}?)(?:[-_]64kb)?(?:[ -]?part[ -]?\d{1,3})?(?:_librivox)?\.(?:m4[ab]|mp3|epub|pdf)$/i.exec(order?.get(file.index) ?? base)?.[1];
    if (!name || !base.startsWith(name) || (spelling && name!==spelling)) return;
    spelling=name;
    const start=file.path.length-base.length;
    spans.push({text:{in:"path",index:file.index},start,end:start+name.length});
  }
  if (!spelling) return;
  const alias=words(spelling);
  const related=group.names.some(title=>{
    const text=normalize(title);
    if (/\d|\b(?:ii|iii|iv|vol|volume|part|edition|version|abridged|revised|sequel|prequel|first|second|third|guide|summary|workbook|companion|retelling)\b/.test(text)) return false;
    const compact=text.replace(/^(?:the|an|a) /,"").replaceAll(" ","");
    if (nearSpelling(alias,compact)) return true;
    // A shared word or franchise is never a question. Even a confident
    // model cannot turn "Dune" into "Dune Messiah" or "Children of Dune".
    const main=normalize(title.split(/[:;]/,1)[0]);
    const anchors=main.split(" ").filter(t=>!/^(?:a|an|and|in|on|the|to|of|for|from|with)$/.test(t));
    const first=anchors[0],last=anchors.at(-1);
    if (!first || !last || first===last || alias.length<7 || alias.length>=compact.length ||
        !alias.startsWith(first) || !alias.endsWith(last) || alias.length<first.length+last.length) return false;
    let position=0;
    for (const letter of compact) if (letter===alias[position]) position++;
    return position===alias.length;
  });
  return related ? {kind:"alias",group:group.id,words:[spans[0],...spans.slice(1)]} : undefined;
}
