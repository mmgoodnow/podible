import type { Alias, Catalog, TextRef } from "../engine/values/evidence";
import { hasName, words } from "../engine/values/reading";
import { partLabel, partNumber } from "./book-parts";

export const languages = [
  ["english","en"], ["eng","en"], ["spanish","es"], ["french","fr"], ["german","de"],
  ["italian","it"], ["portuguese","pt"], ["japanese","ja"], ["dutch","nl"],
] as const;

export function authorNames(author: string) {
  const name = words(author);
  const tokens = name.split(" ");
  if (tokens.length === 1) return [name];
  const family = tokens.pop()!, given = tokens.join(" ");
  // Compact only adjacent initials already present in the catalog credit.
  const compact = given.replace(/(?<!\S)\p{L}(?: \p{L})+(?!\S)/gu, run => run.replaceAll(" ", ""));
  return [...new Set([given, compact])].flatMap(first => [first + " " + family, family + " " + first]);
}

const article = /^(?:the|a|an)$/;
const version = /\s*\(version\s+(\d+)\)\s*$/i;
// Normalize only explicitly labeled ordinals within the catalog title.
// A free-standing Roman numeral can be a word or an author initial.
function titleTokens(tokens: string[]) {
  return tokens.map((word, i) => {
    if (/^(?:vol|volume|part)$/.test(tokens[i-1]) && /^[ivxlcdm]+$/.test(word)) {
      const n = partNumber(word);
      if (Number.isSafeInteger(n)) return String(n);
    }
    return word;
  });
}
type Title = { name: string; before: string; after: string };

// A series can repeat the work name, e.g. "[Orchard 01] - Orchard".
// Retain the prefix so that titleBoundary can still check the writing credit.
const markedSeries = /(?:^|\s+[-–—]\s+)(?:\[[\p{L}\p{M} '\u2019,]{1,72}\s+(?:book\s+|#)?\d{1,3}\]|[\p{L}\p{M} '\u2019,]{1,72}\s+(?:book|series|saga|trilogy)\s+\d{1,3})(?:\s+[-–—]\s*|\.{2}\s*)/iu;

// Locate the longest catalog name and preserve the untouched text on both
// sides. The reader needs the original punctuation to tell 1-3 from 1.3.
// A catalog can file "The Orchard" under "Orchard" or "Orchard, The".
export function matchBookTitle(text: string, names: readonly string[], authors: readonly string[]): Title | undefined {
  const tokens = [...text.matchAll(/[\p{L}\p{M}\p{N}]+(?:['’]s\b)?|&/giu)];
  const normalized = titleTokens(tokens.map(t => t[0] === "&" ? "and" : words(t[0].replace(/['’]s\b/gi, "s"))));
  const mark = markedSeries.exec(text);
  const titleStart = mark ? mark.index + mark[0].length : 0;
  let result: Title | undefined, longest = 0, exact = 0;
  for (const name of names) {
    const wanted = version.exec(name)?.[1];
    const phrase = words(name.replace(version, "").replaceAll("&", " and ").replace(/['’]s\b/gi,"s"));
    if (!phrase) continue;
    const sequence = titleTokens(phrase.split(" "));
    const leading = sequence.length > 1 && article.test(sequence[0]) ? sequence.shift() : undefined;
    const start = normalized.findIndex((_, i) => sequence.every((word, j) => normalized[i+j] === word) &&
      (!mark || tokens[i]!.index! < mark.index || tokens[i+sequence.length-1]!.index! >= titleStart));
    if (start === -1) continue;
    const last = tokens[start + sequence.length - 1]!;
    let before = text.slice(0,tokens[start]!.index), after = text.slice(last.index! + last[0].length);
    const prefix = /(?:^|[^\p{L}\p{N}])(the|a|an)(?:[\s._]+|-)$/iu.exec(before);
    const inverted = /^,\s*(the|a|an)\b/i.exec(after);
    const printed = (prefix?.[1] ?? inverted?.[1])?.toLowerCase();
    if (printed && leading && printed !== leading) continue;
    if (printed !== leading && sequence.join("").length < 5 &&
        !authors.some(author => authorNames(author).some(alias => hasName(text, alias)))) continue;
    if (prefix) before = before.slice(0,prefix.index);
    else if (inverted) after = after.slice(inverted[0].length);
    const observed = /\bversion\s+(\d+)\b/i.exec(words(before + " " + after))?.[1];
    if (wanted && observed && wanted !== observed) continue;
    // Two different works may share an abbreviated spelling. A tie
    // without the distinguishing article or version is unresolved.
    const qualifiers = Number(printed === leading) + Number(wanted === observed);
    if (sequence.length < longest || (sequence.length === longest && qualifiers < exact)) continue;
    const tied = sequence.length === longest && qualifiers === exact;
    result = tied && result?.name !== name ? undefined : { name, before, after };
    longest = sequence.length;
    exact = qualifiers;
  }
  return result;
}

// Remove only recognized release information. A tag at one end of the text
// cannot hide a longer title or an unexpected credit at the other end.
function titleRemainder(text: string) {
  const stripped = text.replace(/\[B0[A-Z0-9]{8}\]/gi, " ").replace(/[\[(][^\]()\[]*(?:\bbook\s*|#)\d+[^\]()\[]*[\])]/gi, " ")
    .replace(/[._]/g, " ").replace(partLabel, " ");
  return words(stripped)
    .replace(/\b(?:\d+\s*kb(?:ps)?|librivox|(?:19|20)\d{2}|audio ?book|e ?book|m4[ab]|mp3|mp4|pdf|epub|azw3?|mobi|djvu|aac|audible|retail)\b/g, " ")
    .replace(/\b(?:unabridged|abridged|graphic ?audio|ga|full cast(?: production)?|dramati[sz]ed|complete|\d+ of \d+)\b/g, " ")
    .replace(/\b(?:version \d+|updated version|special edition|edition \d+|\d+(?:st|nd|rd|th) edition|revised|expanded|illustrated|annotated|adaptation|retelling|translation|remastered)\b/g, " ")
    .split(" ").filter(word => word && !languages.some(([label]) => word === label)).join(" ");
}

// A descriptive subtitle is admissible with an explicit delimiter and the
// expected writing credit. A bare colon cannot license a sequel or a guide.
export function descriptiveSubtitle(label: string, names: string[]) {
  const printed = /[:꞉]\s*([^:꞉]{3,180}?)\s+by\s+(.+)$/i.exec(label);
  if (!printed || !names.some(name => (words(printed[2])+" ").startsWith(name+" "))) return;
  const subtitle = words(printed[1]);
  if (/\b(?:book|part|vol|volume|edition|sequel|prequel|guide|summary|companion|analysis|workbook|collection|omnibus|series|trilogy|by)\b|\d/i.test(subtitle)) return;
  if (/^(?:(?:a|an|the) (?:\w+ )?(?:history|biography|memoir|true story)\b|how \S+ \S+ \S+|essays \S+ \S+|life (?:in|on|at|with) \S+ \S+|(?:a|an) \w+ (?:account|portrait|journey|exploration) (?:of|through|into) )/.test(subtitle))
    return subtitle;
}

// A title can be a prefix of a different work, including another work by the
// same author. Check the words immediately on both sides of the title.
export function titleBoundary(before: string, after: string, author: string, release?: string, title?: string) {
  const names = authorNames(author);
  const mark = markedSeries.exec(before);
  if (mark && /\b(?:by|author|narrator)\b/i.test(mark[0])) return false;
  if (release && title) {
    // The release must independently identify this work and author. A
    // numbered part is still parsed from the original, unmodified filename.
    const claim = words(release.split("[", 1)[0]).replace(/ \d+ of \d+ by /, " by ");
    if (names.some(writer => claim === words(title) + " by " + writer)) {
      if (mark && mark.index + mark[0].length === before.length) before = before.slice(0,mark.index);
      // A zero-padded, delimited series position is common on files that
      // omit the writer. Require the full independent credit above.
      if (/^[\p{L}\p{M} '\u2019]{2,70}\s+0\d{1,2}\s+[-–—]\s*$/iu.test(before) &&
          !/\b(?:by|narrator|author|part|volume|vol|edition)\b/i.test(before)) before="";
      after=after.replace(/^\s+[\p{L}\p{M} '\u2019]{1,60}\s+(?:chronicles|trilogy|saga|series),\s*book\s+\d{1,3}\b/iu,
        label=>/\b(?:by|author|sequel|returns|retelling|summary|guide|companion|edition|part)\b/i.test(label)?label:" ");
      // A series position is separate from a work only after a delimiter.
      // "Dune Messiah, Book 2" must never collapse to "Dune".
      after = after.replace(/^\s*[-–—:]\s*([\p{L}\p{M} '\u2019]{1,72}),\s*book\s+\d{1,3}\b/iu,
        (label,series:string)=>/\b(?:by|author|sequel|retelling|summary|guide|companion|edition|part)\b/i.test(series)?label:" ");
    }
  }
  // Accept a delimited series position next to an independent credit.
  const series = /(?:^|\s+[-–—]\s+)\[?[\p{L}\p{M}][\p{L}\p{M} '\u2019,]{0,70}\s+(?:book\s+|#)?\d{1,3}\]?\s+[-–—]\s*$/iu;
  const prefix = titleRemainder(before.replace(series, ""));
  if (prefix && !names.includes(prefix.replace(/^(?:by|written by|author) /, ""))) return false;

  const rest = after.replace(/^\s*[:_–—-]?\s*a novel\b/i, " ")
    .replace(/^\s*[-–—:]?\s*[\p{L}\p{M} '\u2019]{1,72} (?:series|saga|trilogy),\s*book\s+\d{1,3}\b/iu, " ")
    .replace(/^\s*book (?:one|two|three|four|five|six|seven|eight|nine|ten|i{1,3}|iv|vi{0,3}|ix|x|\d+) of (?:the )?[\p{L}\p{M} ']{1,72} (?:series|saga|trilogy)\b/iu, " ");
  let suffix = titleRemainder(rest);
  if (suffix) {
    // A flattened filename often omits the colon and the writing credit.
    // It must still repeat the exact subtitle from the credited release.
    const subtitle = release || /^\s*[:꞉]/.test(rest) ? descriptiveSubtitle(release ?? rest, names) : undefined;
    if (subtitle && (suffix+" ").startsWith(subtitle+" ")) suffix = suffix.slice(subtitle.length).trim();
  }
  const writing = suffix.replace(/^(?:by|written by|author) /, "");
  const credited = names.some(name => {
    if (!(writing+" ").startsWith(name+" ")) return false;
    const tail = writing.slice(name.length).trim();
    return !/^(?:\d+|by|author|written by)\b/.test(tail);
  });
  if (!prefix && !credited && series.test(before) && titleRemainder(before)) return false;
  if (!suffix || /^(?:narrated by|read by|narrator|translated by|adapted by)\b/.test(suffix)) return true;
  return credited;
}

type BookLabel = Alias & {role:"subtitle" | "series"};

// The question must be a specific, delimited phrase next to an exact work
// name. The rest of the release has to pass the ordinary reader on its own.
export function qualification(catalog:Catalog, text:string, ref:TextRef, release?:string):BookLabel|undefined {
  const [group]=catalog.groups;
  const writers=catalog.subjects[0].properties.filter(([key])=>key==="author");
  if (catalog.groups.length!==1 || group.ambiguousNames?.length || group.subjects.length!==1 ||
      catalog.subjects.length!==1 || writers.length!==1) return;
  const names=authorNames(writers[0][1]);
  const base=ref.in==="path" ? text.split(/[\\/]/).pop()! : text;
  const match=matchBookTitle(base,group.names,[writers[0][1]]);
  if (!match || match.before.trim() || words(base.slice(0,base.length-match.after.length))!==words(group.names[0])) return;
  const tail=match.after;
  const series=/^(\s+)([\p{L}\p{M} ’'-]{3,80}?),\s*book\s+\d{1,3}\b/iu.exec(tail);
  const subtitle=/^(\s*[:꞉]\s*)([\p{L}\p{M} ’'-]{3,80}?)(?=\s+by\s+|\s+[-–—]\s+|\.(?:epub|pdf|m4b|mp3)$)/iu.exec(tail);
  const phrase=series ?? subtitle;
  if (!phrase) return;
  const extra=words(phrase[2]);
  if (extra.split(" ").length<2 || (!series && !/\S+ (?:of|from|for|at|in|to|the|on|with|and|across|through|behind) \S+/.test(extra)) ||
      /\b(?:ii|iii|iv|v|vi|book|edition|version|part|vol|volume|author|by|returns|sequel|prequel|summary|guide|companion|workbook|analysis|collection|adaptation|retelling|translation|omnibus|abridged|unabridged|narrated|dramati[sz]ed|revised|illustrated|expanded|annotated|remastered)\b/.test(extra) ||
      languages.some(([lang])=>hasName(extra,lang))) return;
  const rest=tail.slice(phrase[0].length);
  if (ref.in==="listing") {
    if (!names.some(name=>words(rest.split("[",1)[0])==="by "+name)) return;
  } else {
    if (!release || !names.some(name=>words(release.split("[",1)[0])===words(match.name)+" by "+name)) return;
    const credit=words(rest.replace(/\.(?:epub|pdf|m4b|mp3)$/i,"")).replace(/^by /,"");
    if (credit && !names.includes(credit)) return;
  }
  const start=text.length-tail.length+phrase[1].length;
  return {kind:"alias",role:series?"series":"subtitle",group:group.id,words:[{text:ref,start,end:start+phrase[2].length}]};
}

// Keep spans, file names, part labels and credits intact. Only the title
// boundary check can use the answer to exempt the proposed qualifier.
export function qualifiedTail(after:string, length:number, alias?:Alias) {
  if (!alias?.role) return after;
  const {start,end}=alias.words[0];
  const offset=length-after.length;
  if (start<offset || end>length) return after;
  const suffix=after.slice(end-offset);
  return after.slice(0,start-offset)+(alias.role==="series"?suffix.replace(/^,\s*book\s+\d{1,3}\b/i,""):suffix);
}
