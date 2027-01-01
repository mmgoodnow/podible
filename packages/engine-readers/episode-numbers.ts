import { anotherNumber, technicalNumber, unitSuffix } from "./episode-coordinates";

type EpisodeNumber = { digits: string; start: number; end: number };

const explicit = /(?:^|[^\p{L}\p{N}])(?:e(?:p(?:isode)?)?|#)[ ._+#:-]*$/iu;
const afterDash = /(?:^|[\s._])\p{Pd}[\s._]*$/u;
const afterTitle = /^(?:[\s._~!?'’★【\[\])】\p{Pd}]|\((?:19|20)\d\d\)|HD[ ._]REMASTER\])*\(?$/iu;
const leading = /^(?:[\s._-]|\[[^\]]+\]|【[^】]+】)*$/u;
const year = /^(?:19|20)\d\d$/;

// The caller has masked the catalog title in place. Keep the exact UTF-16
// span of the printed number so catalog resolution can cite the source.
export function episodeNumber(name: string, titleEnd: number | undefined): EpisodeNumber | undefined {
  let result: EpisodeNumber | undefined;
  for (const token of name.matchAll(/\d+/g)) {
    const digits = token[0], start = token.index, end = start + digits.length;
    if (digits.length > 4) continue;
    const prefix = name.slice(0, start);
    const suffix = name.slice(end);
    const japanese = /第\s*$/.test(prefix) && /^\s*[話话集]/.test(suffix);
    const marked = japanese || explicit.test(prefix);
    if (!marked) {
      const adjacent = titleEnd !== undefined && start >= titleEnd && afterTitle.test(name.slice(titleEnd, start));
      if (!adjacent && !afterDash.test(prefix) && !leading.test(prefix)) continue;
      if (technicalNumber.test(digits) || year.test(digits)) continue;
    }
    const tail = japanese ? suffix.replace(/^\s*[話话集]/, "") : suffix.replace(/^v\d+(?:\.\d+)?/i, "");
    if (!japanese && /^[\p{L}\p{N}]/u.test(tail)) continue;
    if (anotherNumber(tail) || /\d\.$/.test(prefix) || /\d{4}[\s._-]+$/.test(prefix)) return;
    if (unitSuffix.test(tail)) continue;
    if (result && Number(result.digits) !== Number(digits)) return;
    result ??= { digits, start, end };
  }
  return result;
}
