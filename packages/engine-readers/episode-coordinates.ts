// All offsets refer to the basename with the title masked in place. The
// reader needs the original UTF-16 span as evidence, even for translated labels.
type Coordinate = { season: number; first: number; last: number; range: boolean; start: number; end: number };

export const technicalNumber = /^(?:26[456]|360|480|540|576|720|1080|1280|1440|2160|3840|4320)$/;
export const unitSuffix = /^(?:\.\d+)?[ ._-]*(?:bits?|fps|kbps|mbps|[kmg]i?b|khz|hz|ch|channels?|episodes?|eps|files?|seasons?|dis[ck]s?|parts?|[x×*]\s*\d+)(?![\p{L}\p{N}])/iu;
const pack = /(?:^|[ ._[(\-])(?:complete|pack|batch|collection)(?![\p{L}\p{N}])/iu;

export function anotherNumber(tail: string): boolean {
  // Reject ranges, lists and fractional numbers without mistaking a second
  // token such as "-1080p" for the other end of a range.
  if (/^\.\d+(?![\p{L}\p{N}])/u.test(tail)) return true;
  const separator = /^[\s._~+#:,&/()\[\]【】\p{Pd}]+(?:(?:and|to)[ ._-]+)?/iu.exec(tail);
  if (!separator) return false;
  const rest = tail.slice(separator[0].length);
  const match = /^(?:e(?:p(?:isode)?)?[ ._-]*)?(\d+)(?:v\d+)?(?:[話话集]|(?![\p{L}\p{N}]))/iu.exec(rest);
  return !!match && match[1]!.length <= 4 && !technicalNumber.test(match[1]!) && !unitSuffix.test(rest.slice(match[0].length));
}

function easternNumber(raw: string) {
  if (/^\d+$/.test(raw)) return Number(raw);
  const digit = (c: string) => "〇一二三四五六七八九".indexOf(c);
  const [tens, units] = raw.split("十");
  return units === undefined ? digit(tens) : (tens ? digit(tens) : 1) * 10 + (units ? digit(units) : 0);
}

// A number like 102 could just as easily be an absolute episode number.
// Require a conventional release suffix or a second, matching episode label.
function compact(name: string): Coordinate | undefined {
  const m = /^[\s._(-]*(?:(?:19|20)\d\d[ ._]+)?\[?(\d{3,4})(?=[\s._)\]-]|$)/.exec(name);
  if (!m || technicalNumber.test(m[1]) || Number(m[1]) < 100 || /^[12]\d{3}$/.test(m[1])) return;
  if (pack.test(name) || /(?<![\p{L}\p{N}])s(?:eason)?[ ._-]*\d/iu.test(name)) return;
  const end = m[0].length, tail = name.slice(end);
  const first = Number(m[1]) % 100;
  const repeated = /^\s*\((\d{1,2})\)/.exec(tail);
  const release = /(?:^|[ ._[\]-])(?:[0-9]{3,4}[pi]|[hp]dtv|web(?:[ ._-]?dl|rip)?|bluray|[xh]26[45]|mkv|avi|mp4)(?![\p{L}\p{N}])/iu;
  if (repeated) {
    if (Number(repeated[1]) !== first) return;
  } else {
    if (m[0].includes("-") || !release.test(tail) || anotherNumber(tail)) return;
    if (unitSuffix.test(tail) && !/^[ ._-]+x26[45]\b/i.test(tail)) return;
  }
  return { season: Math.floor(Number(m[1]) / 100), first, last: first, range: false, start: end - m[1].length, end };
}

export function coordinatesIn(name: string, allowCompact: boolean): readonly Coordinate[] {
  const found: Coordinate[] = [];
  function add(m: RegExpExecArray, season: number, first: number, last = first, range = false) {
    const start = m.index, end = start + m[0].length;
    if (found.some(c => c.start < end && start < c.end)) return;
    found.push({ season, first, last, range, start, end });
  }

  // E02E04 lists two endpoints. Only an explicit -E04 includes episode 3.
  for (const m of name.matchAll(/(?<![\p{L}\p{N}])s(\d{1,4})[ ._-]*(?:xe?|e(?:p(?:isode)?)?)[ ._-]*(\d{1,4})(?:(-?)e(\d{1,4}))?(?=v\d+\b|[^\p{L}\p{N}]|$)/giu))
    add(m, +m[1], +m[2], Number(m[4] ?? m[2]), m[3] === "-");

  // Avoid resolutions and hex-like release groups such as [0x539].
  for (const m of name.matchAll(/(?<![\p{L}\p{N}])(\d{1,2}|(?:19|20)\d{2})\s*[x×]\s*(\d{1,2})(?=v\d+\b|[^\p{L}\p{N}]|$)/giu)) {
    if (m[1] === "0" || (m[1] === "4" && m[2] === "3") || (/^(?:16|21)$/.test(m[1]) && m[2] === "9")) continue;
    add(m, +m[1], +m[2]);
  }

  // Keep an explicit episode marker in preference to any intervening
  // absolute number, e.g. "Season 2 105 E05".
  for (const m of name.matchAll(/(?<![\p{L}\p{N}])(?:season|saison|staffel|stagione|s)[ ._-]*(\d{1,4})(?:[ ._-]+(?:\((?:19|20)\d{2}\)|\d{3,4}p)){0,2}(?:[ ._-]+(\d{3,4}))?[ ._(-]+(?:[eé]p(?:isod(?:e|io))?|folge|e)[ ._-]*(\d{1,4})(?=v\d+\b|[^\p{L}\p{N}]|$)/giu)) {
    if (m[2] && (!allowCompact || (Math.floor(+m[2] / 100) === +m[1] && +m[2] % 100 !== +m[3]))) continue;
    add(m, +m[1], +m[3]);
  }

  for (const m of name.matchAll(/(?<![\p{L}\p{N}])(\d{1,2})[ ._-]*sezon[ ._-]*(\d{1,3})[ ._-]*b[oö]l[uü]m(?!\p{L})/giu))
    add(m, +m[1], +m[2]);
  for (const m of name.matchAll(/(?:シーズン|第)(\d{1,3}|[一二三四五六七八九]?十[一二三四五六七八九]?|[一二三四五六七八九])季?[ ._-]*第(\d{1,4}|[一二三四五六七八九]?十[一二三四五六七八九]?|[一二三四五六七八九])[話话集]/gu))
    add(m, easternNumber(m[1]), easternNumber(m[2]));
  for (const m of name.matchAll(/(?<![\p{L}\p{N}])tem(?:p(?:orada)?)?[ ._-]*(\d{1,2})(?:[\s._[\]-]+(?:\d{3,4}p|hdtv|x26[45]|web|bluray)){0,5}[\s._[\]-]+cap(?:[ií]tulo)?[ ._-]*(\d{1,4})(?![\p{L}\p{N}])/giu)) {
    const n = +m[2];
    if (m[2].length <= 2 || (allowCompact && Math.floor(n / 100) === +m[1])) add(m, +m[1], n % 100);
  }

  // A spaced "S2 - 01" cannot be an ascending season range. Leave
  // ambiguous abbreviated forms such as S01-02 for the caller to reject.
  for (const m of name.matchAll(/(?<![\p{L}\p{N}])s(\d{1,2})\s+-\s+(\d{2})(?![\p{L}\p{N}])/giu))
    if (+m[2] < +m[1] && !pack.test(name) && !anotherNumber(name.slice(m.index + m[0].length))) add(m, +m[1], +m[2]);

  for (const m of name.matchAll(/(?<![\p{L}\p{N}])(?:season[ ._-]*(\d{1,4})(?:of\d+)?|(\d{1,3})(?:st|nd|rd|th)[ ._-]+season)[ ._]+(?:-[ ._]+)?(e(?:p(?:isode)?)?[ ._-]*)?(\d{1,3})(?:of\d+)?(?=v\d+\b|[^\p{L}\p{N}]|$)/giu)) {
    const season = Number(m[1] ?? m[2]), n = +m[4];
    const tail = name.slice(m.index + m[0].length);
    if (!m[3] && (technicalNumber.test(m[4]) || unitSuffix.test(tail) || pack.test(name))) continue;
    if (anotherNumber(tail)) continue;
    if (!m[3] && !allowCompact && n >= 100) continue;
    const combined = !m[3] && n >= 100 && Math.floor(n / 100) === season;
    add(m, season, combined ? n % 100 : n);
  }

  if (allowCompact && !found.length) {
    const label = compact(name);
    if (label) found.push(label);
  }
  return found.sort((a, b) => a.start - b.start);
}
