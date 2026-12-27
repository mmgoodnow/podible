// Index the page once. Keep every ambiguous association. An alias is a
// candidate for reading, never a verdict that an item is wanted or available.
export function titleTerms(text: string) {
  return text.normalize("NFKD").replace(/\p{M}/gu,"").toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [];
}

export function indexTitles(rows: readonly {id:string; title:string}[]) {
  const index=new Map<string, {id:string; text:string}[]>();
  for (const {id,title} of rows) {
    const terms=titleTerms(title);
    const entry={id,text:" "+terms.join(" ")+" "};
    for (const term of new Set(terms)) {
      const set=index.get(term) ?? [];
      set.push(entry);
      index.set(term,set);
    }
  }
  return (names: readonly string[]) => {
    const related=new Set<string>();
    for (const name of names) {
      const terms=titleTerms(name);
      if (!terms.length) continue;
      const candidates=terms.map(t=>index.get(t) ?? []).sort((a,b)=>a.length-b.length)[0]!;
      for (const {id,text} of candidates)
        if (text.includes(" "+terms.join(" ")+" ")) related.add(id);
    }
    return [...related];
  };
}
