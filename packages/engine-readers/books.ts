import type { Alias, ListingReading, Citation, FileInput, Field, Term, Terms, FileReading, Member } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { hasName, identityFields, profile, reader, titles, words } from "../engine/values/reading";
import { authorNames, descriptiveSubtitle, languages, matchBookTitle, qualification, qualifiedTail, titleBoundary } from "./book-titles";
import { ebookLabel, expandStem, question } from "./book-filenames";
import { directoryTracks, parts, preview, sequenceFiles } from "./book-parts";

// Work names can contain words like "English" or "Abridged". Only the
// remaining release text can attest to the properties of this particular copy.
function credits(text: string, names: readonly string[], audio: boolean, multipart: boolean): Term[] {
  let rest = " " + words(text) + " ";
  for (const name of [...names].sort((a,b) => b.length-a.length)) rest = rest.replace(" " + words(name) + " ", " ");
  const found: Term[] = [];
  for (const [label, code] of languages) if (hasName(rest, label)) found.push(["language", code]);
  for (const [, number] of rest.matchAll(/\bedition (\d+)\b/g)) found.push(["edition", number!]);
  for (const [, number] of rest.matchAll(/\b(\d+)(?:st|nd|rd|th) edition\b/g)) found.push(["edition", number!]);
  for (const label of ["updated version", "special edition", "revised", "expanded", "illustrated", "annotated", "adaptation", "retelling", "translation", "remastered"])
    if (hasName(rest, label)) found.push(["variant", label]);
  for (const [, role, name] of rest.matchAll(/\b(narrated by|read by|narrator|translated by|adapted by) (.+?)(?= (?:(?:19|20)\d{2}|parts?|pts?|vol(?:ume)?s?|narrated by|read by|narrator|translated by|adapted by|edition|m4b|mp3|m4a|mp4|epub|pdf|abridged|unabridged|graphic ?audio|dramati[sz]ed)\b| $)/g)) {
    const field = role === "translated by" ? "translator" : role === "adapted by" ? "adapter" : "narrator";
    if ((audio || field !== "narrator") && !/^(?:unknown|unspecified|various|n a|tbd)$/.test(name!)) found.push([field,name!]);
  }
  if (audio) {
    for (const label of ["abridged", "unabridged"]) if (hasName(rest, label)) found.push(["abridgement", label]);
    if (["graphicaudio","graphic audio","dramatized","dramatised"].some(label => hasName(rest,label)) ||
      (multipart && hasName(rest,"ga")))
      found.push(["performance","dramatized"]);
    else if (found.some(([key]) => key === "narrator")) found.push(["performance","narrated"]);
  }
  return found;
}

// Chapters are local to this release. Keep each original file once in
// reading order. A chapter cannot substitute for another release's Part 2.
function bindChapters(reading: FileReading, order: ReadonlyMap<number, string>, sections?: ReadonlyMap<number,number>): FileReading {
  const rows = reading.bundles;
  const first = rows[0];
  const members = new Map<number,Member>();
  if (!first) return reading;
  const cites = [...first.cites, ...rows.slice(1).flatMap(r => r.cites)] as const;
  const [index, ...others] = order.keys();
  if (index === undefined) return reading;
  const conflict = (): FileReading => ({
    ...reading, bundles: [], conflicts: [...reading.conflicts, { reason: "inconsistent-parts", indices: [index, ...others], cites }],
  });
  if (rows.length !== order.size) return conflict();
  const signature = (row: typeof first) => JSON.stringify([row.item, row.edition, row.quality, row.observed]);
  const expected = signature(first);
  for (const row of rows) {
    if (row.coverage.kind !== "parts" || row.coverage.parts.length !== 1 || signature(row) !== expected) return conflict();
    const member = row.coverage.parts[0].content[0];
    if (!order.has(member.index) || members.has(member.index)) return conflict();
    members.set(member.index, member);
  }
  if (sections?.size) {
    const grouped = new Map<number, [Member,...Member[]]>();
    for (const [id, position] of sections) {
      const group = grouped.get(position);
      if (group) group.push(members.get(id)!);
      else grouped.set(position,[members.get(id)!]);
    }
    if (first.coverage.kind !== "parts") return conflict();
    const coverage = first.coverage;
    return {...reading, bundles:[...grouped].map(([position,content])=>({
      ...first, id:JSON.stringify([first.item,position]), cites,
      coverage:{...coverage, parts:[{position,content}]},
    }))};
  }
  return { ...reading, bundles: [{ ...first, cites,
    coverage: { kind: "whole", content: [members.get(index)!, ...others.map(i => members.get(i)!)] } }] };
}

// A page-dependent rendition identifies a specific presentation. The same
// illustrated edition in two containers does not establish the same layout.
function pageLayout(text:string, terms:Terms) {
  const markers = ["illustrated", "illustrations", "fixed layout", "layout dependent", "facsimile", "scanned",
    "cookbook", "cook book", "graphic novel", "comic", "comics", "manga", "art book", "picture book"];
  return markers.some(label=>hasName(text,label)) || terms.some(([key,value])=>
    key==="layout" && !["reflowable","prose"].includes(words(value)));
}

function books(format: "audiobook" | "ebook", containers: [string, ...string[]]): Registration {
  // A listing can advertise more formats than the publisher can open.
  // Keep that evidence for the profile. Never admit such a file for playback.
  const labels = format==="ebook" ? [...containers,"azw3","azw","mobi","djvu"] : containers;
  const preference = profile("container", containers.slice(0, 2));
  if (format==="ebook") preference.require = [containers.map(value=>["container",value])];
  const fields: Field[] = [
    ...identityFields("author", "spoken", "translator", "adapter", "translation", "adaptation", "variant"),
    ...(format === "ebook" ? identityFields("layoutFormat") : []),
    ...identityFields("language", "edition", ...(format === "audiobook" ? ["narrator", "performance", "abridgement"] : []))
      .map(field => ({ ...field, use: ["identity", "join"] as const })),
    { key: "container", values: [ [containers[0]], ...labels.slice(1).map(v => [v] as const) ],
      evidence: "either", use: ["quality", "join"] },
  ];
  const interpret = (sequence?: ReturnType<typeof sequenceFiles>, root?: string, qualifier?: Alias) => reader(format, fields, (catalog, source) => {
    if (sequence === "inconsistent-parts") return sequence;
    // A listing can use a slash between tags such as [English / MP3].
    // Directory semantics apply only to a member of a release.
    const basename = source.file ? source.text.split(/[\\/]/).pop()! : source.text;
    const names = [...new Set([...catalog.groups.flatMap(g => g.names), ...catalog.subjects.flatMap(s => s.titles)])];
    // Alternative spacing of the same spelling on one work is one match.
    // Keep both spellings for ordinary title matching and for distinct works.
    const spellings = source.file && catalog.groups.length===1 && catalog.subjects.length===1 && names.length>1
      ? [...new Map([...names].reverse().map(n=>[words(n).replaceAll(" ",""),n])).values()] : names;
    const writers = [...new Set(catalog.subjects.flatMap(s => s.properties.filter(([k]) => k === "author").map(([,v]) => v)))];
    const chapter = source.file && sequence?.get(source.file.index);
    const filename = source.file ? expandStem(chapter ?? basename, spellings, writers, source.release?.title) : basename;
    if (preview(filename)) return "extra-or-archive";
    const label = format==="ebook" && source.file ? ebookLabel(filename) : filename;
    const title = matchBookTitle(label, names, writers);
    const part = format === "audiobook" ? parts(title ? title.before + " " + title.after : filename) : undefined;
    if (typeof part === "string") return part;
    const folder = root ?? source.text.slice(0, source.text.length - basename.length);
    if (format === "audiobook" && folder && (!part || chapter) && parts(folder)) return "missing-evidence";
    // A pack may supply the work for simply numbered members. A different
    // named work in that folder cannot inherit the pack's identity.
    const numbered = /^(?:parts?|pts?|vol(?:ume)?s?)\b|^\d+\s+of\s+\d+/i.test(filename);
    const generic = format==="ebook" && /^(?:e?book|text)\.(?:epub|pdf)$/i.test(filename) &&
      !source.release?.files.some(f=>f.index!==source.file!.index && /\.(?:epub|pdf)$/i.test(f.path));
    const context = title ?? ((part && numbered) || generic ? matchBookTitle(folder, names, writers) : undefined);
    if (!context) return "unknown-title";
    const matches = titles(catalog, context.name);
    const authors = catalog.subjects.filter(s => matches.some(m => m.subject === s.id))
      .flatMap(s => s.properties.filter(([key]) => key === "author"));
    if (authors.length && !authors.some(([, name]) => titleBoundary(context.before, qualifiedTail(context.after,source.text.length,qualifier), name, source.release?.title, context.name)))
      return "missing-evidence";
    const advertised = source.file ? [] : labels.filter(ext => hasName(context.before+" "+context.after, ext));
    const container = source.file ? filename.split(".").pop()!.toLowerCase()
      : advertised.length === 1 ? advertised[0] : undefined;
    if (source.file && container && !containers.includes(container)) return "wrong-identity";
    if (source.terms.some(([key, value]) => fields.some(f => f.key === key && f.use.includes("identity")) &&
        /^(?:unknown|unspecified|n a|tbd)$/.test(words(value)))) return "missing-evidence";
    // A mixed listing describes alternatives, not a promise that the
    // selected file will be in every advertised container.
    const inferred: Term[] = container ? [["container", container]] :
      advertised.some(value=>containers.includes(value)) ? [] : advertised.map(value=>["container",value]);
    if (format === "ebook" && container && pageLayout(source.text,source.terms))
      inferred.push(["layoutFormat",container]);
    const text = part || generic ? source.text : filename;
    for (const [k, v] of catalog.subjects.flatMap(s => s.properties)) {
      if (k === "author" ? authorNames(v).some(name => hasName(text, name)) :
        (k === "performance" || k === "narrator") && hasName(text, v)) inferred.push([k, v]);
    }
    for (const [key,value] of credits(text, names, format === "audiobook", !!part)) {
      if (!inferred.some(([k,v]) => k === key && words(v) === words(value))) inferred.push([key,value]);
    }
    // A release can corroborate a series prefix or a shortened filename.
    // Keep that evidence alongside the original member path.
    const release = source.release?.title;
    const cites: Citation[] = source.file && release
      ? [{ kind:"text", span:{ text:{in:"release"}, start:0, end:release.length } }] : [];
    return { matches, inferred, part, cites };
  }, ["performance", "narrator"]);
  const ordinary = interpret();
  function read(input: FileInput, qualifier?:Alias): FileReading {
    if (format === "audiobook" && input.files.length > 1) {
      const names=input.catalog.groups.flatMap(g=>g.names);
      const authors=input.catalog.subjects.flatMap(s=>s.properties.filter(([k])=>k==="author").map(([,v])=>v));
      const title=matchBookTitle(input.title,names,authors);
      const writers=authors.length===1?authorNames(authors[0]):[];
      const subtitle=title && descriptiveSubtitle(title.after,writers);
      const tracks = directoryTracks(input.files,{
        normalize:words, subtitle,
        credited(root){
          if (!title || !writers.length || input.catalog.groups.length!==1 || input.catalog.subjects.length!==1) return false;
          const work=words(title.name);
          const printed=words(input.title.split("[",1)[0]);
          const folder=words(root.split(/[\\/]/).pop()!).replace(/ unabridged$/,"");
          const name=work+(subtitle?" "+subtitle:"");
          return writers.some(writer=>printed===name+" by "+writer &&
            (folder===printed || folder===writer+" "+name || folder===name+" "+writer));
        },
      });
      if (tracks === "inconsistent-parts") return interpret(tracks).readFiles(input);
      if (tracks) return bindChapters(interpret(tracks.order,tracks.root).readFiles(input),tracks.order,tracks.sections);
      const order = sequenceFiles(input.files);
      if (order === "inconsistent-parts") return interpret(order).readFiles(input);
      if (order.size) return bindChapters(interpret(order).readFiles(input), order);
    }
    const result = (qualifier ? interpret(undefined,undefined,qualifier) : ordinary).readFiles(input);
    const listing = input.listing;
    if (format !== "ebook" || !pageLayout(input.title,listing?.labels ?? [])) return result;
    // A caution on the release survives an uninformative file name. It
    // remains a label, never a probe of the downloaded bytes.
    const cite: Citation = listing && !pageLayout(input.title,[]) ?
      {kind:"label",listing:listing.id,field:"layout"} :
      {kind:"text",span:{text:{in:"release"},start:0,end:input.title.length}};
    return {...result,bundles:result.bundles.map(bundle=>{
      const container = bundle.quality.find(([key])=>key==="container");
      if (!container || bundle.edition.some(([key])=>key==="layoutFormat")) return bundle;
      return {...bundle,edition:[...bundle.edition,["layoutFormat",container[1]] as const],
        cites:[...bundle.cites,cite] as const};
    })};
  }
  return {
    format, fields, schema: "1", readerVersion: "books-10", defaults: { default: preference },
    ...(format === "audiobook" && { playback: "gap-free", source: "audio" }),
    reader: {
      readListings(input,hints) {
        const initial=ordinary.readListings(input);
        const current=hints && JSON.stringify(hints.input)===JSON.stringify(input.key) ? hints : undefined;
        function reconsider(row:ListingReading["results"][number],index:number):typeof row {
          if (row.prospects.length || row.conflicts.length || !row.unresolved.some(u=>u.reason==="missing-evidence")) return row;
          const listing=input.listings[index];
          const alias=qualification(input.catalog,listing.title,{in:"listing",id:listing.id});
          if (!alias) return row;
          const checked=interpret(undefined,undefined,alias).readListings({...input,listings:[listing]}).results[0];
          if (checked.prospects.length!==1 || checked.conflicts.length || checked.unresolved.length) return row;
          const proposal=current?.proposals.find(p=>JSON.stringify(p.hint)===JSON.stringify(alias));
          if (!proposal) return {...row,review:{alias,item:checked.prospects[0].item}};
          return {...checked,prospects:checked.prospects.map(p=>({...p,
            cites:[...p.cites,{kind:"hint",id:proposal.id}] as const}))};
        }
        const [first,...others]=initial.results.map(reconsider);
        return {key:current ? {input:input.key,assistance:{kind:"used",model:current.model,reply:current.reply}} : initial.key,
          results:[first,...others]};
      },
      readFiles(input,hints) {
        const initial = read(input);
        const file=input.files[0];
        const proposal=hints?.proposals[0];
        const confirmed=proposal?.hint.kind==="alias" && proposal.hint.words[0].text.in==="listing";
        const fromListing=confirmed && input.listing && input.listing.title===input.title ?
          qualification(input.catalog,input.title,{in:"listing",id:input.listing.id}) : undefined;
        const label=input.files.length===1 && !initial.bundles.length && !initial.conflicts.length &&
          initial.unresolved.some(u=>u.reason==="missing-evidence") ?
          qualification(input.catalog,file.path,{in:"path",index:file.index},input.title) : undefined;
        const candidate=label && read(input,label);
        const alias = fromListing ?? (candidate?.bundles.length && !candidate.conflicts.length ? label : question(input,initial));
        if (!hints) return alias ? {...initial,alias} : initial;
        const key = {input:input.key,assistance:{kind:"used" as const,model:hints.model,reply:hints.reply}};
        if (!alias || !proposal || hints.proposals.length!==1 ||
            JSON.stringify(hints.input)!==JSON.stringify(input.key) ||
            JSON.stringify(proposal.hint)!==JSON.stringify(alias)) return {...initial,key};
        const first=input.catalog.groups[0];
        const {start,end}=alias.words[0];
        let checked=initial;
        if (fromListing) {
          // The colon may disappear in a filename. Require the full title
          // and exact confirmed phrase. Never drop a part number or credit.
          const base=file.path.split(/[\\/]/).pop()!;
          const ext=/\.(?:m4b|mp3|epub|pdf)$/i.exec(base);
          if (alias.role==="subtitle" && input.files.length===1 && ext &&
              words(base.slice(0,ext.index))===words(first.names[0])+" "+words(input.title.slice(start,end))) {
            const match=matchBookTitle(base,[first.names[0]],[]);
            if (match) checked=read(input,{...alias,words:[{text:{in:"path",index:file.index},
              start:file.path.length-match.after.length,end:file.path.length-ext[0].length}]});
          }
        } else if (alias.role && candidate) checked=candidate;
        else {
          const spelling=file.path.slice(start,end);
          checked=read({...input,catalog:{...input.catalog,groups:[{...first,names:[...first.names,spelling]}]}});
        }
        return {...checked,key,bundles:checked.bundles.map(b=>({...b,
          cites:[...b.cites,{kind:"hint",id:proposal.id}] as const}))};
      },
    },
  };
}

export const audiobook = books("audiobook", ["m4b", "mp3", "m4a", "mp4"]);
export const ebook = books("ebook", ["epub", "pdf"]);
