import { bookImport } from "./files";
import { assessBookQuality } from "./quality";
import { rankSearchResults } from "./selection";

type Format = Parameters<typeof bookImport>[0];
type Book = { id: number; title: string; author: string };

export function segment(value: string, fallback: string, limit = 100): string {
  const safe = value.normalize("NFC").replace(/[\\/:*?"<>|\x00-\x1f\x7f]/g, " ").replace(/\s+/g, " ").trim().replace(/[. ]+$/, "");
  let shortened = "";
  for (const character of safe) {
    if (Buffer.byteLength(shortened + character) > limit) break;
    shortened += character;
  }
  shortened = shortened.trim().replace(/[. ]+$/, "") || fallback;
  return shortened.toLowerCase().startsWith(".podible") ? `_${shortened}` : shortened;
}

// The controller checks ItemPolicy at registration. Books only needs these
// catalog and file facts, not a dependency on the lifecycle engine.
type Item = { id: string; format: string };
type ItemScope = { items: readonly Item[] };
type FileRecord = { id: string; path: string; sizeBytes: number };
type EditionPart = { id:string; mediaType:Format; infoHash:string|null; seeders:number|null };
type Ranking = { query: string; results: Parameters<typeof rankSearchResults>[2] }
  | { editions:readonly (readonly EditionPart[])[] };

function requested(scope: ItemScope): { id: string; media: Format } {
  const [item] = scope.items;
  if (scope.items.length !== 1 || !item || (item.format !== "audio" && item.format !== "ebook"))
    throw new Error("Expected one requested book format");
  return { id: item.id, media: item.format };
}

export const bookFamily = {
  family: "book",
  catalog(bookId: string | number, formats: readonly Format[]) {
    return { workId: "book:" + bookId, items: formats.map(media => ({
      id: media + ":" + Number(bookId), format: media, policyKey: "default",
    })) };
  },
  rank(scope: ItemScope, offers: readonly { id: string }[], evidence: Ranking) {
    const {media} = requested(scope);
    if ("editions" in evidence) {
      // Never drop a part from a reviewed edition. A transfer shared with
      // another edition is allowed, but cannot supply two parts of this one.
      let index = 0;
      const editions = evidence.editions.flatMap(parts => {
        const indexes = parts.map(part=>{
          if (offers[index]?.id !== part.id) throw Error("Mismatched book offer evidence");
          return index++;
        });
        if (!parts.length || parts.some(part=>part.mediaType !== media) ||
            new Set(parts.map(part=>part.infoHash?.toLowerCase() || part.id)).size !== parts.length) return [];
        return [{indexes,unseeded:parts.some(part=>part.seeders === 0)}];
      });
      if (index !== offers.length) throw Error("Mismatched book offer evidence");
      return editions.sort((a,b)=>Number(a.unseeded)-Number(b.unseeded)).map(row=>row.indexes);
    }
    const {query,results} = evidence;
    if (offers.length !== results.length) throw new Error("Mismatched book offer evidence");
    return rankSearchResults(query, media, results.map((offer, index) => ({ ...offer, index })))
      .map(({ result }) => [result.index]);
  },
  assess(item: Item, parts: readonly { id: string }[], inspection: { phase: "release" | "imported" },
    assessment: Parameters<typeof assessBookQuality>[0] | { initial: readonly Omit<EditionPart,"seeders">[] }) {
    if (!("initial" in assessment)) return assessBookQuality(assessment);
    // An intact listing can authorize inspection, never prove the downloaded files.
    const { initial } = assessment;
    const complete = inspection.phase === "release" && parts.length > 0 && parts.length === initial.length &&
      initial.every((part,index) => part.mediaType === item.format && part.id && part.id === parts[index]?.id) &&
      new Set(initial.map(part => part.id)).size === parts.length &&
      new Set(initial.map(part => part.infoHash?.toLowerCase() || part.id)).size === parts.length;
    return { eligibility: complete ? "needs-verification" : "ineligible", improvement: "unknown" } as const;
  },
  coverage(scope: ItemScope, files: readonly FileRecord[], { explicit }: { explicit: boolean }) {
    const { id, media } = requested(scope);
    const inventory = files.map(file => ({ id: file.id, sourcePath: file.path, size: file.sizeBytes,
      ext: /\.[^./\\]+$/.exec(file.path)?.[0].toLowerCase() ?? "" }));
    const selection = bookImport(media, inventory, explicit);
    return [{ itemId: id, fileIds: selection.files.map(file => file.id), kind: selection.kind, mime: selection.mime }];
  },
  publication(_itemId: string, _destinationId: string, book: Book) {
    return segment(book.author, "Unknown") + "/" + segment(book.title, "book-" + book.id);
  },
};
