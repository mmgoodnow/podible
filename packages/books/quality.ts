export const PENDING_EDITION_SCORE = -2;
type Dated = {id:number; created_at:string};
type Ebook = Dated & {mime:string; manifestation_preferred_score?:number|null};

function newest(a:Dated,b:Dated) {
  return b.created_at.localeCompare(a.created_at) || b.id - a.id;
}

export function selectPreferredDownloadableEbookAsset<T extends Ebook>(assets:readonly T[]):T|null {
  const epub = "application/epub+zip";
  return assets.filter(asset => (asset.manifestation_preferred_score ?? 0) >= 0 && (asset.mime === epub || asset.mime === "application/pdf"))
    .sort((a,b) => Number(b.mime === epub) - Number(a.mime === epub) || newest(a,b))[0] ?? null;
}
