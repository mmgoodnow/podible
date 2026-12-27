import { inputKey } from "./apply";
import { evaluate, has, sameTerms } from "./quality";
import type { Binding, File, FileIndex, Slice } from "./values/engine";
import type { Bundle, FileReading, Id, ListingReading, Prospect } from "./values/evidence";

export type Reuse = { prospect: Prospect, file: File, transfer: Id };

// A tie on one item never earns an upgrade. The gain belongs to an entire
// known set whose verified files could be served by fewer registrations.
export function consolidation(s: Slice, row: ListingReading["results"][number], eligible: readonly Id[]) {
  const ids = new Set(row.prospects.map(p => p.item));
  if (ids.size < 2 || !s.catalog.itemSets || ids.size !== row.prospects.length ||
      row.conflicts.length || row.unresolved.length || row.leads.length ||
      !s.catalog.itemSets.some(set => set.items.length === ids.size &&
        new Set(set.items).size === ids.size && set.items.every(id => ids.has(id)))) return;
  const reuse: Reuse[] = [];
  for (const prospect of row.prospects) {
    const item = prospect.item;
    const active = s.versions.filter(v => v.item === item && v.status === "active");
    const current = active[0];
    const wanted = s.demands.filter(d => d.item === item && d.state === "wanted");
    if (!eligible.includes(item) || !wanted.length || wanted.some(d => d.pin) ||
        active.length !== 1 || !current || current.content.kind !== "whole" || current.content.content.length !== 1 ||
        s.defects.some(d => d.version === current.id) || prospect.coverage.kind !== "whole" ||
        !sameTerms(current.quality, prospect.quality) || !sameTerms(current.edition, prospect.edition)) return;
    const evaluated = evaluate(s, prospect, "identified");
    if (!evaluated?.matched?.some(t => !!t[1].trim() && has(prospect.quality, t))) return;
    const member = current.content.content[0];
    const inspection = s.inspections.find(i => i.id === member.inspection);
    const file = s.files.find(f => f.id === member.file && f.revision === member.revision);
    if (!inspection?.transfer || !file || !file.pathRef || !Number.isSafeInteger(file.bytes) || file.bytes < 1 ||
        member.role !== "primary" || inspection.input.release === row.listing ||
        inputKey(inspection.input) !== inputKey(member.reading.input) ||
        !inspection.bindings.some(b => b.index === member.index && b.file === file.id && b.revision === file.revision) ||
        s.ownership.some(o => o.file === file.id && (o.unresolved || o.writers.length)) ||
        reuse.some(r => r.file.id === file.id)) return;
    reuse.push({ prospect, file, transfer: inspection.transfer });
  }
  if (new Set(reuse.map(r => r.transfer)).size > 1) return reuse;
}

// Every incoming index has one unambiguous item, and each item has one
// matching active file. The client must still verify the actual bytes.
export function reuseFiles(s: Slice, reuse: readonly Reuse[], files: FileIndex, reading: FileReading) {
  if (reading.unresolved.length || reading.conflicts.length || reading.bundles.length !== reuse.length ||
      files.members.length !== reuse.length) return;
  const matches: { bundle: Bundle, binding: Binding }[] = [];
  for (const { prospect, file } of reuse) {
    const bundle = reading.bundles.find(b => b.item === prospect.item);
    if (!bundle || bundle.coverage.kind !== "whole" || bundle.coverage.content.length !== 1 ||
        !sameTerms(prospect.edition, bundle.edition) || !sameTerms(prospect.quality, bundle.quality)) return;
    if (files.key.stage === "observed" && !evaluate(s, bundle, "final")) return;
    const { index, role } = bundle.coverage.content[0];
    if (role !== "primary" || matches.some(m => m.binding.index === index) ||
        !files.members.some(m => m.index === index && m.bytes === file.bytes)) return;
    matches.push({ bundle, binding: { index, file: file.id, revision: file.revision } });
  }
  return matches.sort((a, b) => a.binding.index - b.binding.index);
}
