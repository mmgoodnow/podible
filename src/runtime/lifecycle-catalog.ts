import { builtinIdentities, formatJobs, orderedIdentity } from "@podible/application/formats";
import { catalogWork } from "@podible/application/item-command";
import type { Registration } from "@podible/engine/values/family";

// Project trusted startup declarations to the same opaque work and item IDs
// used for admission. The RPC boundary never receives a reader or a policy.
export function lifecycleCatalogs(readers: readonly Registration[] = []) {
  const families = new Set<string>();
  // Product readers use "audiobook" for the built-in "audio" storage format.
  const formats = new Set<string>(["audiobook", ...builtinIdentities.flatMap(entry => [...entry.formats])]);
  const works = new Set<string>(), items = new Set<string>();
  return readers.map(({ format, source, catalog: declaration }) => {
    if (!declaration?.entries.length || families.has(declaration.family) || formats.has(format))
      throw Error("Missing or ambiguous lifecycle catalog");
    // The registered publisher currently verifies ordered audio. Reject an
    // unsupported source at startup, before scheduling work or opening storage.
    if (source !== "audio") throw Error("Unsupported ordered storage source");
    const { family } = declaration;
    families.add(family);
    formats.add(format);
    const identity = orderedIdentity(family, [format]);
    const keys = new Set<string>();
    const entries = declaration.entries.map(({ catalogId, catalog }) => {
      if (!catalogId.trim() || keys.has(catalogId) || !catalog.work.startsWith(family + ":") ||
          catalog.work.trim() !== catalog.work || catalog.work.length <= family.length + 1 ||
          works.has(catalog.work)) throw Error("Mismatched or ambiguous catalog work");
      keys.add(catalogId);
      works.add(catalog.work);
      const title = catalog.groups.find(group => group.scope === "work")?.names[0];
      if (!title?.trim()) throw Error("Missing catalog title");
      const labels = catalog.items.map((item, index) => {
        const subject = catalog.subjects.find(s => s.id === item.subject);
        if (!subject || item.format !== format || !item.id.startsWith(catalog.work + ":") ||
            item.id.trim() !== item.id || item.id.length <= catalog.work.length + 1 || items.has(item.id))
          throw Error("Mismatched or ambiguous catalog item");
        items.add(item.id);
        return { id: item.id, title, itemTitle: subject.titles[0] ?? title, position: index + 1 };
      });
      const work = catalogWork.parse({ workId: catalog.work,
        items: labels.map(({ id }) => ({ id, format, policyKey: "default" })) });
      return { catalogId, work, labels };
    });
    return { identity, entries, rootId:formatJobs[source].rootId };
  });
}

export function lifecycleIdentities(readers: readonly Registration[] = []) {
  return lifecycleCatalogs(readers).map(entry => entry.identity);
}

export type InstalledCatalog = ReturnType<typeof lifecycleCatalogs>[number];
