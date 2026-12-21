// These bounded messages predate typed RPC failures. Never forward arbitrary
// provider, filesystem or SQLite diagnostics, even after a known prefix.
export function publicFailureMessage(error: unknown): string {
  const reason = error instanceof Error ? error.message : null;
  if (reason === "Active request not found" || reason === "Item retirement in progress" ||
      reason === "Unsupported or ambiguous media family") return reason;
  if (typeof reason === "string" && /^Open Library search failed \(HTTP [45]\d\d\)\. Please try again\.$/.test(reason))
    return reason;
  return "The operation could not be completed";
}
