import type { Database } from "bun:sqlite";
import { sql, typedGet } from "@podible/database";
import type { Term } from "@podible/engine/values/evidence";
import { titleTerms } from "../../media/lifecycle-matching";
import { parseEditionRequest } from "../../library/audio-editions";

// The requested performance is part of the catalog identity. The general
// audio item can share this grant, never authorize a different performance.
export function bookPerformance(db: Database, acquisition: string, work: string, format: string, items: string[]) {
  if (format !== "audio" || !work.startsWith("book:")) return;
  const base = format + ":" + work.slice(5);
  const named = items.filter(item => item !== base);
  const row = typedGet(db, sql<{decision:string}>`SELECT decision_json AS decision
    FROM lifecycle_acquisitions WHERE id=${acquisition} AND decision_json ->> '$.edition' IS NOT NULL`);
  if (!row && !named.length) return;
  if (!row) throw Error("Missing performance evidence");
  const request = parseEditionRequest(JSON.parse(row.decision));
  if (work !== "book:" + request.bookId || named.length !== 1 || named[0] !== base + ":" + request.policy)
    throw Error("Changed performance reservation");
  const identity: Term[] = [["performance", request.edition]];
  if (request.spec?.language) identity.push(["language", request.spec.language]);
  if (request.spec?.narrator) identity.push(["narrator", titleTerms(request.spec.narrator).join(" ")]);
  return {request, identity};
}
