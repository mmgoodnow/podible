import { restore } from "../../src/runtime/lifecycle-replay";
import { join } from "node:path";
import { step } from "@podible/engine/step";
import type { Decision, Event } from "@podible/engine/values/engine";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { execute, feedObservation } from "../../src/worker/lifecycle/effects";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { type FeedOffer, type Setup } from "../../src/runtime/lifecycle-session";
import { bookTorrentMetainfo } from "../mocks/book-torrent";

const at = "2026-01-01T00:00:01.000Z";
const later = "2026-01-01T00:00:03.000Z";
const source = { provider: "catalog", revision: "1" };
const model = { model: "recorded", prompt: "1", schema: "1" };
const tv = registrationFor("tv");
const setup: Setup = {
  catalog: {
    work: "orchard", revision: "1",
    groups: [{ id: "title", names: ["Orchard"], subjects: ["ep"], scope: "work", source, properties: [] }],
    subjects: [{ id: "ep", titles: [], properties: [] }],
    items: [{ id: "item", subject: "ep", format: "tv", identity: [] }],
    numbers: [{ id: "episodes", group: "title", source, scheme: "aired", rows: [{ label: "S01E01", subject: "ep" }] }],
    searches: [{ id: "query", group: "title", subjects: ["ep"], text: "Orchard" }],
  },
  fields: tv.fields, reader: tv.readerVersion, schema: tv.schema, active: [],
  demands: [{ id: "d", item: "item", purpose: "library", actor: "viewer", state: "wanted", generation: 1, source: "direct" }],
  policy: { revision: "1", profiles: [{ item: "item", profile: tv.defaults.default }], sequenceRules: [],
    assistance: { mode: "batch", model, limit: 1 }, maxAttempts: 2, maxInspections: 2,
    maxBatch: 3, maxPlans: 8, maxWaitMs: 5000, retryIntervalMs: 30*60*1000 },
};
function offer(n: number, clear = true, provider = "A"): FeedOffer {
  const title = clear ? "Orchard S01E01 1080p" : "Orchard Extra";
  return { ...releaseOfferFromResult({ provider, guid: "entry-"+n, title, mediaType: "tv", raw: {},
    url: "https://tracker.invalid/"+n, sizeBytes: 3, seeders: 2, infoHash: null, leechers: 0 }),
    via: "rss", endpoint: "endpoint-"+provider, inboxId:n, firstSeenAt: at };
}
function unexpected(): never { throw Error("Unscheduled client or provider action"); }
const boundary: Parameters<typeof execute>[2] = {
  io: {
    client: { id: "fixture", inspect: unexpected, ensureAdded: unexpected, resume: unexpected },
    root: join(process.cwd(), "tmp"), rootId:"tv", search: unexpected,
    metainfo: async o => bookTorrentMetainfo(o.title+".mkv",Buffer.from("abc")),
  },
  minimumFree: 0, check() {}, blocked: ()=>false, publish: unexpected,
};

type Entry = Parameters<typeof restore>[1][number];
function journal(ioBoundary = boundary) {
  const entries: Entry[] = [];
  const session = ()=>restore("1:0",entries);
  const append = (event: Event, facts?: object, metainfo?: Uint8Array, time=at)=>{
    entries.push({ event_id:"fixture:"+entries.length, turn:entries.length, at:time, event:JSON.stringify(event),
      facts:facts ? JSON.stringify(facts) : null, metainfo:metainfo ?? null, decision:null });
  };
  function decide(): Decision {
    const { state, input } = session();
    const decision = step(state,input);
    entries.at(-1)!.decision = JSON.stringify(decision);
    return decision;
  }
  async function observe(rows: FeedOffer[], time=at) {
    const {event,facts}=await feedObservation(rows,setup,entries.length ? session().discovery : undefined,ioBoundary);
    append(event,entries.length ? facts : {...setup,feed:facts},undefined,time);
    return decide();
  }
  async function reply(time=at) {
    const current = session(), intent = current.last!.effects[0]!;
    const { result, facts, metainfo } = await execute(intent.action,current,ioBoundary);
    const registration = (intent.action.kind==="add" || intent.action.kind==="reconcile") && result.kind==="transfer"
      ? {catalog:setup.catalog.revision,demands:setup.demands} : undefined;
    append({kind:"receipt",receipt:{intent:intent.id,at:time,result},registration},facts,metainfo,time);
    return decide();
  }
  return { session, append, observe, decide, reply, entries };
}

export {at, later, model, setup, offer, boundary, journal};
