import type { Database } from "bun:sqlite";
import { itemCommand } from "@podible/application/item-command";
import type { JobRow } from "../../app-types";
import type { JobStore } from "../../db/job-store";
import type { JobName } from "../../job-types";
import { acquisitionRoot, bindFamily, familyById, familyByStorage, orderedJobs,
  type FamilyProviders, type FamilyRegistration } from "../../media/formats";
import { familyFor } from "../../media/item-family";
import { itemJobs } from "../../runtime/persistence/jobs";
import type { Intent } from "../acquisition-types";
import { bindSelected, type Binding, type Evidence } from "../binding";
import { policyGrant } from "../family-policy";
import { workerJobs } from "../job-connection";
import type { JobResult, Turn } from "../turn";
import { bookEvidence, importBinding, type BookProviders } from "./books";
import {
  bookFeedEvidence, categoryFeeds, discoveryBindings, feedOwner, movieFeedEvidence, retainedFeedEvidence,
  snapshotFeeds, tvFeedEvidence, workFeedEvidence, type DiscoveryProviders, type FeedSlot,
} from "./discovery";
import { orderedEvidence, seedBinding, type OrderedProviders } from "./ordered";
import { movieEvidence, reconciliationBindings, tvEvidence, type VideoProviders } from "./video";

type Acquire = FamilyRegistration["jobs"]["acquire"];
type Feed = FamilyRegistration["jobs"]["feed"];
type Decode<T> = (payload: string | null, jobs: JobStore) => T;
type Providers = BookProviders & DiscoveryProviders & VideoProviders & OrderedProviders;
type Slots = {
  acquire(turn: Turn<Acquire>, jobs: JobStore): Evidence<Intent | null>;
  feed(turn: Turn<Feed>, jobs: JobStore): Evidence<JobResult>;
  polls: FeedSlot[];
  localImport?: Binding<"import">;
};

// Installation binds only the policy and evidence projections. A selector
// can open stores only for the job and fence supplied by the shared turn.
function projections(db: Database, providers: Providers, check: (entry: FamilyRegistration) => void): FamilyProviders<Slots> {
  return {
    book: registration => ({
      acquire: (turn, jobs) => bookEvidence(db, providers, policyGrant(registration.policy), turn, jobs),
      feed: (turn, jobs) => bookFeedEvidence(db, providers, registration, turn, jobs),
      polls: categoryFeeds(registration),
      localImport: importBinding(db, providers, () => {
        check(registration);
        return policyGrant(registration.policy);
      }),
    }),
    movie: registration => ({
      acquire: (turn, jobs) => movieEvidence(db, providers, policyGrant(registration.policy), turn, jobs),
      feed: (turn, jobs) => movieFeedEvidence(db, providers, registration, turn, jobs),
      polls: categoryFeeds(registration),
    }),
    tv: registration => ({
      acquire: (turn, jobs) => tvEvidence(db, providers, policyGrant(registration.policy), turn, jobs),
      feed: (turn, jobs) => tvFeedEvidence(db, providers, registration, turn, jobs),
      polls: categoryFeeds(registration),
    }),
    ordered: registration => {
      const services = providers.itemServices;
      if (!services) throw Error("Missing registered family providers");
      const {sources} = familyFor(services.families, registration.family);
      const family = {sources, position: registration.policy.position?.bind(registration.policy)};
      return {
        acquire: (turn, jobs) => orderedEvidence(db, providers, policyGrant(registration.policy), family, turn, jobs),
        feed: (turn, jobs) => workFeedEvidence(db, services, registration, family, turn, jobs),
        polls: snapshotFeeds(registration, services),
      };
    },
  };
}

export function familyBindings(db: Database, registrations: readonly FamilyRegistration[], providers: Providers) {
  const adapters = projections(db, providers, check);
  const installed = new Map<FamilyRegistration, Slots>();
  const acquisitions = new Set<Acquire>();
  // The retained RSS reuse job remains standalone even when no provider
  // uses this wire for work-addressed feed receipts.
  const feeds = new Map<Feed, Decode<FamilyRegistration | null>>([[orderedJobs.feed, sharedFeed]]);
  for (const entry of registrations) {
    const {acquire, feed} = entry.jobs;
    if (installed.has(entry) || (acquisitions.has(acquire) && acquire !== orderedJobs.acquire) ||
        (feeds.has(feed) && feed !== orderedJobs.feed))
      throw Error("Ambiguous worker registration");
    installed.set(entry, bindFamily(entry, adapters));
    acquisitions.add(acquire);
    if (!feeds.has(feed)) feeds.set(feed, () => entry);
  }

  function check(entry: FamilyRegistration) {
    if (familyById(entry.family, registrations) !== entry)
      throw Error("Unsupported or mismatched worker registration");
  }

  function resolve(stage: "acquire" | "feed", kind: Acquire | Feed, entry: FamilyRegistration) {
    check(entry);
    const slots = installed.get(entry);
    if (!slots || entry.jobs[stage] !== kind)
      throw Error("Unsupported or mismatched worker registration");
    return slots;
  }

  function sharedFeed(payload: string | null) {
    const family = feedOwner(payload);
    return family === null ? null : familyById(family, registrations);
  }

  function work(payload: string | null, jobs: JobStore) {
    const command = itemCommand.parse(JSON.parse(payload ?? "null"));
    const family = familyByStorage(itemJobs(db, jobs).family(command.workId), registrations);
    if (command.feed && command.feed.family !== family.family) throw Error("Mismatched acquisition family");
    return family;
  }

  function grant(job: JobRow, jobs: JobStore) {
    const identity = jobs.acquisitionFamily(job);
    const entry = familyByStorage(identity.storageFamily, registrations);
    if (entry.identity !== identity) throw Error("Mismatched acquisition family");
    return entry;
  }

  function acquisition(job: JobRow, jobs: JobStore) {
    // Retirement shares the work wire, but has no acquisition or search.
    if (job.type === orderedJobs.acquire) {
      const items = itemJobs(db, jobs);
      const {command} = items.authorize(job.id, job.payload_json, jobs.writeFence(db));
      if (command.action === "retire")
        return {entry:familyByStorage(items.family(command.workId), registrations), retiring:true};
    }
    return {entry:grant(job, jobs), retiring:false};
  }

  // Fail a restart with an unsupported queued work before taking its lease.
  // The same codec runs again on the actual claim, never on cached authority.
  const queue = workerJobs(db);
  for (const job of queue.pendingJobs()) {
    if (job.type === orderedJobs.acquire) resolve("acquire", job.type, work(job.payload_json, queue));
    if (job.type === orderedJobs.feed) {
      const entry = sharedFeed(job.payload_json);
      if (entry) resolve("feed", job.type, entry);
    }
  }

  const slots = [...installed.values()];
  const bindings = [
    ...Array.from(acquisitions, kind => bindSelected(kind, (turn, jobs) => {
      const {entry} = acquisition(turn.job, jobs);
      return resolve("acquire", kind, entry).acquire(turn, jobs);
    })),
    ...Array.from(feeds, ([kind, decode]) => bindSelected(kind, (turn, jobs) => {
      const entry = decode(turn.job.payload_json, jobs);
      if (!entry) return retainedFeedEvidence(db, providers, registrations, turn, jobs);
      return resolve("feed", kind, entry).feed(turn, jobs);
    })),
    ...slots.flatMap(({localImport}) => !localImport ? [] : [{
      kind:localImport.kind,
      select(admission, turn, jobs) {
        const {jobs:wire} = grant(turn.job, jobs);
        if (!("import" in wire) || wire.import !== localImport.kind) throw Error("Mismatched import family");
        return localImport.select(admission, turn, jobs);
      },
    } satisfies Binding<"import">]),
    ...discoveryBindings(db, providers, () => registrations.flatMap(entry =>
      resolve("feed", entry.jobs.feed, entry).polls)),
    ...reconciliationBindings(db, providers),
    seedBinding(db, providers, registrations),
  ] as const;
  return {
    bindings,
    searchRoot(job:JobRow, jobs:JobStore) {
      const kind = [...acquisitions].find(name=>name===job.type);
      if (!kind) return;
      const {entry,retiring} = acquisition(job,jobs);
      resolve("acquire", kind, entry);
      if (!retiring) return acquisitionRoot(kind,entry,providers.itemServices?.storage);
    },
    inactive: (kind: JobName) => kind === orderedJobs.acquire && !acquisitions.has(kind),
  };
}
