# Adding a media family

Start by deciding what a person can request or replace independently.
An audiobook and an ebook are two items under one book. Several ordered
files can make up one audiobook. Two tracks can share a recording without
sharing a request. Neither item identity nor file ownership can be inferred
from a torrent, a filename or a job kind.

## Choose the evidence

Podible has one [registration contract](../src/media/item-family.ts).
Production links books (audio and ebook), movies and TV. The
[album policy](../test/fixtures/album-family/index.ts) and its
[providers](../test/fixtures/album.ts) are test fixtures. There is no
production music catalog, player or album workflow.

| Part | What it supplies |
| --- | --- |
| [Identity and codecs](../packages/application/formats.ts) | Stable family ID, stored family name, item formats, evidence adapter and existing acquisition and feed job names. Resolve a public ID with `familyById` and a stored name with `familyByStorage`. For example, `book` and `books` are not interchangeable. |
| [Policy](../packages/engine/item.ts) | `catalog` defines work and item IDs, `rank` groups and orders alternatives, `assess` checks offers and imported evidence, `coverage` assigns files and `publication` identifies the destination. |
| [Provider bindings](../src/worker/bindings/families.ts) | Translate the selected registration's inputs into scoped searches, feed pages, file observations and publisher effects. Keep credentials and provider handles out of the stored identity. |
| [Read projections](../src/db/lifecycle/library.ts) | Combine verified publication evidence with product metadata, claims, order and labels. Titles and display positions never prove availability. |

The adapter selects typed evidence, not a lifecycle. The
[admission operation](../src/db/lifecycle/admission.ts) owns reservations and
durable job creation. The [worker](../src/worker/acquisition-operation.ts)
drives the [shared engine](../packages/engine/acquisition.ts), including
reconciliation, transfer observation and publication. Do not put retries,
leases, sequencing or a call to another acquisition workflow in a codec.

## Link an ordered family

Use this route when the work has stable ordered members, its offers and
files fit the existing selection model, and the provider can verify exact
item coverage. The [test host](../test/architecture/application-integration-host.ts)
uses the following wiring, with the album deliberately not last:

```ts
const [book, ...video] = productionFamilies;
const families = linkFamilies([book, orderedRegistration(disc.policy), ...video], disc.clients);
const handler = createPodibleFetchHandler(db, Date.now(), null, { families });
const tick = operationDispatcher({ ...context, ...bindWorkerFamilies(families) });
```

1. Provide the rules and use `orderedEvidence(policy, formats, sources)` to
   type-check the catalog lookup, saved snapshot, listings, file probes,
   inventory, destination and display metadata against those rules.
2. Supply matching clients for search, recent releases, metainfo, transfer
   inspection and publication. An interrupted publish must be queryable by
   version and item. An unknown reply is not permission to publish twice.
3. Use [one linked installation](../src/media/formats.ts) at both
   [host boundaries](../src/runtime/family-host.ts). Do not assemble a
   look-alike object or select a default when a registration is missing.
   Ordered requests use `items.request`, `items.upgrade`, `items.reuse` and
   `items.withdraw`. Product-specific requests retain their existing APIs.

Reusing ordered evidence needs no central dispatch edits. It does **not**
create a metadata source, web UI, player, provider implementation or new
storage guarantees. If a new capability cannot express its evidence through
an existing adapter, extend the typed evidence and its projections explicitly.
For example, a different publication service must establish how to verify a
destination after a lost reply before the engine can expose it. Preserve
persisted job codecs and prove restart behavior; do not add a family switch
to the engine or assume a new wire identifier is necessary.

## Prove the behavior

Run the [A4 checks](application-architecture.md#a4-completion-bar) locally:

```sh
bun test --isolate test/architecture/application-families.test.ts test/architecture/application-integration.test.ts
```

The [family cases](../test/architecture/application-families.test.ts) cover
product results and same-device cleanup. The
[integration cases](../test/architecture/application-integration.test.ts)
trace registered operations, real SQLite state and local file effects with
simulated external providers. With title searches empty, they restart after
polling, check each feed offer against the published transfer hash and replay
the feed. Removing or mismatching a binding must stop work and reads, even
with existing jobs and verified files. The
[album lifecycle tests](../test/integration/album-lifecycle.test.ts) exercise
lost replies, shared demand, seed-only reuse and interrupted publication.
These tests do not certify a live provider or ship the fixture.
