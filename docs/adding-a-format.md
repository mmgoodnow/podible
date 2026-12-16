# Adding a media family

Start with [the two-track album](../test/integration/album-lifecycle.test.ts).
Run `bun test test/integration/album-lifecycle.test.ts`. It uses the application
HTTP handler, SQLite, a temporary directory and the normal dispatcher.
The catalog, torrent client and publisher are simulated. Music is not enabled.

## Decide what can change independently

The album is a work. Each track is an item, even when both use the same
recording. If only an entire edition can be replaced, use one item with
ordered files instead. Never infer ownership of a transfer from one item.

## Supply rules, not a worker

Implement [ItemFamily](../src/media/item-family.ts) in a statically linked
private workspace package. No runtime plugins or new lifecycle tables.

| Rule | Responsibility |
|---|---|
| resolve | Turn a catalog ID into a stable work ID and distinct item IDs, formats and policies. |
| rank | Order release alternatives. Group parts that must be acquired together into one choice. |
| assess | Judge eligibility and improvement per item, first from the offer and again from imported files. |
| coverage | Map every item to its actual files. A shared recording can appear in both mappings. |

Follow `host` in the example: pass the same family list to
`createPodibleFetchHandler` as `itemFamilies` and to
`operationDispatcher` through `itemServices`. Missing or duplicate family
registrations must fail before any side effect. Use the existing
`items.request`, `items.upgrade`, `items.reuse` and `items.withdraw` commands.
Do not add job kinds, retry loops or a parallel request store.

## Verify the integrations

The host supplies discovery, transfer and publication through `ItemServices`.
Exercise the real [item operation](../src/worker/item-operation.ts):

1. Have two users request the work. Lose a registration response, reopen
   the database and verify that the existing transfer is reused.
2. Interrupt inspection during an upgrade. Keep the original live until all
   replacements are verified. Reconcile a lost publication response with
   the publisher before submitting again.
3. Reuse only proven files in seed-only mode. Check that one withdrawal
   cannot remove a shared transfer. Test returning demand, insufficient seed
   time and a changed registration before record-only removal.

This is the contract for new families, not a claim that every built-in
workflow already uses it. Catalog UI, real provider integrations, feed routing
and disk-pressure eviction are separate work. Before allowing eviction, test
[the pressure policy](../test/integration/new-format.test.ts) and prove file
ownership and reclaimable space again on the same volume at removal time.
