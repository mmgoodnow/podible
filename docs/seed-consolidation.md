# Seed consolidation experiment (retired)

The former planner simulated tracker coverage on an in-memory graph. It was
never connected to the worker. Its predictions were not permission to stop
seeding or delete content. The last source and experiment fixtures are in
`4e092b3` under `src/media/seed-consolidation.ts` and
`test/unit/seed-consolidation.test.ts`.

For current behavior see [Automatic torrent record retirement](torrent-retirement.md).
The [pack integration tests](../test/integration/tv-pack-retirement.test.ts)
exercise removal in both orders, changed Plex selections, live writers,
incomplete seed obligations and lost client replies against the actual worker
and SQLite, with simulated external services.
