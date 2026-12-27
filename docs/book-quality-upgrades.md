# Book acquisition and upgrades

The engine [compares the resulting library](engine-contract/README.md#comparing-a-replacement-with-what-already-plays) for every family. Book readers describe the edition, format and ordered parts. Publication adapters verify and expose the selected files. A book reviewer no longer decides upgrades.

## What changes playback

Audio and ebooks are independent. A better format cannot override a conflicting narrator, language, translation, abridgement or dramatization. An explicit selection protects playback from automatic replacement.

- When parts 1–3 already play, a later part 4 can extend the same recording. Finding part 5 first leaves a known gap. Seek part 4 before extending playback.
- A complete higher-ranked recording can replace the old one. Verify all its parts together. The new recording cannot borrow a missing part from the old one.
- One equivalent M4B can replace several transfers if it covers the whole recording. Several files in one torrent already count as one transfer. A tie leaves playback alone.
- A defect report authorizes a repair independently of the upgrade ordering.

Keep the existing playback available while staging the replacement. Recheck the current version and the publication evidence before switching. The switch preserves the source files and their seeding obligations.

## Verification

Run `bun run acceptance:preferences` for the shared ordering, complete replacements, worker delivery and file verification checks. Run `bun run acceptance:book-upgrades` for additional book-specific publication and selection checks.
