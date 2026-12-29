# Current Follow-Through

## Settings And Integrations

- [x] Remove the movie download group setting and its filesystem override.
- [x] Remove the automatic movie upgrades switch. Keep RSS-driven upgrades gated by the requested quality policy and verified publication.
- [x] Group Plex sign-in and publishing, Seerr, TMDB, Radarr and Sonarr under Integrations. Move the read-only library preview out of Storage.
- [x] Combine Prowlarr and manual Torznab sources for search and feeds. Deduplicate endpoint aliases and keep discovery status separate.
- [ ] Let direct sources keep working during discovery outages without treating the unavailable Prowlarr sources as searched or caught up.
- [x] Replace the Resend-specific notification transport with SMTP, preserving user email, owner Pushover and dry run. Require TLS and do not resend ambiguous deliveries.
- [x] Configure Podible with the same authenticated port 587 relay as Seerr after normal CD. On Cyprus build `127d567`, STARTTLS and authentication passed without sending mail. Readback confirmed dry-run mode; recipient mapping and Pushover were not changed.
- [x] Keep cross-seed coverage as a tie-breaker, not a quality or viability override. Remove its settings toggle.
- [x] Prefer proper/repack releases without a toggle. A correction label does not waive eligibility or regress quality. Retain the old serialized policy field solely to avoid splitting existing targets.
- [ ] Add freeform video selection guidance to Decisions and its agent fallback. Keep ordered quality tiers and hard playback constraints enforceable. Replace soft scoring controls only after testing stable upgrade decisions.

## Acquisition And Production Proof

- [x] Try Decisions on independently screened book, movie and TV selection and import. Ambiguous or unsuccessful choices use the existing tool-using agents. Track accepted and escalated attempts, latency, and estimated cost. Production acceptance rate and cost savings still need observation.
- [x] Make the ten-minute stall threshold internal for books, movies and TV.
- [ ] Check connectivity before recovery; preserve current transfers through outages and keep the only viable download eligible for import. Shorten the threshold only after those safeguards are proven.
- [ ] Reuse partial downloads on filesystems without reflinks. When two torrents have compatible files and pieces, give the replacement exclusive write access to the stalled transfer’s private data and have the client recheck it before downloading the remaining pieces. Test a restart during the handoff, verify that only one client registration can write, and confirm both can seed the finished file through read-only links. If exclusive access cannot be proven, preserve the original and download separately. Never copy or hardlink the media.
- [x] Finish the Khom Khlang season-pack pilot on real production inbox offers. Match job 63190 dispatched upgrade job 63191. See the live verification and timing in [TV](tv.md).
- [x] Implement automatic, record-only retirement of provably superseded single-episode torrents after 30 actual seed days and fresh exact Plex verification. No payload bytes are deleted.
- [ ] Observe an eligible retirement in production. Khom Khlang's superseded episode must finish its seed minimum first.
- [x] Verify production Prometheus receives the acquisition timing samples used by Grafana. The Khom Khlang phase deltas matched the backend trace.
- [ ] Verify the open UI updates on its own during a production publication.

## Production Evidence

- Normal CD deployed `127d567` to Cyprus. Deployed settings parsing confirmed the download group, automatic movie upgrade, cross-seed preference and stall threshold controls were removed, and the shared threshold was 10 minutes.
- Deployed discovery returned 11 configured Prowlarr indexers. An in-memory direct endpoint and an alias of a real discovered endpoint verified union and deduplication without changing settings or contacting trackers. There were no live manual sources configured.
- Khom Khlang download-complete to Plex verification took 104.501 seconds. The Reflow trace attributes 22.664 seconds to import-agent inspection and 21.792 seconds to adopting the ten canonical files; publishing and Plex verification took 42.638 seconds. This is one sample, not a latency SLO or a live browser test.
