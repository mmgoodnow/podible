# Movie and TV issue reports

Signed-in users can report a problem from a shared library title or a title
with their own active request. TV reports can point to a provider-stable
episode belonging to the exact local show, including a verified special.
Podible supplies title labels and report ownership. Descriptions are limited
to 1,000 characters. Administrators can read them. Keep passwords and access
tokens out of reports.

`issues.create` records a report and checks the current publication in one
SQLite transaction. If the viewer selects **Wrong content** and supplies the
copy key from `issues.listMine`, Podible checks their live request, the exact
movie or episode, and the verified file and source. A valid report records a
defect and queues or joins a replacement in that same transaction. No model
or administrator approval is needed. The response and report history include
`repairQueued: true` when that happens.

The original stays available until the replacement is verified. The engine
can accept another release of the same quality. It excludes the reported
source and limits a TV repair to the reported episode. Other viewers of that
same requested copy share the result. The report does not condemn an entire
season or another quality profile.

A stale or incompatible copy key is refused. When multiple copies are
available the viewer must choose one. Reports without a key, whole-show
reports, ambiguous requests for the same physical copy, reports from viewers
without an active request for that item, and other issue categories follow
the diagnostic path. That path queues one diagnosis per report ID. A report
can record a previous file loss on the viewer's own request. These local
checks do not establish whether playback works now.

`issues.listMine` shows the viewer's own reports, including reports for titles
that have since left the library. Administrators can read reports through
`issues.inbox`. Both endpoints support pagination and omit reporter IDs and
private diagnostic details.

For reports that need diagnosis, the worker rechecks the exact publication
and uses the configured agent. The model sees only the
report category, movie/show/episode scope, and the filed and current finding
codes. It does not see titles, descriptions, IDs, paths, credentials, or logs.
A show-level publication finding means at least one episode is recorded.
It cannot establish season completeness or current playability in Plex.

Diagnosis uses a single-concurrency workflow with one tool-free model call
per attempt (up to 15 seconds). A recorded assessment is reused if the job
replays. An interruption before the assessment is saved may repeat the call.
Provider errors or missing configuration fail the job without exposing raw
provider details. There is no automatic retry on failure.
Only the administrator inbox includes the assessment, or `null` if none exists.
An administrator can call `issues.diagnose` to get the existing assessment or
job, or enqueue diagnosis for an older report. This call never contacts the
model. Failed jobs can be explicitly retried through the existing jobs API.

Podible validates the assessment's focus against the evidence and maps it to
a fixed suggested check. `preview-recovery` points
administrators to the existing **Restore missing media** page or the read-only
`recovery.preview` RPC once they have identified the matching target. That
workflow independently checks whether repairing links or retrieving missing
media is supported and requires separate confirmation before any change.
The other recommendations are manual checks of Plex playback, tracks, or
content identity, or generic manual review. No recommendation runs on its own.
Reports remain open. A recorded repair request does not indicate that the
replacement has completed.
