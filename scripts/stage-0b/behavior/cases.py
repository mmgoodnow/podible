"""Stage 0B behavior contract. Inputs and observed checkpoints only, no workflow simulator."""

from dataclasses import dataclass


FORMATS = ("audiobook", "ebook", "movie", "tv")
AUDIO, EBOOK, MOVIE, TV = ((name,) for name in FORMATS)
VIDEO = MOVIE + TV
BOOKS = AUDIO + EBOOK
ALBUM = ("album",)

# Format exclusions apply to the numbered outcome, never to the shared engine.
EXCEPTIONS = {
    "D02": (VIDEO, "Seerr originates movie and series requests."),
    "D03": (TV, "Overlapping episode ranges require a series."),
    "F02": (AUDIO, "The open-ended playback rule applies to audiobook recordings."),
    "F03": (MOVIE, "A separate 4K feature and director’s cut are movie requests."),
    "F04": (TV, "Only a series has seasons, air dates and specials."),
    "F05": (TV, "Episode packs and combined episodes require a series."),
    "F06": (ALBUM, "The album is a test registration only. No production format substitutes for it."),
    "R05": (TV, "The 30-day rule concerns season packs replacing individual episodes."),
}


@dataclass(frozen=True)
class Step:
    command: str
    effects: tuple[str, ...]
    facts: dict
    order: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Case:
    name: str
    formats: tuple[str, ...]
    given: str
    steps: tuple[Step, ...]
    watch: tuple[str, ...]


def step(command, effects="", *, order=(), **facts):
    return Step(command, tuple(effects.split()), facts, order)


def case(name, formats, given, *steps, watch=""):
    return Case(name, formats, given, steps, tuple(watch.split()))


CASES = [
    case("D01.shared", FORMATS, "No copy. One good release A. Both viewers have notices enabled.",
         step("Alice requests twice, Bob once. Pause after client acceptance.", "add:A",
              requesters=["alice", "bob"], transfers=["A"]),
         step("Finish A, prove v1 and replay both requests.", "activate:v1 notify:alice notify:bob",
              order=(("activate:v1", "notify:alice"), ("activate:v1", "notify:bob")),
              visibleTo=["alice", "bob"], active="v1")),

    case("D02.sources", VIDEO, "Alice requests the same item locally and through Seerr.",
         step("Fail a Seerr sync.", sources=["local", "seerr"], viewers=1),
         step("Withdraw locally.", sources=["seerr"], viewers=1),
         step("Restore local demand and process an authoritative Seerr deletion.",
              sources=["local"], viewers=1)),

    case("D03.overlap", TV, "Alice wants 1–5. One pack A covers 1–5. B covers 6–8.",
         step("Add A and have Bob request 4–8 before completion.", "add:A add:B",
              shared=[4, 5], pending=[1, 2, 3, 4, 5, 6, 7, 8]),
         step("Complete only A and confirm its files.", "activate:1 activate:2 activate:3 activate:4 activate:5",
              ready=[1, 2, 3, 4, 5], pending=[6, 7, 8], transferFor4="A", transferFor5="A")),

    case("D04.withdraw", FORMATS, "Alice alone wants a copy. A is receiving. Her notice is queued.",
         step("Withdraw and run discovery again.", demand=[], pendingNotices=[]),
         step("Finish A after withdrawal and retry notice delivery.", clientState="seeding", files=["A"]),
         watch="search"),

    case("D05.revive", FORMATS, "First request withdrawn. Copy v1 still present and eligible for cleanup.",
         step("Request again after cleanup selects v1, before unlink.", active="v1", files=["v1"]),
         step("Withdraw, satisfy all protections, finish eviction and sync the old request.",
              "hide:v1 unlink:v1", demandState="evicted", files=[]),
         step("Explicitly request again.", "add:A", generation=3, demandState="wanted")),

    case("D06.rescan", FORMATS, "Linked file f, progress 32%, two seeding registrations A/B, unknown file g and seed C.",
         step("Rescan twice and attempt cleanup.",
              files=["f", "g"], registrations=["A", "B", "C"], bindings=["A:f", "B:f"],
              needsReview=["C:g"], seeding=["A", "B", "C"], history=["h1"], progress=32, item="i1", link="L1"),
         step("Confirm g through the authorized UI and restart.",
              needsReview=[], bindings=["A:f", "B:f", "C:g"], progress=32, item="i1", link="L1")),

    case("D07.access", FORMATS, "Alice owns one private request. Bob and a read-only service have no write access.",
         step("Bob reads and withdraws it. The service tries to remove it.",
              disclosed=[], denied=["read", "withdraw", "remove"], requesters=["alice"]),
         step("Alice submits a stale ID and an unknown ID.", rejected=["stale", "unknown"], requesters=["alice"]),
         step("Alice withdraws her own request.", requesters=[]), watch="search"),

    case("F01.identity", FORMATS, "The English edition is active. The catalog also contains a French edition.",
         step("Request French separately, offer English again, then French.", "add:french",
              wanted=["en", "fr"], ready=["en"]),
         step("Confirm French.", "activate:fr", ready=["en", "fr"], separateItems=2)),

    case("F01.books", BOOKS, "The same work has an ebook, narrator N and a GraphicAudio adaptation.",
         step("Request all three. Offer only the ebook and N.", "add:book add:N",
              items=["book", "N", "GA"], pendingRecording="GA"),
         step("Offer GA.", "add:GA", transfers=["book", "N", "GA"])),

    case("F02.extension", AUDIO, "One recording, parts 1–3, no total. Alice wants it and has notices enabled.",
         step("Verify the three local files in shuffled order and prove playback.",
              "activate:v3 notify:alice", order=(("activate:v3", "notify:alice"),),
              playing=[1, 2, 3], total=None, link="L1"),
         step("Save position 83 seconds. Restart. Deliver matching part 4 twice.", "add:p4",
              playing=[1, 2, 3], progressSeconds=83, missing=[4]),
         step("Verify 4 and hold the destination pending.", playing=[1, 2, 3], staged=[1, 2, 3, 4]),
         step("Prove v4 and repeat the feed entry.", "activate:v4",
              playing=[1, 2, 3, 4], progressSeconds=83, total=None, link="L1")),

    case("F02.late-gap", AUDIO, "Parts 1–3 are playing, end unknown. A new performer has a fourth part.",
         step("Deliver the different performer.", playing=[1, 2, 3], missing=[]),
         step("Rescan local part 5 of the original recording. Lose the reply for p4.", "add:p4",
              playing=[1, 2, 3], missing=[4], retained=[5]),
         step("Restart, deliver a competing p4 offer, and race two retries while reconciling the original.",
              "reconcile:p4", clientRegistrations=["p4"], playing=[1, 2, 3], acquisitionOwners=1),
         step("Finish 4 and prove the full ordered sequence.", "activate:v5", playing=[1, 2, 3, 4, 5])),

    case("F02.declared", AUDIO, "Parts 1 and 3 of 5 are local. Both missing middle and missing tail are known.",
         step("Inspect the files.", playing=[], missing=[2, 4, 5]),
         step("Supply matching local part 2 and a conflicting performance for 4.", playing=[], missing=[4, 5]),
         step("Supply compatible 4 and 5. Confirm the publication.", "activate:all", playing=[1, 2, 3, 4, 5])),

    case("F02.race", AUDIO, "The listener has 1–3. Version v4 awaits its destination proof.",
         step("Discover part 5 before v4 is proven. Return the stale proof.", "add:p5",
              playing=[1, 2, 3], staged=[1, 2, 3, 4]),
         step("Verify all five parts and prove v5.", "activate:v5", playing=[1, 2, 3, 4, 5])),

    case("F02.missing-start", AUDIO, "The listener requested one recording with unknown total.",
         step("Rescan local parts 2 and 3.", playing=[], missing=[1]),
         step("Discover part 1 locally and prove playback.", "activate:v3", playing=[1, 2, 3], total=None),
         step("Confirm that 3 was final without changing files.", playing=[1, 2, 3], total=3)),

    case("F02.withdrawn", AUDIO, "A best-effort recording is available through part 3.",
         step("Withdraw all demand, then deliver part 4 twice.", wanted=[], retained=[1, 2, 3]),
         watch="search"),

    case("F03.cuts", MOVIE, "1080p theatrical is active. A 4K slot and a director’s cut are independently wanted.",
         step("Prove the two new local editions.", "prove:4k activate:4k prove:cut activate:cut",
              order=(("prove:4k", "activate:4k"), ("prove:cut", "activate:cut")),
              ready=["1080", "4k", "cut"], itemCount=3),
         step("Improve only the 1080p profile and prove a better copy.", "prove:1080b activate:1080b",
              order=(("prove:1080b", "activate:1080b"),),
              ready=["1080b", "4k", "cut"], itemCount=3)),

    case("F04.air", TV, "S02E01 airs at noon UTC. S01E01 and a special are available. Only S02 is wanted.",
         step("Submit a pack at 11:59 and restart.", wanted=["S02E01"], eligible=[]),
         step("Advance to noon. Deliver the same pack.", "add:pack",
              selected=["S02E01"], wanted=["S02E01"])),

    case("F04.anime", TV, "No Sonarr. Part 2 local 01 maps to 13. Series 01 maps to 1. Both are requested.",
         step("Inspect SPY x FAMILY Part 2 - 01.mkv and prove the local file.", "activate:13",
              ready=[13], missing=[1]),
         step("Change the aired label of the stable subject, then restore it.",
              ready=[13], subject="ep13", file="original")),

    case("F04.numbers", TV, "Two tables map 51 to S02E24 and S03E01. Only S03E01 is wanted.",
         step("Inspect 51, a sample, an archive, a decimal special and a conflicting pair S03E02 - 51.",
              ready=[], ambiguous=["51"], rejected=["sample", "archive", "decimal", "pair"]),
         step("Inspect S03E01 - 51 and prove its exact file.", "activate:ep51",
              ready=["S03E01"], file="paired")),

    case("F05.pack", TV, "Episodes 1–4 requested. A holds 1+2 in one file, 3 is missing and 4 is incomplete.",
         step("Inspect A. Only 1 and 2 are playable. B offers the missing episode.", "activate:1 activate:2 add:B",
              ready=[1, 2], pending=[3, 4], bindings=["1:f", "2:f"]),
         step("Withdraw only 1 and attempt cleanup.", retainedFiles=["f"], wanted=[2, 3, 4])),

    case("F06.album", ALBUM, "Test registration only. One requested album needs tracks 1–3. File f holds 1 and 2.",
         step("Submit via the usual request route and inspect local f.", ready=[], missing=[3]),
         step("Discover track 3, inspect it and prove the ordered files through the worker.",
              "add:track3 activate:album", playing=[1, 2, 3], bindings=["1:f", "2:f", "3:g"])),

    case("S01.sources", FORMATS, "A is both manual and discovered. B is down. C is forbidden. D is empty.",
         step("Search for one approved request. A has one good release.", "search:A search:B search:D add:good",
              sources={"A": "answered", "B": "unavailable", "C": "disallowed", "D": "empty"})),

    case("S02.identity", FORMATS, "Search found A/7 at URL u for item i. Hold after selecting revision 1.",
         step("Rescan and feed the same A/7 at a rotated URL. Resume.", "add:A/7",
              origins=["search", "feed", "rescan"], revision=1),
         step("Return different files behind the new URL. Repeat discovery.",
              active=None, pending=["i"], selectedRevision=1, conflictingRevision=2)),

    *[case("S02." + intake, TV, "E is aired and wanted. Freeze time at 1000 ms. Hold model, another indexer and next poll open.",
           step(f"Deliver one clear {intake} offer and one ambiguous hit. Drain runnable work at frozen time.",
                "file-list:E add:E", order=(("file-list:E", "add:E"),),
                selected=["E"], pending=["model", "indexer", "poll"], clockAdvanceMs=0,
                firstReceiptMs=1000, clientAcceptedMs=1000),
           step("Restart, advance the clock and redeliver E by RSS under a different provider ID.",
                registrations=["E"], firstReceiptMs=1000, clientAcceptedMs=1000))
      for intake in ("push", "rss")],

    case("S03.reuse", FORMATS, "An approved local holding satisfies demand. A saved alternative matches its files.",
         step("Rescan, prove the local files, then deliver an unrelated feed entry.", "activate:local",
              active="local"),
         step("Request a cross-seed from saved results.", "seed:sibling", active="local"),
         step("Deliver an eligible better release from RSS.", "add:better", active="local"),
         watch="search"),

    case("S04.exclusion", FORMATS, "Wrong identity, incompatible, rejected, oversized, unapproved and eligible offers.",
         step("Return model hints for every disallowed offer and release a compatible file list.",
              "add:eligible", selected=["eligible"], excluded=["wrong", "incompatible", "bad", "large", "unapproved"]),
         step("Offer a mismatching tracker sibling after completion.", originalIntact=True, newSeeds=[])),

    case("S04.speech", TV, "English speech required. A title advertises dual audio and English subtitles.",
         step("Probe a local file with Japanese and French speech plus English subtitles.",
              ready=[], spoken=["ja", "fr"], subtitles=["en"])),

    case("S05.pin", FORMATS, "A is explicitly pinned. B is viable.",
         step("A’s file list contradicts its title.", "file-list:A", blocked="pinned-conflict", pin="A"),
         step("Restart and deliver B again.", blocked="pinned-conflict", pin="A")),

    case("S05.budget", FORMATS, "Three competing automatic releases, A then B then C by policy. Limit two.",
         step("Read A’s file list. Its contents conflict. Restart before trying B.", "file-list:A", rejected=["A"]),
         step("Reject B on its file list and run the next wake.", "file-list:B",
              rejected=["A", "B"], remaining=0, blocked="exhausted")),

    case("S05.anthology", BOOKS, "One story, opaque volumes 050 and 051 in that order, plus an unrelated offer.",
         step("Only 051 contains the story. Hold the first response.", "file-list:050", ready=[]),
         step("Return both lists as requested. The first has the wrong author.", "file-list:051 add:051",
              order=(("file-list:051", "add:051"),),
              selected=["051"], rejected=["050"])),

    case("S06.gain", FORMATS, "Version v1 works. Three observed versions tie, lack quality, or clearly improve.",
         step("Offer the tie and unknown version.", active="v1"),
         step("Prove the eligible improvement.", "activate:better", active="better"),
         step("Confirm it contains the wrong work and prove a lower eligible replacement.",
              "activate:repair", active="repair")),

    case("S07.fence", FORMATS, "Hold A after selection, before add.",
         step("Change the pin to B, then release A. Hold B before add.", pin="B", registrations=[]),
         step("Withdraw before resuming B.", registrations=[], wanted=[])),

    case("S07.race", FORMATS, "v1 active. Both v2 and v3 are ready to switch. Quality increases with version.",
         step("Deliver v3 proof first.", "activate:v3", active="v3"),
         step("Deliver the late v2 proof and restart.", active="v3")),

    case("S08.scope", FORMATS, "The viewer received v1. v2 replaces it. A compatible replacement v3 is stored.",
         step("Deliver a vague complaint and a precise report against v1.", active="v2", rejected=["v1"]),
         step("The authorized viewer reports wrong content in v2. Verify v3 and its destination.",
              "activate:v3", active="v3", rejected=["v1", "v2"], humanReviews=0)),

    case("S08.part", AUDIO, "The listener received parts 1–3 in v1.",
         step("The authorized listener reports part 2 of v1 as wrong. Offer a lower quality compatible part 2.",
              "add:2b", rejected=["v1:2"], retained=["1", "3"], humanReviews=0),
         step("Confirm the repair and replay the old report.", "activate:v2", playing=["1", "2b", "3"])),

    case("T01.lost", FORMATS, "Client C, root L, torrent A. Also offer an alternative B.",
         step("Kill after C accepts A before its reply is stored.", "add:A",
              reservedBeforeCall=["C", "L", "A"], registrations=["A"]),
         step("Restart. Return an ambiguous match from a different folder.", "reconcile:C/L/A",
              managed=[], blocked="unknown"),
         step("Confirm the original folder and authority.", "reconcile:C/L/A", managed=["A"])),

    case("T02.bindings", FORMATS, "A supplies f and g to one item. Both required. Hold publication.",
         step("Finish both members, inspect and restart.", bindings=["i:A:f", "i:A:g"], pendingTransfers=[]),
         step("Race a second completion report against both members.", transferCount=1)),

    case("T02.parts", AUDIO, "One recording needs parts 1–3 from independent transfers A, B and C.",
         step("Complete C and A. Retry two overlapping requests for B.", "add:B",
              bindings=["1:A:f", "3:C:h"], missing=[2]),
         step("Complete B and verify publication.", "activate:v1",
              bindings=["1:A:f", "2:B:g", "3:C:h"], playing=[1, 2, 3])),

    case("T02.season", TV, "Ten wanted episodes in one pack A.",
         step("Submit overlapping requests, finish A and pause before publication.", "add:A",
              bindings=[f"{n}:A:f{n}" for n in range(1, 11)], transferCount=1)),

    case("T03.poll", FORMATS, "A and B receiving. A progresses. B stalls at 60% with a client error at time 15.",
         step("Drop client events, restart and fire scheduled poll.", "observe:A observe:B",
              stalled=["B"], error="B", lastProgressB=15, percentB=60),
         step("Have A enter checking, then moving. Hold both receipts.", ready=[], inspecting=[]),
         step("Finish A at its new path without a callback. Let the next poll inspect A.",
              "observe:A observe:B inspect:A", inspectedPath="new/A", stalled=["B"])),

    case("T04.display", FORMATS, "A receiving, client reports a full byte count but no completion event.",
         step("Open progress with no rate or ETA.", percent=100, rate=None, eta=None, ready=[]),
         step("Sample at 512 bytes per second and ETA 10 seconds.", rate=512, eta=10, ready=[]),
         step("Close the last viewer and wait shorter than the recovery interval.", livePolls=0, ready=[])),

    *[case("T05." + failure, FORMATS, f"Only A is eligible. Two retries remain. Simulate {failure}.",
           step("Retry during the outage.", retries=2, rejected=[], waiting=failure),
           step("Restore service and run the due wake.", "add:A", selected=["A"], retries=2))
      for failure in ("offline", "full", "rate-limit")],

    case("T05.stall", FORMATS, "A is managed, isolated and stalled with a healthy network. No other source yet.",
         step("Trigger the stall wake.", running=["A"]),
         step("Offer a viable alternative B and release its checks.", "add:B", selected=["B"])),

    case("T06.ownership", FORMATS, "A is external. B has unknown bindings. C is managed and protects a second owner.",
         step("Request intervention on A, B and C during repair.",
              running=["A", "B", "C"], needsReview=["B"], otherOwnerFiles=["C"])),

    *[case("T07." + fault, FORMATS, "Client marks A complete. Manifest expects original f at the approved root.",
           step(f"Inspect A with {fault}.", "inspect:A", ready=[], rejected=["A"], problem=fault))
      for fault in ("missing", "wrong-size", "substitution", "unsafe-path", "incomplete")],

    case("P01.proof", FORMATS, "v2 staged against files f and g. v1 still active.",
         step("Start a scan. Return a same-title result, an old proof and a partial match.",
              active="v1", private=["v2"]),
         step("Confirm exactly v2, f and g.", "activate:v2", active="v2", provenFiles=["f", "g"])),

    case("P02.wait", FORMATS, "v1 playable. v2 submitted to the format’s destination.",
         step("Observe pending, transient failure and a scheduled retry.", active="v1", waiting="destination"),
         step("Return an exact ready proof on retry.", "activate:v2", active="v2"),
         watch="search"),

    case("P03.resume", FORMATS, "v1 active. v2 staged. Recoverable publication intent for v2.",
         step("Crash after the destination accepts v2 but before acknowledgment.",
              "publish:v2", active="v1"),
         step("Restart and confirm v2 at its original destination.", "prove:v2 activate:v2",
              order=(("prove:v2", "activate:v2"),), active="v2")),

    *[case("P03." + invalidation, FORMATS, "v1 active and v2 proven. Hold v2 immediately before switching.",
           step(f"Inject {invalidation} and resume the switch.", active="v1", switched=False))
      for invalidation in ("withdrawal", "file-replaced")],

    case("P04.assets", FORMATS, "An unchanged local asset f has public link L and a cached derived asset K.",
         step("Reconcile the same bytes after a rename. Block optional enrichment.",
              link="L", reused=["K"], playable=True, paidJobs=0),
         step("Replace content and prove v2 while enrichment remains blocked.", "activate:v2",
              playable=True, link="L", attachedOldAssets=[])),

    case("P04.transcript", AUDIO, "Active recording has transcript T. Another recording is staged.",
         step("Switch audio and deliver a delayed job for the old recording.", "activate:new",
              playable=True, transcriptsOnNew=[])),

    case("P05.notify", FORMATS, "Alice and Bob want i. Bob opted out. Alice also wants an independent item j.",
         step("Prove i, replay the receipt, then prove a routine upgrade.",
              "activate:i activate:upgrade notify:alice/i", order=(("activate:i", "notify:alice/i"),),
              ready=["i"], recipients=["alice"]),
         step("Prove j in dry-run mode and hold actual delivery.", "activate:j", ready=["i", "j"], sentToBob=0),
         step("Exercise real delivery for a new item k and fail SMTP.", "activate:k notify:alice/k",
              order=(("activate:k", "notify:alice/k"),),
              playable=True, delivery="failed")),

    case("P06.loss", FORMATS, "Two versions reference f. Only item i has active demand. The library view is missing.",
         step("Repair the view locally.", "publish:i", files=["f"], playable=True),
         step("Simulate a transient unmount and request cleanup.", protected=["f"], confirmedLost=[]),
         step("Remount, confirm f gone and offer replacement A.", "add:A",
              lost=["i", "j"], ready=[], repairing=["i"])),

    case("X01.saved", FORMATS, "v1 active from A. B matches its saved files and is eligible for reuse.",
         step("Deliver B by saved search, feed and rescan. Restart between feed and rescan.", "seed:B",
              active="v1", seeding=["A", "B"], bindings=["A:f", "B:f"]),
         watch="search"),

    case("X02.layout", FORMATS, "A has f and g. B rearranges paths. C is ambiguous. D exceeds reuse limits.",
         step("Offer all three from saved alternatives.", "seed:B",
              bindings=["B:g", "B:f"], skipped=["ambiguous:C", "limit:D"], payloadReads=0),
         step("Complete registration and receive a tracker timeout.", active="v1", payloadReads=0),
         watch="search"),

    *[case("X03." + fault, FORMATS, "Original A and managed read-only sibling B seed f.",
           step("Report a tracker outage.", running=["A", "B"], files=["f"]),
           step(f"Report {fault} on B.", "stop:B", running=["A"], files=["f"], repairedBytes=0))
      for fault in ("lost-protection", "bad-pieces")],

    case("X04.receipt", FORMATS, "Original A supplies f. B is a sibling. C supplies unrelated g.",
         step("Crash after the client accepts B.", "seed:B", client=["A", "B", "C"]),
         step("Restart and reconcile B.", "reconcile:B", registrations=["A", "B", "C"]),
         step("Invalidate the source mapping for f, with no physical corruption.",
              affected=["A", "B"], trusted=["C"], payloadReads=0)),

    case("X05.count", FORMATS, "A and B actively seed f. C is only a candidate.",
         step("Refresh counts.", seedingCount=2),
         step("Remove B’s client registration only.", "detach:B", seedingCount=1, seeding=["A"], files=["f"])),

    case("R01.actions", FORMATS, "One requester. A seeds f. A seeding obligation remains open.",
         step("Withdraw.", wanted=[], visible=True, files=["f"], client=["A"]),
         step("Hide v1.", "hide:v1", visible=False, files=["f"], client=["A"]),
         step("Fulfill the obligation and deregister A.", "detach:A", client=[], files=["f"]),
         step("Request cleanup of the unprotected file.", "unlink:f", files=[])),

    *[case("R02." + block, FORMATS, f"Single device under pressure, one candidate f protected by {block}.",
           step("Run cleanup.", files=["f"], blocked=block))
      for block in ("grace", "writer", "seeding", "other-owner", "unknown-space", "unknown-authority")],

    case("R03.crash", FORMATS, "Device D has f shared by two retired versions. Device E holds g. D needs 100 bytes.",
         step("Select f on D. Crash just after removing its 100 bytes.", "unlink:f",
              estimatedBytes=100, files=["g"]),
         step("Restart and reconcile physical identity, then measure D.", "measure:D",
              recoveredBytes=100, files=["g"], freeEnough=True)),

    *[case("R03." + change, FORMATS, "Cleanup selected f and paused just before unlink.",
           step(f"Inject {change}. Resume removal.", files=["f"], unlinkedBytes=0))
      for change in ("new-owner", "new-writer", "changed-identity", "new-seed")],

    case("R04.pressure", FORMATS, "One low-use, replaceable item i and popular j on one device. Both unprotected.",
         step("Use j again, sync duplicate sources for one viewer and reclaim only i.",
              "hide:i unlink:i", distinctViewers=1, evicted=["i"], history=["i", "j"], retained=["j"]),
         step("Repeat sync and deliver RSS for i.", state="evicted"),
         step("Submit a fresh request for i.", "add:i", state="wanted")),

    case("R04.shared-device", FORMATS, "All four formats share D. The focus item A is oldest, little used,"
         " replaceable and frees the most unique bytes. All media report usage. Device E is healthy.",
         step("Reclaim just enough space for a new seed on D.", "hide:A unlink:A",
              consideredFormats=list(FORMATS), evicted=["A"], touchedDevices=["D"], countedSharedFiles=1)),

    case("R05.pack", TV, "A is an old single episode. Verified pack B now covers it. A seeded 29 days.",
         step("Pause A for five days. Run cleanup.", countedDays=29, client=["A", "B"]),
         step("Resume A for one actual day and attach another owner.", countedDays=30, client=["A", "B"]),
         step("Release that owner and recheck pack coverage.", "detach:A", client=["B"], files=["a", "b"])),

    case("R05.missing", TV, "A has 30 days seeded. Verified pack B replaced it.",
         step("Lose B’s episode binding immediately before retirement.", client=["A", "B"], files=["a", "b"])),

    *[case("R06." + outcome, FORMATS, "A test request uses isolated candidate A. Real holding B already exists.",
           step("Complete the normal acquisition and publication.", "add:A inspect:A activate:A",
                order=(("add:A", "inspect:A"), ("inspect:A", "activate:A")), protected=["B"], test=["A"]),
           step(f"Add real demand for A, then {outcome} the test and run cleanup.",
                test=[], wanted=["A", "B"], files=["A", "B"]))
      for outcome in ("finish", "abandon")],

    case("R07.delisted", FORMATS, "A is managed and authorized for delisting after two confirmations.",
         step("Observe timeout, missing label and one confirmed delisting.", client=["A"]),
         step("Receive the second confirmation and lose the removal reply.", "detach:A", client=[], files=["f"]),
         step("Restart and check client state before retrying.", "reconcile:A", client=[], files=["f"])),

    *[case("O01." + cut, FORMATS, "One retryable request token and one release A. Hold I/O until restart.",
           step(f"Crash {cut}.", committedRequests=committed, committedWork=committed),
           step("Restart and replay the request token twice.", "add:A", demandCount=1, transferCount=1))
      for cut, committed in (("before-write", 0), ("after-commit", 1))],

    case("O01.history", FORMATS, "A prior request i at generation 2 has one active transfer A and history h.",
         step("Reopen the database and repeat intake.", item="i", generation=2, transfers=["A"], history=["h"])),

    case("F06.mixed", ALBUM, "Alice and Bob share a pack, an audiobook lacks part 2, a movie upgrade awaits proof"
         " and an album shares a backing file with a seed. Cleanup selected a retired file f.",
         step("Start part 2. Crash after client acceptance. Return demand for f before unlink.",
              "add:p2", registrations=["pack", "p2", "seed"], movie="old", files=["f", "shared"]),
         step("Restart and reconcile. Alice withdraws. Supply the movie proof and finish the book.",
              "reconcile:p2 activate:movie activate:book", viewers=["bob"], playing=[1, 2], movie="new",
              files=["f", "shared"], registrations=["pack", "p2", "seed"])),

    case("O02.lease", FORMATS, "Limit two workers. A waits for publication, B is new. One retry remains.",
         step("Issue B. Let A’s lease expire and hold its old response.", "add:B",
              peakWorkers=2, waiting=["A"], accepted=["B"]),
         step("Start A’s successor. Return an obsolete receipt then exhaust its retry.",
              fencedWriters=1, remaining=0, blocked="exhausted", accepted=["B"])),

    case("O03.views", FORMATS, "A provider URL contains a secret. Bob has a private request. Alice sees A.",
         step("As Alice, inspect Activity, feed and diagnostics for a 30-second stalled attempt.",
              activity=["i", "A", "stalled"], feed=["i", "A", "stalled"], diagnostics=["i", "A", "stalled"],
              waitSeconds=30, leakedValues=[])),

    case("O03.count", TV, "One pack A serves ten requested episodes.",
         step("Inspect feed statistics after duplicate observation.", releaseCount=1, episodeCount=10)),

    case("O04.clock", FORMATS, "Client reports finished at virtual ms 1000. Optional processing is blocked.",
         step("Request publication at virtual ms 1250, still waiting.", ready=[], finishedMs=1000, availableMs=None),
         step("Prove the exact playable files at virtual ms 3250.", "activate:v1",
              ready=["i"], finishedMs=1000, availableMs=3250, elapsedMs=2250, proofFiles=["f"])),

    *[case("O04.ready-" + fmt[0], fmt, "One movie or a batch of three episodes has finished. No optional processing.",
           step("Measure monotonic time from client completion to exact playback for the whole request.",
                effects, inspectionComplete=True, proofMatches=True, missing=[]))
      for fmt, effects in ((TV, "activate:1 activate:2 activate:3"), (MOVIE, "activate:movie"))],

    case("O05.restore", FORMATS, "Isolated service with old executable and untouched old database saved as a pair.",
         step("Restart the new service with old workers absent.",
              services=1, openDatabases=1, loadedPlugins=[], oldWorkers=[], visible=["i"]),
         step("Stop the new service and restore a copy of the original pair.",
              executable="original", database="original", visible=["i"], originalUnchanged=True)),
]
