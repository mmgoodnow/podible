// Compile-only controls. Widening a contract to accept one of these records
// must make the strict check fail, even if every positive example still fits.
import type { BatchKey, Bundle, Discovery, FileKey, Hint, Hints, Member, Prospect } from "./evidence"
import type { Acquisition, Change, Event, LiveProgress, Playable, VerifiedMember } from "./engine"
import type { extend, firstThree } from "./examples"

type Accepts<Target, Candidate> = [Candidate] extends [Target] ? true : false
type Reject<Accepted extends false> = Accepted

type OpenSequence = typeof firstThree.content
type FalseEnding = Omit<OpenSequence, "availability"> & { availability: "complete" }
type EmptyExtension = Omit<typeof extend, "missing"> & { missing: readonly [] }
type Feed = Extract<Discovery, { via: "feed" }>

export type InvalidInputs = [
  Reject<Accepts<Hint, { kind: "select", release: string }>>,
  Reject<Accepts<Hints<FileKey>, Hints<BatchKey>>>,
  Reject<Accepts<Bundle, Prospect>>,
  Reject<Accepts<VerifiedMember, Member>>,
  Reject<Accepts<Change, { kind: "execute", run: () => void }>>,
  Reject<Accepts<Event, LiveProgress>>,
  Reject<Accepts<Playable, FalseEnding>>,
  Reject<Accepts<Acquisition, EmptyExtension>>,
  Reject<Accepts<Acquisition, Omit<typeof extend, "baseVersion">>>,
  Reject<Accepts<Feed, Omit<Feed, "firstSeenAt">>>,
]
