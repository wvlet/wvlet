/-
Licensed under the Apache License, Version 2.0.

Conformance traces of the exchange protocol and bucket re-planning, exported as JSON so a Scala
test can replay them. Pages carry their seq as content (deterministic output).

- `walks`: pseudo-random event sequences per durability level, plus scripted runs (attempt
  switches, losses under each level, stale fetches, duplicate commits, memory overflow that
  moves the oldest page out, pages produced below the acked token). After each event: the
  response, and the whole state (attempts, the consumer's token and pages, marker, failure).
- `replans`: pseudo-random reads, moves, splits, and re-plans of a stage over 4 buckets from 2
  producer tasks and 3 consumers, with whether each was accepted and the state after it.
- `joinSplits`: for each join kind and side, whether a hot bucket may split on it
  (`SplitJoin.splitOk`).
- `recoveries`: coordinator crashes and restarts, decisions, attempts (zombies included), writes,
  commits, losses, sweeps, and the final read of a durable query (`Recovery`), plus the scripted
  runs of `Recovery.Necessity`, with whether each event was accepted and the state after it.
- `takeovers`: a durable write that several coordinators work on, for `WriteConformanceTest`.
- `writes`: a distributed write's attempts, files, commits, re-runs, lost answers, concurrent
  writers, and cleanups (`Write`), plus the scripted runs of `Write.Necessity`, with whether each
  event was accepted and the state after it.
-/
import WvletFormal.Exchange.Necessity
import WvletFormal.Exchange.Recovery
import WvletFormal.Exchange.Replan
import WvletFormal.Exchange.SplitJoin
import WvletFormal.Exchange.Write
import WvletFormal.Exchange.WriteTakeover

namespace Wvlet.Exchange.Traces

open Wvlet.Exchange

private def jstr (s : String) : String := "\"" ++ s ++ "\""
private def jbool (b : Bool) : String := if b then "true" else "false"
private def jnat (n : Nat) : String := toString n
private def jarr (items : List String) : String := "[" ++ ",".intercalate items ++ "]"
private def jnats (l : List Nat) : String := jarr (l.map jnat)
private def jobj (fields : List (String × String)) : String :=
  "{" ++ ",".intercalate (fields.map fun (k, v) => jstr k ++ ":" ++ v) ++ "}"
private def jarrayLines (items : List String) : String :=
  "[\n" ++ ",\n".intercalate (items.map ("    " ++ ·)) ++ "\n  ]"

def gen (_ s : Nat) : Nat := s

def eventJson : Event → String
  | .start => jobj [("event", jstr "start")]
  | .produce a => jobj [("event", jstr "produce"), ("attempt", jnat a)]
  | .spill a => jobj [("event", jstr "spill"), ("attempt", jnat a)]
  | .lose a => jobj [("event", jstr "lose"), ("attempt", jnat a)]
  | .fetch a t => jobj [("event", jstr "fetch"), ("attempt", jnat a), ("token", jnat t)]
  | .loseConsumer => jobj [("event", jstr "loseConsumer")]
  | .commit a => jobj [("event", jstr "commit"), ("attempt", jnat a)]

def responseJson : Response → String
  | .none => jobj [("kind", jstr "none")]
  | .pages seqs => jobj [("kind", jstr "pages"), ("seqs", jnats seqs)]
  | .gone => jobj [("kind", jstr "gone")]
  | .unknown => jobj [("kind", jstr "unknown")]
  | .commit won => jobj [("kind", jstr "commit"), ("won", jbool won)]

def attemptJson (x : Attempt) : String :=
  jobj [("alive", jbool x.alive), ("produced", jnat x.produced), ("mem", jnats x.mem),
    ("spool", jnats x.spool), ("released", jnat x.released)]

def sysJson (s : Sys) : String :=
  jobj [("attempts", jarr (s.attempts.map attemptJson)), ("next", jnat s.next),
    ("received", jnats s.received),
    ("marker", match s.marker with | some a => jnat a | none => "null"),
    ("failed", jbool s.failed)]

def traceJson (name : String) (c : Config) (events : List Event) : String :=
  let (_, steps) := events.foldl (init := (Sys.init, ([] : List String))) fun (s, acc) e =>
    let (r, s') := e.apply c gen s
    (s', acc ++ [jobj [("event", eventJson e), ("response", responseJson r), ("state", sysJson s')]])
  jobj [("name", jstr name), ("level", jstr c.level.name), ("pages", jnat c.pages),
    ("cap", jnat c.cap), ("batch", jnat c.batch), ("steps", jarr steps)]

/-! ## Pseudo-random walks -/

def lcg (x : Nat) : Nat := (x * 1103515245 + 12345) % 2147483648

/-- Pick the next event from the state and a random number. -/
def pick (s : Sys) (r : Nat) : Event :=
  let n := s.attempts.length
  if n = 0 then .start
  else
    let a := (r / 16) % n
    match r % 16 with
    | 0 => if n < 3 then .start else .produce a
    | 1 | 2 | 3 | 4 | 5 => .produce a
    | 6 => .spill a
    | 7 => .lose a
    | 8 | 9 | 10 | 11 => .fetch a s.next
    | 12 => .fetch a (if (r / 64) % 3 = 0 then s.next + 1 else s.next - (r / 64) % 2)
    | 13 => .loseConsumer
    | _ => .commit a

def walk (c : Config) (seed len : Nat) : List Event :=
  let rec go : Nat → Nat → Sys → List Event
    | 0, _, _ => []
    | k + 1, r, s =>
      let r' := lcg r
      let e := pick s (r' / 65536)
      e :: go k r' (e.step c gen s)
  go len seed Sys.init

def walkConfig (l : Level) : Config := ⟨l, 3, 1, 2⟩

def walks : List String :=
  Level.all.flatMap fun l =>
    (List.range 16).map fun i =>
      traceJson s!"walk-{l.name}-{i}" (walkConfig l) (walk (walkConfig l) (i * 7919 + 17) 24)

/-! ## Scripted runs -/

def scripted : List String :=
  let small (l : Level) : Config := ⟨l, 2, 2, 1⟩
  Level.all.flatMap fun l =>
    [ traceJson s!"consumer-loss-{l.name}" (small l) Necessity.lossRun,
      traceJson s!"consumer-loss-refetch-{l.name}" (small l) (Necessity.lossRun ++ [.fetch 0 0]),
      traceJson s!"attempt-switch-{l.name}" (small l) Necessity.switchRun,
      traceJson s!"producer-loss-rerun-{l.name}" (walkConfig l)
        [.start, .produce 0, .produce 0, .fetch 0 0, .lose 0, .fetch 0 2, .start, .produce 1,
          .produce 1, .fetch 1 2, .produce 1, .fetch 1 2, .commit 1, .commit 0],
      traceJson s!"spill-tiers-{l.name}" (walkConfig l)
        [.start, .produce 0, .produce 0, .produce 0, .spill 0, .fetch 0 0, .fetch 0 2, .fetch 0 0],
      traceJson s!"spill-oldest-{l.name}" ⟨l, 5, 2, 2⟩
        [.start, .produce 0, .produce 0, .produce 0, .produce 0, .fetch 0 0, .fetch 0 2,
          .produce 0, .spill 0, .fetch 0 4, .fetch 0 2],
      traceJson s!"ack-ahead-{l.name}" ⟨l, 3, 2, 2⟩
        [.start, .start, .produce 1, .produce 1, .fetch 1 0, .fetch 0 2, .produce 0, .produce 0,
          .produce 0, .fetch 0 1, .fetch 0 2],
      traceJson s!"speculative-commit-{l.name}" (walkConfig l)
        [.start, .start, .produce 0, .produce 1, .produce 1, .produce 0, .produce 1, .produce 0,
          .commit 1, .commit 0, .fetch 0 0, .fetch 1 2, .lose 1, .fetch 1 0] ]

/-! ## Re-planning walks -/

open Replan in
def opJson : Op → String
  | .read b p => jobj [("op", jstr "read"), ("bucket", jnat b), ("producer", jnat p)]
  | .move b c => jobj [("op", jstr "move"), ("bucket", jnat b), ("consumer", jnat c)]
  | .split b p c =>
    jobj [("op", jstr "split"), ("bucket", jnat b), ("producer", jnat p), ("consumer", jnat c)]
  | .replan a => jobj [("op", jstr "replan"), ("assign", jarr (a.map jnats))]

/-- A random assignment of 4 buckets (sometimes 3) from 2 producer tasks (sometimes 3) to 3
consumers. -/
def pickAssign (r : Nat) : List (List Nat) :=
  let buckets := if (r / 512) % 4 = 0 then 3 else 4
  let producers := if (r / 2048) % 5 = 0 then 3 else 2
  (List.range buckets).map fun b =>
    (List.range producers).map fun p => (r / (8 * (2 * b + p + 1))) % 3

open Replan in
def pickOp (r : Nat) : Op :=
  match r % 10 with
  | 0 | 1 | 2 | 3 => .read ((r / 16) % 5) ((r / 128) % 3)
  | 4 | 5 => .move ((r / 16) % 5) ((r / 128) % 3)
  | 6 | 7 => .split ((r / 16) % 5) ((r / 128) % 3) ((r / 512) % 3)
  | _ => .replan (pickAssign r)

open Replan in
def replanTrace (seed : Nat) : String :=
  let rec go : Nat → Nat → Stage → List String
    | 0, _, _ => []
    | k + 1, r, st =>
      let r' := lcg r
      let op := pickOp (r' / 65536)
      let (ok, st') := op.apply st
      jobj [("op", opJson op), ("accepted", jbool ok), ("assign", jarr (st'.assign.map jnats)),
          ("reads", jarr (st'.reads.map fun (b, p, c) => jnats [b, p, c]))] :: go k r' st'
  let init := [[0, 0], [1, 1], [2, 2], [0, 0]]
  jobj [("init", jarr (init.map jnats)), ("steps", jarr (go 14 seed ⟨init, []⟩))]

def replans : List String := (List.range 40).map fun i => replanTrace (i * 104729 + 3)

/-! ## Join sides a split may take -/

open SplitJoin in
def kindName : Kind → String
  | .inner => "inner" | .left => "left" | .right => "right" | .full => "full"
  | .semi => "semi" | .anti => "anti" | .cross => "cross" | .rightSemi => "rightSemi"
  | .rightAnti => "rightAnti"

open SplitJoin in
def joinSplits : List String :=
  [Kind.inner, .left, .right, .full, .semi, .anti, .cross, .rightSemi, .rightAnti].flatMap fun k =>
    [(Side.left, "left"), (Side.right, "right")].map fun (s, n) =>
      jobj [("kind", jstr (kindName k)), ("side", jstr n), ("ok", jbool (splitOk k s))]

/-! ## Recovery walks -/

namespace Rec

open Recovery

def eventJson : Recovery.Event → String
  | .boot => jobj [("event", jstr "boot")]
  | .crash k => jobj [("event", jstr "crash"), ("coord", jnat k)]
  | .decide k d => jobj [("event", jstr "decide"), ("coord", jnat k), ("decision", jnat d)]
  | .start k t => jobj [("event", jstr "start"), ("coord", jnat k), ("task", jnat t)]
  | .write r => jobj [("event", jstr "write"), ("run", jnat r)]
  | .commit r => jobj [("event", jstr "commit"), ("run", jnat r)]
  | .lose r => jobj [("event", jstr "lose"), ("run", jnat r)]
  | .sweep k => jobj [("event", jstr "sweep"), ("coord", jnat k)]
  | .finish k => jobj [("event", jstr "finish"), ("coord", jnat k)]
  | .abandon k => jobj [("event", jstr "abandon"), ("coord", jnat k)]
  | .purge => jobj [("event", jstr "purge")]
  | .forget => jobj [("event", jstr "forget")]

def optNats : Option (List Nat) → String
  | some l => jnats l
  | none => "null"

def optNat : Option Nat → String
  | some n => jnat n
  | none => "null"

def runJson (r : Recovery.Run) : String :=
  jobj [("task", jnat r.task), ("id", jnats [r.id.1, r.id.2]), ("decision", jnat r.decision),
    ("alive", jbool r.alive), ("wrote", jbool r.wrote), ("out", optNats r.out)]

def coordJson (x : Recovery.Coord) : String :=
  jobj [("up", jbool x.up), ("counter", jnat x.counter), ("known", optNat x.known)]

def sysJson (s : Recovery.Sys) : String :=
  jobj [("coords", jarr (s.coords.map coordJson)), ("ended", jbool s.ended),
    ("purged", jbool s.purged), ("decision", optNat s.decision),
    ("markers", jarr (s.markers.map fun (t, i) => jnats [t, i.1, i.2])),
    ("runs", jarr (s.runs.map runJson)), ("results", jarr (s.results.map jnats))]

def recTraceJson (name : String) (c : Recovery.Config) (events : List Recovery.Event) : String :=
  let (_, steps) := events.foldl (init := (Recovery.Sys.init, ([] : List String))) fun (s, acc) e =>
    let (ok, s') := e.apply c s
    (s', acc ++ [jobj [("event", eventJson e), ("accepted", jbool ok), ("state", sysJson s')]])
  jobj [("name", jstr name), ("tasks", jnat c.tasks), ("steps", jarr steps)]

/-- Pick the next event from the state and a random number. -/
def pick (c : Recovery.Config) (s : Recovery.Sys) (r : Nat) : Recovery.Event :=
  let n := s.runs.length
  let k := (r / 32) % (max n 1)
  -- Mostly the first attempt that can write or commit, sometimes any
  let idx (p : Recovery.Run → Bool) : Nat :=
    if (r / 1024) % 3 = 0 then k else (s.runs.findIdx? p).getD k
  let w := idx fun x => x.alive && !x.wrote
  let m := idx fun x => x.alive && x.wrote && (s.marker x.task).isNone
  let last := s.coords.length - 1
  -- Mostly the newest coordinator, sometimes one that it replaced
  let q := if (r / 4096) % 4 = 0 then (r / 32) % (last + 1) else last
  if s.ended then (if r % 4 = 0 then .commit m else if r % 4 = 1 then .write w
    else if r % 4 = 2 then .finish q else .purge)
  else if (s.running last).isNone then
    (if r % 4 = 0 then .commit m else if r % 4 = 1 then .write w else .boot)
  else
    match r % 24 with
    | 0 => .crash q
    | 1 | 2 => .decide q ((r / 32) % 2)
    | 3 | 4 | 5 | 6 => .start q ((r / 32) % c.tasks)
    | 7 | 8 | 9 | 10 => .write w
    | 11 | 12 | 13 => .commit m
    | 14 => .lose k
    | 15 | 16 => .sweep q
    | 17 => if (r / 32) % 3 = 0 then .boot else .start q ((r / 32) % c.tasks)
    | 18 => if (r / 32) % 8 = 0 then .abandon q else .abandon (q - 1)
    | _ => .finish q

def walk (c : Recovery.Config) (seed len : Nat) : List Recovery.Event :=
  let rec go : Nat → Nat → Recovery.Sys → List Recovery.Event
    | 0, _, _ => []
    | k + 1, r, s =>
      let r' := lcg r
      let e := pick c s (r' / 65536)
      e :: go k r' (e.step c s)
  go len seed Recovery.Sys.init

def walks : List String :=
  (List.range 60).map fun i =>
    let c : Recovery.Config := { tasks := 2 + i % 2 }
    recTraceJson s!"recovery-walk-{i}" c (walk c (i * 6007 + 11) 60)

def scripted : List String :=
  let c := Recovery.Necessity.shipping
  [ recTraceJson "recovery-redecide" c Recovery.Necessity.redecideRun,
    recTraceJson "recovery-zombie" c Recovery.Necessity.zombieRun,
    recTraceJson "recovery-sweep" c Recovery.Necessity.sweepRun,
    recTraceJson "recovery-finish-sweep" c
      [.boot, .decide 0 1, .start 0 0, .start 0 0, .write 0, .write 1, .commit 1, .commit 0,
        .start 0 1, .write 2, .crash 0, .commit 2, .boot, .start 1 1, .write 3, .sweep 1, .finish 1,
        .sweep 1, .purge],
    recTraceJson "recovery-takeover" c Recovery.Necessity.takeoverRun,
    recTraceJson "recovery-replaced-purge" c Recovery.Necessity.replacedPurgeRun,
    recTraceJson "recovery-forgotten" c Recovery.Necessity.forgottenRun ]

end Rec

/-! ## Write walks -/

namespace Wr

open Write

def eventJson : Write.Event → String
  | .start t => jobj [("event", jstr "start"), ("task", jnat t)]
  | .write r => jobj [("event", jstr "write"), ("run", jnat r)]
  | .commit r => jobj [("event", jstr "commit"), ("run", jnat r)]
  | .lose r => jobj [("event", jstr "lose"), ("run", jnat r)]
  | .rerun => jobj [("event", jstr "rerun")]
  | .fail => jobj [("event", jstr "fail")]
  | .other b => jobj [("event", jstr "other"), ("replaces", jbool b)]
  | .begin => jobj [("event", jstr "begin")]
  | .publish o => jobj [("event", jstr "publish"), ("outcome", jstr o.name)]
  | .cleanup => jobj [("event", jstr "cleanup")]

def fileJson (f : File) : String := jnats [f.task, f.attempt, f.part]

def entryJson : Entry → String
  | .other => jstr "other"
  | .file f => fileJson f

/-- The view is what a reader of the target sees; `version` counts its commits. -/
def sysJson (c : Write.Config) (s : Write.Sys) : String :=
  jobj [("phase", jstr s.phase.name),
    ("markers", jarr (s.markers.map fun (t, a, n) => jnats [t, a, n])),
    ("store", jarr (s.store.map fun (f, w) => jarr [fileJson f, jnat w])),
    ("version", jnat s.log.length), ("commits", jnat (s.log.countP Commit.isMine)),
    ("view", jarr ((view c.mode s.log).map entryJson))]

def writeTraceJson (name : String) (c : Write.Config) (events : List Write.Event) : String :=
  let (_, steps) := events.foldl (init := (Write.Sys.init, ([] : List String))) fun (s, acc) e =>
    let (ok, s') := e.apply c s
    (s', acc ++ [jobj [("event", eventJson e), ("accepted", jbool ok), ("state", sysJson c s')]])
  jobj [("name", jstr name), ("mode", jstr c.mode.name), ("tasks", jnat c.tasks),
    ("steps", jarr steps)]

/-- Pick the next event from the state and a random number: mostly one that makes progress. -/
def pick (c : Write.Config) (s : Write.Sys) (r : Nat) : Write.Event :=
  let k := (r / 32) % (max s.runs.length 1)
  let busy := (s.runs.findIdx? fun x => x.alive && !x.done).getD k
  let open? := ((List.range c.tasks).find? fun t => (s.marker t).isNone).getD ((r / 32) % c.tasks)
  let o : Outcome := match (r / 32) % 8 with
    | 0 | 1 => .answerLost
    | 2 | 3 => .requestLost
    | 4 => .refused
    | _ => .answered
  if s.phase = .running then
    match r % 24 with
    | 0 | 1 | 2 | 3 | 4 => .start open?
    | 5 | 6 | 7 | 8 => .write busy
    | 9 => .write k
    | 10 | 11 | 12 | 13 => .commit busy
    | 14 => .commit k
    | 15 => .lose k
    | 16 => if (r / 32) % 3 = 0 then .rerun else .begin
    | 17 => if (r / 32) % 6 = 0 then .fail else .begin
    | 18 => .other ((r / 32) % 2 = 0)
    | 19 => .cleanup
    | 20 => .publish o
    | _ => .begin
  else
    match r % 12 with
    | 0 | 1 | 2 => .write k
    | 3 => .commit k
    | 4 => .other ((r / 32) % 2 = 0)
    | 5 | 6 => .cleanup
    | 7 => if (r / 32) % 2 = 0 then .rerun else .fail
    | 8 => .start open?
    | _ => .publish o

def walk (c : Write.Config) (seed len : Nat) : List Write.Event :=
  let rec go : Nat → Nat → Write.Sys → List Write.Event
    | 0, _, _ => []
    | k + 1, r, s =>
      let r' := lcg r
      let e := pick c s (r' / 65536)
      e :: go k r' (e.step c s)
  go len seed Write.Sys.init

def walks : List String :=
  [Mode.append, .replace].flatMap fun m =>
    (List.range 60).map fun i =>
      let c : Write.Config := { tasks := 1 + i % 3, mode := m }
      writeTraceJson s!"write-walk-{m.name}-{i}" c (walk c (i * 7001 + 13) 40)

def scripted : List String :=
  [Mode.append, .replace].flatMap fun m =>
    let c : Write.Config := { Necessity.append1 with mode := m }
    [ writeTraceJson s!"write-late-{m.name}" c Necessity.lateRun,
      writeTraceJson s!"write-two-attempts-{m.name}" c Necessity.twoAttemptsRun,
      writeTraceJson s!"write-lost-answer-cleanup-{m.name}" c Necessity.lostAnswerCleanupRun,
      writeTraceJson s!"write-resend-{m.name}" c Necessity.resendRun,
      writeTraceJson s!"write-concurrent-{m.name}" c Necessity.concurrentRun,
      writeTraceJson s!"write-duplicate-commit-{m.name}" c
        [.start 0, .write 0, .write 0, .commit 0, .commit 0, .lose 0, .commit 0, .begin, .fail,
          .publish .answered, .publish .answered, .cleanup],
      writeTraceJson s!"write-rerun-{m.name}" c
        [.start 0, .write 0, .commit 0, .start 0, .rerun, .start 0, .write 1, .commit 1, .write 1,
          .cleanup, .begin, .write 1, .commit 1, .publish .answered, .cleanup],
      writeTraceJson s!"write-cancel-{m.name}" c
        [.start 0, .write 0, .fail, .cleanup, .write 0, .commit 0, .begin, .publish .answered,
          .cleanup],
      writeTraceJson s!"write-lost-request-{m.name}" c
        [.start 0, .commit 0, .begin, .publish .requestLost, .other false, .cleanup,
          .publish .answered, .cleanup],
      writeTraceJson s!"write-refused-{m.name}" c
        [.start 0, .write 0, .commit 0, .begin, .publish .requestLost, .cleanup, .publish .refused,
          .publish .answered, .cleanup],
      writeTraceJson s!"write-landed-then-refused-{m.name}" c
        [.start 0, .write 0, .commit 0, .begin, .publish .answerLost, .publish .refused,
          .cleanup] ]

end Wr

/-! ## Walks of a write whose coordinator is replaced -/

namespace Take

open WriteTakeover

def eventJson : WriteTakeover.Event → String
  | .write f => jobj [("event", jstr "write"), ("file", Wr.fileJson f)]
  | .commit t a n =>
    jobj [("event", jstr "commit"), ("task", jnat t), ("attempt", jnat a), ("files", jnat n)]
  | .publish => jobj [("event", jstr "publish")]
  | .fail => jobj [("event", jstr "fail")]
  | .send => jobj [("event", jstr "send")]
  | .other b => jobj [("event", jstr "other"), ("replaces", jbool b)]
  | .forget n => jobj [("event", jstr "forget"), ("commits", jnat n)]
  | .cleanup => jobj [("event", jstr "cleanup")]

def decisionJson : Option Decision → String
  | none => jstr "none"
  | some .fail => jstr "fail"
  | some (.publish b) => jnat b

def sysJson (c : WriteTakeover.Config) (s : WriteTakeover.Sys) : String :=
  jobj [("decision", decisionJson s.decision),
    ("markers", jarr (s.markers.map fun (t, a, n) => jnats [t, a, n])),
    ("store", jarr (s.store.map Wr.fileJson)),
    ("version", jnat s.log.length), ("commits", jnat (s.log.countP Write.Commit.isMine)),
    ("refused", jbool (s.refused c)), ("forgotten", jnat s.forgotten),
    ("view", jarr ((Write.view c.mode s.log).map Wr.entryJson))]

def traceJson (name : String) (c : WriteTakeover.Config) (events : List WriteTakeover.Event) :
    String :=
  let (_, steps) := events.foldl (init := (WriteTakeover.Sys.init, ([] : List String)))
    fun (s, acc) e =>
      let (ok, s') := e.apply c s
      (s', acc ++ [jobj [("event", eventJson e), ("accepted", jbool ok), ("state", sysJson c s')]])
  jobj [("name", jstr name), ("mode", jstr c.mode.name), ("tasks", jnat c.tasks),
    ("steps", jarr steps)]

/-- Attempts are numbered by task, so that no two tasks share one. -/
def pick (c : WriteTakeover.Config) (s : WriteTakeover.Sys) (r : Nat) : WriteTakeover.Event :=
  let q := r / 32
  let t := ((List.range c.tasks).find? fun t => (s.marker t).isNone).getD (q % c.tasks)
  let a := t + c.tasks * (q / 8 % 2)
  let has := (s.store.filter fun f => f.attempt = a).length
  match r % 16 with
  | 0 | 1 | 2 => .write ⟨t, a, has⟩
  | 3 | 4 | 5 | 6 => .commit t a has
  | 7 => if q % 4 = 3 then .forget (q / 4 % 4) else .other (q % 2 = 0)
  | 8 | 9 => .cleanup
  | 10 => if q % 3 = 0 then .fail else .publish
  | 11 | 12 => .publish
  | _ => .send

def walk (c : WriteTakeover.Config) (seed len : Nat) : List WriteTakeover.Event :=
  let rec go : Nat → Nat → WriteTakeover.Sys → List WriteTakeover.Event
    | 0, _, _ => []
    | k + 1, r, s =>
      let r' := lcg r
      let e := pick c s (r' / 65536)
      e :: go k r' (e.step c s)
  go len seed WriteTakeover.Sys.init

def walks : List String :=
  [Write.Mode.append, .replace].flatMap fun m =>
    (List.range 60).map fun i =>
      let c : WriteTakeover.Config := { tasks := 1 + i % 3, mode := m }
      traceJson s!"takeover-walk-{m.name}-{i}" c (walk c (i * 7919 + 17) 40)

def scripted : List String :=
  [Write.Mode.append, .replace].flatMap fun m =>
    let c : WriteTakeover.Config := { tasks := 1, mode := m }
    [ traceJson s!"takeover-two-sends-{m.name}" c Necessity.twoSends,
      traceJson s!"takeover-fail-meanwhile-{m.name}" c Necessity.failMeanwhile,
      traceJson s!"takeover-send-after-forgotten-{m.name}" c Necessity.sendAfterForgotten,
      traceJson s!"takeover-forgotten-before-{m.name}" c
        [.other false, .other true, .write ⟨0, 0, 0⟩, .commit 0 0 1, .publish, .forget 2, .send,
          .cleanup, .send],
      traceJson s!"takeover-late-attempt-{m.name}" c
        [.write ⟨0, 0, 0⟩, .write ⟨0, 1, 0⟩, .commit 0 1 1, .commit 0 0 1, .publish, .cleanup, .send,
          .cleanup, .send, .fail, .cleanup],
      traceJson s!"takeover-other-between-{m.name}" c
        [.write ⟨0, 0, 0⟩, .commit 0 0 1, .publish, .other false, .send, .cleanup, .send, .cleanup],
      traceJson s!"takeover-other-after-{m.name}" c
        [.write ⟨0, 0, 0⟩, .commit 0 0 1, .publish, .send, .other false, .send, .cleanup] ]

end Take

def fixture : String :=
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe exchange-traces (do not edit by hand)\",\n" ++
  "  \"walks\": " ++ jarrayLines (scripted ++ walks) ++ ",\n" ++
  "  \"replans\": " ++ jarrayLines replans ++ ",\n" ++
  "  \"joinSplits\": " ++ jarrayLines joinSplits ++ ",\n" ++
  "  \"recoveries\": " ++ jarrayLines (Rec.scripted ++ Rec.walks) ++ ",\n" ++
  "  \"writes\": " ++ jarrayLines (Wr.scripted ++ Wr.walks) ++ ",\n" ++
  "  \"takeovers\": " ++ jarrayLines (Take.scripted ++ Take.walks) ++ "\n" ++
  "}\n"

end Wvlet.Exchange.Traces
