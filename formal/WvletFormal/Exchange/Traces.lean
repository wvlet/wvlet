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
-/
import WvletFormal.Exchange.Necessity
import WvletFormal.Exchange.Replan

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

def fixture : String :=
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe exchange-traces (do not edit by hand)\",\n" ++
  "  \"walks\": " ++ jarrayLines (scripted ++ walks) ++ ",\n" ++
  "  \"replans\": " ++ jarrayLines replans ++ "\n" ++
  "}\n"

end Wvlet.Exchange.Traces
