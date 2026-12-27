/-
Licensed under the Apache License, Version 2.0.

Conformance traces of flow run ownership, replayed by `FlowRunStoreSuite` against every
`FlowRunStore`.
-/
import WvletFormal.FlowRun.Ownership

namespace Wvlet.FlowRun.Traces

open Wvlet.FlowRun

private def jstr (s : String) : String := "\"" ++ s ++ "\""
private def jbool (b : Bool) : String := if b then "true" else "false"
private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"
private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"
private def jlines (items : List String) : String :=
  "[\n" ++ ",\n".intercalate (items.map ("    " ++ ·)) ++ "\n  ]"

private def jowner (o : Option Nat) : List (String × String) :=
  (o.map fun n => ("owner", toString n)).toList

private def jrun (r : Run) : String :=
  jobj (jowner r.owner ++
    [("running", jbool r.running), ("fresh", jbool r.fresh), ("body", toString r.body)])

/-- What a process does. Executions 1 to 3 each keep the record they read last. -/
inductive Act where
  /-- Reads the run, to start from what it sees -/
  | read (p : Nat)
  | start (p : Nat)
  /-- Records a snapshot, or the end of the run -/
  | save (p : Nat) (running : Bool)
  | refresh (p : Nat) (fresh : Bool)
  /-- Marks the run that `p` read as failed, under an id of its own -/
  | sweep (p : Nat)
  /-- A record without an owner, as an older version leaves one -/
  | legacy (running : Bool)
  | delete

structure World where
  store : Store
  seen : List (Nat × Store)
  step : Nat

def World.seenBy (w : World) (p : Nat) : Store :=
  ((w.seen.find? (·.1 == p)).map (·.2)).getD none

/-- The id a sweep at this step takes the run under; no execution has it. -/
def sweeper (step : Nat) : Nat := 100 + step

def act (w : World) (a : Act) : String × World :=
  let next := { w with step := w.step + 1 }
  let doOp (fields : List (String × String)) (op : Op) (new : Option Run) : String × World :=
    let (ok, s) := op.apply w.store
    (jobj (fields ++ (new.map fun r => ("record", jrun r)).toList ++
      [("applied", jbool ok)] ++ (s.map fun r => ("after", jrun r)).toList), { next with store := s })
  match a with
  | .read p =>
    (jobj ([("op", jstr "read"), ("process", toString p)] ++
      (w.store.map fun r => ("after", jrun r)).toList),
      { next with seen := (p, w.store) :: w.seen })
  | .start p =>
    let r : Run := ⟨some p, true, true, w.step⟩
    doOp [("op", jstr "start"), ("process", toString p)] (.start (w.seenBy p) r) (some r)
  | .save p running =>
    let r : Run := ⟨some p, running, running, w.step⟩
    doOp [("op", jstr "save")] (.save r) (some r)
  | .refresh p fresh =>
    doOp [("op", jstr "refresh"), ("owner", toString p), ("fresh", jbool fresh)]
      (.refresh (some p) fresh) none
  | .sweep p =>
    let r : Run := ⟨some (sweeper w.step), false, false, w.step⟩
    doOp [("op", jstr "start"), ("process", toString p)] (.start (w.seenBy p) r) (some r)
  | .legacy running =>
    let r : Run := ⟨none, running, false, w.step⟩
    doOp [("op", jstr "save")] (.save r) (some r)
  | .delete => doOp [("op", jstr "delete")] .delete none

def runActs : List Act → World → List String
  | [], _ => []
  | a :: as, w =>
    let (json, w') := act w a
    json :: runActs as w'

def traceOf (name : String) (acts : List Act) : String :=
  jobj [("name", jstr name), ("steps", jarr (runActs acts ⟨none, [], 1⟩))]

def named : List (String × List Act) := [
  ("pause, takeover, wake-up", [.start 1, .save 1 true, .refresh 1 false, .read 2, .start 2,
    .save 1 true, .refresh 1 true, .save 2 true, .save 1 false, .save 2 false, .save 1 true]),
  ("pause and wake-up without a takeover", [.start 1, .refresh 1 false, .save 1 true, .read 2,
    .start 2, .save 1 false]),
  ("pause, sweep, wake-up", [.start 1, .refresh 1 false, .read 2, .sweep 2, .save 1 true,
    .refresh 1 true, .read 3, .start 3, .save 1 false, .save 3 false]),
  ("wake-up between a sweep's read and its write", [.start 1, .refresh 1 false, .read 2,
    .refresh 1 true, .sweep 2, .save 1 false, .sweep 2]),
  ("two resumes of one run", [.start 1, .save 1 false, .read 2, .read 3, .start 2, .start 3,
    .save 3 true, .save 2 false, .start 3]),
  ("deleted while paused", [.start 1, .refresh 1 false, .read 2, .delete, .save 1 true,
    .refresh 1 true, .start 2]),
  ("a record without an owner", [.legacy true, .read 1, .start 1, .legacy false, .save 1 false,
    .read 2, .start 2]),
  ("a start whose answer was lost", [.start 1, .start 1, .save 1 false])]

/-- A linear congruential generator, so the fixture is the same on every machine. -/
def nextRandom (r : Nat) : Nat := (r * 1103515245 + 12345) % 2147483648

def randomAct (r : Nat) : Act :=
  let k := r / 65536
  let p := k % 3 + 1
  match k / 3 % 16 with
  | 0 | 1 | 2 => .read p
  | 3 | 4 | 5 => .start p
  | 6 | 7 => .save p true
  | 8 => .save p false
  | 9 | 10 | 11 => .refresh p false
  | 12 => .refresh p true
  | 13 => .sweep p
  | 14 => .legacy (k / 48 % 2 == 0)
  | _ => .delete

def randomActs : Nat → Nat → List Act
  | 0, _ => []
  | n + 1, r => randomAct r :: randomActs n (nextRandom r)

def fixture : String :=
  let random := (List.range 60).map fun i =>
    traceOf s!"generated {i}" (randomActs 25 (nextRandom (i * 104729 + 17)))
  "{\n  " ++ jstr "runs" ++ ": " ++
    jlines ((named.map fun (n, acts) => traceOf n acts) ++ random) ++ "\n}\n"

end Wvlet.FlowRun.Traces
