/-
Licensed under the Apache License, Version 2.0.

Replays a trace of `formal/quint/ClusterLifecycle.qnt` on `Exchange/Recovery.lean`: whether both
agree on which attempts start, commit, and end the query. Agreement on sampled traces, not a proof.

`Recovery` has one stage, and the spec two tasks in two stages, so each task is replayed as a stage
of one task. The result is the last task's: for the other one, a delivery only ends the query.

A trace is replayed until its query ended. `Recovery` lets a zombie commit afterwards, which the
spec leaves out.
-/
import WvletFormal.Exchange.Recovery
import WvletFormal.Quint.Itf

namespace Wvlet.Quint.Cluster

open Lean (Json)
open Wvlet.Exchange.Recovery

def config : Config := { tasks := 1 }

structure Replay where
  sys : Sys := Sys.init
  /-- Accepted events, the latest first. -/
  events : List Event := []
  /-- The spec's attempts, in the order of `sys.runs`. -/
  attempts : List Json := []
  /-- What was replayed, to see that the traces cover the model. -/
  seen : List String := []

def Replay.apply (r : Replay) (name : String) (e : Event) : Result Replay :=
  match e.apply config r.sys with
  | (true, s) => pure { r with sys := s, events := e :: r.events, seen := name :: r.seen }
  | (false, _) => throw s!"Lean refuses {name}"

/-- The coordinator that runs the query. -/
def Replay.coord (r : Replay) : Nat := r.sys.coords.length - 1

def Replay.indexOf (r : Replay) (attempt : Json) : Result Nat :=
  match r.attempts.findIdx? (· == attempt) with
  | some i => pure i
  | none => throw s!"Lean never started {attempt.compress}"

/-- `events`, the latest first, with `e` right before the commit that set the marker. -/
def beforeCommit (e : Event) (events : List Event) : Option (List Event) :=
  let isCommit : Event → Bool := fun | .commit _ => true | _ => false
  match events.reverse.findIdx? isCommit with
  | some i => some ((events.reverse.take i ++ e :: events.reverse.drop i).reverse)
  | none => none

/-- Starts an attempt. `Recovery` starts none for a task that committed, but the server may not know
of the commit yet. Such a start changes nothing the commit reads, so it is replayed before it. -/
def Replay.start (r : Replay) (attempt : Json) : Result Replay := do
  let e := Event.start r.coord 0
  let started ←
    if (r.sys.marker 0).isNone then r.apply "start" e
    else match beforeCommit e r.events with
      | none => throw "A marker without a commit"
      | some events =>
        let all ← events.reverse.foldlM (fun (x : Replay) e => x.apply "" e) {}
        if all.sys.markers = r.sys.markers ∧ all.sys.coords.length = r.sys.coords.length then
          pure { r with sys := all.sys, events := events, seen := "start after an unseen commit" :: r.seen }
        else throw "A start before the commit changes the commit"
  -- A new coordinator counts from the start again, so only the epoch tells its attempts apart
  let id := (← nat (← field attempt "epoch"), (← nat (← field attempt "n")) - 1)
  if started.sys.runs.getLast?.map (·.id) != some id then
    throw s!"Lean gives {attempt.compress} another id: {repr (started.sys.runs.getLast?.map (·.id))}"
  pure { started with attempts := r.attempts ++ [attempt] }

/-- The attempts of `task` that worker `w` runs in `phase`. -/
def runsIn (s : State) (w : Json) (task : Nat) (phase : String) : Result (List Json) := do
  let runs ← set (← field (← valueAt (← s.var "workers") w) "runs")
  let mine ← runs.filterM fun r => do
    pure ((← nat (← field (← field r "attempt") "task")) = task ∧ (← str (← field r "phase")) = phase)
  mine.mapM (field · "attempt")

/-- The attempt of `task` whose run on the picked worker went to `phase`. -/
def moved (a b : State) (task : Nat) (phase : String) : Result (Option Json) := do
  let w ← b.pick "w"
  let before ← runsIn a w task phase
  pure ((← runsIn b w task phase).find? (!before.contains ·))

def markerOf (s : State) (task : Nat) : Result (Option Json) := do
  pure (← set (← valueAt (← s.var "marker") (int task))).head?

def step (task : Nat) (r : Replay) (a b : State) : Result Replay := do
  match ← b.action with
  | "terminate" | "crash" =>
    if (← str (← field (← a.var "server") "query")) = "running" then r.apply "crash" (.crash r.coord)
    else pure r
  | "resume" => r.apply "boot" .boot
  | "lease" =>
    let attempts (s : State) := do nat (← valueAt (← field (← s.var "server") "attempts") (int task))
    if (← attempts a) = (← attempts b) then pure r
    else match ← set (← valueAt (← field (← b.var "server") "current") (int task)) with
      | [c] => r.start (← field c "attempt")
      | _ => throw "A lease without an attempt"
  | "write" | "writeSurely" =>
    match ← moved a b task "written" with
    | some x => r.apply "write" (.write (← r.indexOf x))
    | none => pure r
  | "commit" =>
    match ← moved a b task "committed" with
    | none => pure r
    | some x =>
      let e := Event.commit (← r.indexOf x)
      let won := (← markerOf b task) == some x
      if (e.apply config r.sys).1 != won then
        throw s!"The spec {if won then "commits" else "refuses"} {x.compress}, and Lean doesn't"
      if won then r.apply "commit" e
      else pure { r with seen := "commit refused" :: r.seen }
  | "die" =>
    let me ← valueAt (← a.var "workers") (← b.pick "w")
    let runs ← (← set (← field me "runs")).mapM (field · "attempt")
    let gone := runs ++ (← set (← field me "lease")) ++ (← set (← field me "unanswered"))
    let mine ← gone.filterM fun x => do pure ((← nat (← field x "task")) = task)
    mine.foldlM (fun r x => do r.apply "lose" (.lose (← r.indexOf x))) r
  | "deliver" =>
    if task = 1 then r.apply "finish" (.finish r.coord) else r.apply "abandon" (.abandon r.coord)
  | "failWithoutWorkers" => r.apply "abandon" (.abandon r.coord)
  -- Heartbeats, registration, leases on their way, and reports aren't in `Recovery`
  | "exit" | "boot" | "expire" | "loseLive" | "heartbeat" | "applyAnswer" | "register"
  | "failToRegister" | "loseLease" | "repeatLease" | "start" | "abandon" | "report" => pure r
  | other => throw s!"An action this check doesn't know: {other}"

/-- What both must say about the store. -/
def agree (task : Nat) (r : Replay) (s : State) : Result Unit := do
  let marker := (r.sys.marker 0).bind fun id =>
    (r.sys.runs.findIdx? (·.id == id)).bind (r.attempts[·]?)
  let expected ← markerOf s task
  if marker != expected then
    throw s!"The markers differ: {repr (marker.map (·.compress))} and {repr (expected.map (·.compress))}"
  if r.sys.coords.length != (← nat (← s.var "epoch")) + 1 then throw "The epochs differ"
  if r.sys.ended != ((← str (← s.var "outcome")) != "pending") then throw "One of them ended the query"
  if task = 1 ∧ r.sys.results.length != (← nat (← s.var "delivered")) then throw "The results differ"

/-- Replays `task`, and returns what the trace covered. -/
def replay (trace : List State) (task : Nat) : Result (List String) := do
  match trace with
  | [] => throw "An empty trace"
  | first :: rest =>
    -- Only the first coordinator plans the stage. Later ones read its decision
    let mut r ← (← ({} : Replay).apply "boot" .boot).apply "decide" (.decide 0 0)
    agree task r first
    let mut before := first
    let mut n := 1
    for s in rest do
      if r.sys.ended then break
      let located (e : String) := s!"task {task}, step {n}, {(s.action.toOption).getD "?"}: {e}"
      r ← (step task r before s).mapError located
      (agree task r s).mapError located
      before := s
      n := n + 1
    pure r.seen

/-- What traces must cover between them, or the check says little. -/
def required : List String :=
  ["boot", "crash", "start", "start after an unseen commit", "write", "commit", "commit refused",
    "lose", "finish", "abandon"]

def check (text : String) : Result (List String) := do
  let trace ← states text "marker"
  pure ((← replay trace 0) ++ (← replay trace 1))

end Wvlet.Quint.Cluster
