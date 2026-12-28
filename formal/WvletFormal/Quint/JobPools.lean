/-
Licensed under the Apache License, Version 2.0.

Replays a trace of `formal/quint/JobPools.qnt`: each task's launches on `JobQueue/Launch.lean`, and the
line for the pool on `JobQueue/Placement.lean`. Agreement on sampled traces, not a proof.

`Launch` has no process that the server lost sight of. A lease that ends by mistake is replayed as
the end of the task, which `Launch.finish` and `Launch.exited` are too.
-/
import WvletFormal.JobQueue.Launch
import WvletFormal.JobQueue.Placement
import WvletFormal.Quint.Itf

namespace Wvlet.Quint.JobPools

open Lean (Json)
open Wvlet.JobQueue

/-- `MaxLaunches` of the spec, and a deadline that `expire` passes. Others may read the codes, as in
the modules whose traces are replayed. -/
def config : Launch.Config := { timeout := 0, maxLaunches := 2, exposed := true }

def fleet : Placement.Fleet :=
  { machine := fun _ => { cpus := 1, memory := 1, queriers := 1 }, live := fun _ => true }

def taskOf (id : Nat) : Placement.Task := { id, cpus := 1, memory := 1, alone := false, machines := [0] }

structure Replay where
  tasks : List Launch.State := [{}, {}]
  line : Placement.State := { waiting := [taskOf 0, taskOf 1], running := [] }
  seen : List String := []

def Replay.task (r : Replay) (t : Nat) : Launch.State := r.tasks[t]?.getD {}

/-- Changes task `t`, and its place in the line when it went back there or ended. -/
def Replay.set (r : Replay) (name : String) (t : Nat) (s : Launch.State) : Replay :=
  let line := match s.phase with
    | .waiting => Placement.giveBack t r.line
    | .ended => Placement.remove t r.line
    | _ => r.line
  { r with tasks := r.tasks.set t s, line, seen := name :: r.seen }

def bool (j : Json) : Result Bool := j.getBool?

def jobOf (s : State) (t : Nat) : Result Json := do valueAt (← s.var "jobs") (int t)

def ids (j : Json) : Result (List Nat) := do (← set j).mapM nat

/-- Whether querier `id` still asks in `s`, in this phase. -/
def isIn (s : State) (id : Nat) (phase : String) : Result Bool := do
  (← set (← s.var "queriers")).anyM fun q => do
    pure ((← nat (← field q "id")) = id ∧ (← str (← field q "phase")) = phase)

def said (accepted : Bool) (name : String) : String := if accepted then name else name ++ " refused"

def step (r : Replay) (b : State) : Result Replay := do
  let c := config
  let querier := do
    let q ← b.pick "q"
    pure (← nat (← field q "task"), ← nat (← field q "attempt"), ← nat (← field q "id"))
  -- An answer that got lost tells nothing about what the server decided
  let agreeOn (what : String) (id : Nat) (phase : String) (accepted : Bool) : Result Unit := do
    if !(← bool (← b.pick "isLost")) ∧ (← isIn b id phase) != accepted then
      throw s!"The spec {if accepted then "refuses" else "accepts"} the {what} of {id}, and Lean doesn't"
  match ← b.action with
  | "place" =>
    let t ← nat (← b.pick "t")
    match Placement.startNext fleet r.line with
    | some ((next, _), line) =>
      if next.id != t then throw s!"The spec places task {t}, and Lean doesn't: it places {next.id}"
      pure ({ r with line }.set "launch" t (Launch.launch c 0 (r.task t)))
    | none => throw s!"The spec places task {t}, and Lean doesn't"
  | "requestFails" =>
    let l ← b.pick "r"
    let t ← nat (← field l "task")
    pure (r.set "failed" t (Launch.failed c (← nat (← field l "attempt")) (r.task t)))
  | "expire" =>
    let t ← nat (← b.pick "t")
    pure (r.set "expire" t (Launch.expire c 1 (r.task t)))
  | "check" | "loseLease" =>
    let t ← nat (← b.pick "t")
    let s := r.task t
    if s.phase = .running then
      match s.holder with
      | some p => pure (r.set "exited" t (Launch.exited p s))
      | none => throw "A running task without a process"
    -- Lean ended it when a second process showed the code
    else if s.phase = .ended then pure r
    else pure (r.set "failed" t (Launch.failed c s.attempt s))
  | "claim" =>
    let (t, attempt, id) ← querier
    let (ok, s) := Launch.claim c 0 attempt id (r.task t)
    agreeOn "claim" id "claimed" ok
    pure (r.set (said ok "claim") t s)
  | "start" =>
    let (t, attempt, id) ← querier
    let (ok, s) := Launch.start attempt id (r.task t)
    agreeOn "start" id "running" ok
    pure (r.set (said ok "start") t s)
  | "report" =>
    let (t, attempt, id) ← querier
    -- `Launch` lets only the holder's reports come this far
    if (r.task t).holder = some id then pure (r.set "finish" t (Launch.finish attempt (r.task t)))
    else pure r
  | "cancel" =>
    let t ← nat (← b.pick "t")
    pure (r.set "cancel" t (Launch.cancel (r.task t)))
  | "boot" =>
    let tasks := r.tasks.map Launch.restart
    let numbered := tasks.zipIdx
    let inPhase (p : Launch.State → Bool) := (numbered.filter (p ·.1)).map (taskOf ·.2)
    let line : Placement.State :=
      { waiting := inPhase (·.phase = .waiting), running := (inPhase (·.phase = .running)).map (·, 0) }
    pure { r with tasks, line, seen := "restart" :: r.seen }
  | "request" | "stop" | "commandEnds" | "heartbeat" | "die" => pure r
  | other => throw s!"An action this check doesn't know: {other}"

/-- What both must say about the tasks and the line. -/
def agree (r : Replay) (s : State) : Result Unit := do
  let isUp ← bool (← s.var "isUp")
  let placed ← ids (← s.var "placed")
  for t in [0, 1] do
    let job ← jobOf s t
    let lean := r.task t
    let state ← str (← field job "state")
    let contested ← bool (← field job "contested")
    let expected := match state with
      | "QUEUED" => if placed.contains t then "launching" else "waiting"
      | "RUNNING" => if contested then "ended" else "running"
      | _ => "ended"
    let found := match lean.phase with
      | .waiting => "waiting" | .launching _ => "launching" | .running => "running" | .ended => "ended"
    -- While the server is down, its memory is gone, and Lean restarts in one step
    if found != expected ∧ (isUp ∨ found != "launching") then
      throw s!"Task {t} is {state}, and Lean doesn't agree: {found}"
    if lean.attempt != (← nat (← field job "attempt")) then throw s!"The attempts of task {t} differ"
    if found != "ended" ∧ lean.claimed.toList != (← ids (← field job "claimed")) then
      throw s!"The claims of task {t} differ"
    if lean.holder.toList != (← ids (← field job "querier")) then throw s!"The queriers of task {t} differ"

/-- What traces must cover between them, or the check says little. -/
def required : List String :=
  ["launch", "failed", "expire", "claim", "claim refused", "start", "start refused", "finish", "exited",
    "cancel", "restart"]

def check (text : String) : Result (List String) := do
  match ← states text "jobs" with
  | [] => throw "An empty trace"
  | first :: rest =>
    let mut r : Replay := {}
    agree r first
    let mut n := 1
    for s in rest do
      let located (e : String) := s!"step {n}, {(s.action.toOption).getD "?"}: {e}"
      r ← (step r s).mapError located
      (agree r s).mapError located
      n := n + 1
    pure r.seen

end Wvlet.Quint.JobPools
