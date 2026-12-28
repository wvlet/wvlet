/-
Licensed under the Apache License, Version 2.0.

Replays a trace of `formal/quint/FlowRuns.qnt` on `FlowRun/Ownership.lean` (which starts, saves, and
lease refreshes of a run apply) and on `LogCatalog/Requests.lean` (which commits add rows). Agreement
on sampled traces, not a proof.
-/
import WvletFormal.FlowRun.Ownership
import WvletFormal.LogCatalog.Requests
import WvletFormal.Quint.Itf

namespace Wvlet.Quint.FlowRuns

open Lean (Json)
open Wvlet.FlowRun
open Wvlet.LogCatalog.Requests (accept)

structure Replay where
  store : Store := none
  /-- The commits, each with its stage and request. -/
  commits : List ((Nat × Nat) × Nat) := []
  /-- The stages that were saved. A save's place in it is its `body` in Lean. -/
  bodies : List Json := []
  seen : List String := []

def bool (j : Json) : Result Bool := j.getBool?

/-- The run with these stages, as Lean sees it. -/
def Replay.run (r : Replay) (owner : Nat) (running fresh : Bool) (stages : Json) : Replay × Run :=
  let bodies := if r.bodies.contains stages then r.bodies else r.bodies ++ [stages]
  ({ r with bodies }, ⟨some owner, running, fresh, bodies.idxOf stages⟩)

/-- A set of at most one record. -/
def Replay.recordOf (r : Replay) (records : Json) : Result (Replay × Store) := do
  match ← set records with
  | [] => pure (r, none)
  | x :: _ =>
    let (r, run) := r.run (← nat (← field x "owner")) (← bool (← field x "running"))
      (← bool (← field x "fresh")) (← field x "stages")
    pure (r, some run)

def Replay.apply (r : Replay) (name : String) (op : Op) (expected : Bool) : Result Replay :=
  let (ok, store) := op.apply r.store
  if ok != expected then
    throw s!"The spec {if expected then "accepts" else "refuses"} {name}, and Lean doesn't"
  else pure { r with store, seen := (if ok then name else name ++ " refused") :: r.seen }

def execution (s : State) (e : Json) : Result Json := do valueAt (← s.var "executions") e

def step (r : Replay) (a b : State) : Result Replay := do
  match ← b.action with
  | "start" =>
    let e ← b.pick "e"
    let after ← execution b e
    let (r, seen) ← r.recordOf (← field (← execution a e) "seen")
    let (r, new) := r.run (← nat e) true true (← field after "stages")
    r.apply "start" (.start seen new) ((← str (← field after "phase")) = "running")
  | "skip" =>
    let e ← b.pick "e"
    let (r, seen) ← r.recordOf (← field (← execution a e) "seen")
    let (r, new) := r.run (← nat e) false true (← field (← execution b e) "stages")
    r.apply "skip" (.start seen new) true
  | "attemptEnds" | "timeOut" =>
    let e ← b.pick "e"
    let after ← execution b e
    let phase ← str (← field after "phase")
    let (r, new) := r.run (← nat e) (phase != "done") true (← field after "stages")
    r.apply "save" (.save new) (phase != "lost")
  | "refresh" =>
    let e ← b.pick "e"
    r.apply "refresh" (.refresh (some (← nat e)) true)
      ((← str (← field (← execution b e) "phase")) = "running")
  | "expire" | "stall" =>
    r.apply "expire" (.refresh (r.store.bind (·.owner)) false) true
  | "commit" =>
    let x ← b.pick "a"
    let stage ← field x "stage"
    let me ← execution a (← field x "by")
    let request ← nat (← field (← valueAt (← field me "stages") stage) "request")
    let commits := accept 0 (r.commits.length + 1) r.commits (← nat stage, request)
    let name := if commits.length = r.commits.length then "commit refused" else "commit"
    pure { r with commits, seen := name :: r.seen }
  | "read" | "resumeFailed" | "launch" | "die" | "look" | "breaks" => pure r
  | other => throw s!"An action this check doesn't know: {other}"

/-- What both must say about the record and the log. -/
def agree (r : Replay) (s : State) : Result Replay := do
  let (r, expected) ← r.recordOf (← s.var "record")
  if r.store != expected then
    throw s!"The records differ: {repr r.store} and {repr expected}"
  let log ← (← set (← s.var "log")).mapM fun c => do
    pure (← nat (← field c "stage"), ← nat (← field c "request"))
  if log.length != r.commits.length || log.any (fun c => !(r.commits.map (·.1)).contains c) then
    throw s!"The logs differ: {repr r.commits} and {repr log}"
  pure r

/-- What traces must cover between them, or the check says little. -/
def required : List String :=
  ["start", "start refused", "skip", "save", "save refused", "refresh", "refresh refused", "expire",
    "commit", "commit refused"]

def check (text : String) : Result (List String) := do
  match ← states text "record" with
  | [] => throw "An empty trace"
  | first :: rest =>
    let mut r ← agree {} first
    let mut before := first
    let mut n := 1
    for s in rest do
      let located (e : String) := s!"step {n}, {(s.action.toOption).getD "?"}: {e}"
      r ← (do agree (← step r before s) s).mapError located
      before := s
      n := n + 1
    pure r.seen

end Wvlet.Quint.FlowRuns
