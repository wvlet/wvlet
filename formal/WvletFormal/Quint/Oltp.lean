/-
Licensed under the Apache License, Version 2.0.

Replays a trace of `formal/quint/OltpFailover.qnt`: the log's epochs on `Oltp/Epoch.lean`, and the
checks of commits on `Oltp/Commit.lean`. Agreement on sampled traces, not a proof.

A commit is its transaction's number in the logs of `Epoch`, and a write of the only key in those of
`Commit`. Lean's epoch 0, which starts with an empty log, isn't used.
-/
import WvletFormal.Oltp.Commit
import WvletFormal.Oltp.Epoch
import WvletFormal.Quint.Itf

namespace Wvlet.Quint.Oltp

open Lean (Json)
open Wvlet.Oltp

/-- The nodes and epochs of the spec's modules. -/
def nodes : List Nat := [0, 1, 2]
def epochs : List Nat := [1, 2, 3]

def quorums : Epoch.Quorums := Epoch.majority 3

/-- A transaction that reads the only key at version `rv`, and writes it. -/
def txn (rv : Nat) : Txn Unit Nat :=
  { iso := .ssi, rv, reads := fun _ => true, run := fun _ => [((), some 0)], dep := fun _ _ _ => rfl }

def accepts (log : List Nat) (rv : Nat) : Bool :=
  accept none (log.map fun n => [((), some n)]) (txn rv) [((), some 0)]

def bool (j : Json) : Result Bool := j.getBool?

/-- The transactions of a log, in order. -/
def logOf (j : Json) : Result (List Nat) := do
  (← j.getArr?).toList.mapM fun c => do nat (← field c "txn")

def writer (s : State) (e : Nat) : Result (Option Json) := do
  let ws ← s.var "writers"
  pure (valueAt ws (int e)).toOption

def writerOf (s : State) (e : Nat) : Result Json := do
  match ← writer s e with
  | some w => pure w
  | none => throw s!"No writer {e}"

structure Replay where
  sys : Epoch.Sys := Epoch.init
  seen : List String := []

/-- Takes a step that Lean must accept. -/
def Replay.take (r : Replay) (name what : String) (a : Epoch.Action) : Result Replay :=
  match Epoch.step quorums r.sys a with
  | some sys => pure { sys, seen := name :: r.seen }
  | none => throw s!"The spec {what}, and Lean doesn't"

/-- The step from state `a` of a trace to `b`. -/
def step (r : Replay) (a b : State) : Result Replay := do
  let epoch := do nat (← b.pick "e")
  match ← b.action with
  | "claim" => r.take "start" "starts an epoch" (.start (← epoch))
  | "seal" =>
    let e ← epoch
    let i ← nat (← b.pick "i")
    r.take "seal" s!"seals node {i} for epoch {e}" (.sealNode e i)
  | "recover" =>
    let e ← epoch
    let replied ← (← set (← field (← writerOf a e) "replies")).mapM fun x => do nat (← field x "node")
    let r ← r.take "recover" s!"recovers epoch {e}" (.recover e replied)
    pure (if (r.sys.base e).isEmpty then r else { r with seen := "recover commits" :: r.seen })
  | "deliver" =>
    let e ← epoch
    let i ← nat (← b.pick "i")
    let n ← nat (← field (← writerOf a e) "sent")
    let node := r.sys.node i
    -- The node has it already, and says so
    if node.epoch = e ∧ n ≤ node.log.length ∧ node.promised ≤ e then
      pure { r with seen := "deliver again" :: r.seen }
    else r.take "deliver" s!"lets node {i} take {n} commits of epoch {e}" (.deliver e i n)
  | "publish" =>
    let e ← epoch
    let w ← writerOf a e
    let took ← (← set (← field w "took")).mapM nat
    r.take "acknowledge" s!"acknowledges epoch {e}" (.ack e (← nat (← field w "sent")) took)
  | "commit" =>
    let e ← epoch
    let t ← nat (← b.pick "t")
    let log ← logOf (← field (← writerOf a e) "log")
    let rv ← nat (← field (← valueAt (← a.var "clients") (int t)) "read")
    let accepted := (← logOf (← field (← writerOf b e) "log")).length > log.length
    if accepts log rv != accepted then
      throw s!"The spec {if accepted then "accepts" else "refuses"} a commit of {t}, and Lean doesn't"
    if accepted then r.take "commit" s!"appends to epoch {e}" (.append e [t])
    else pure { r with seen := "commit refused" :: r.seen }
  | "sendGroup" | "giveUp" | "die" | "goDown" | "read" => pure r
  | other => throw s!"An action this check doesn't know: {other}"

/-- What both must say about the nodes and the writers' logs. -/
def agree (r : Replay) (s : State) : Result Unit := do
  for i in nodes do
    let n ← valueAt (← s.var "nodes") (int i)
    let lean := r.sys.node i
    if (lean.promised, lean.epoch, lean.log) !=
        (← nat (← field n "promised"), ← nat (← field n "epoch"), ← logOf (← field n "log")) then
      throw s!"Node {i} differs"
  for e in epochs do
    match ← writer s e with
    | none => pure ()
    | some w =>
      let log ← if ← bool (← field w "recovered") then some <$> logOf (← field w "log") else pure none
      if r.sys.wlog e != log then throw s!"The log of epoch {e} differs"

/-- What traces must cover between them, or the check says little. -/
def required : List String :=
  ["start", "seal", "recover", "recover commits", "deliver", "deliver again", "acknowledge", "commit",
    "commit refused"]

def check (text : String) : Result (List String) := do
  match ← states text "writers" with
  | [] => throw "An empty trace"
  | first :: rest =>
    let mut r : Replay := {}
    agree r first
    let mut last := first
    let mut n := 1
    for s in rest do
      let located (e : String) := s!"step {n}, {(s.action.toOption).getD "?"}: {e}"
      r ← (step r last s).mapError located
      (agree r s).mapError located
      last := s
      n := n + 1
    pure r.seen

end Wvlet.Quint.Oltp
