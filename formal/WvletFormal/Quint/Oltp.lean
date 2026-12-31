/-
Licensed under the Apache License, Version 2.0.

Replays a trace of `formal/quint/OltpFailover.qnt`: the log's epochs on `Oltp/Epoch.lean`, and the
checks of commits on `Oltp/Commit.lean`. Agreement on sampled traces, not a proof.

A commit is its transaction's number in the logs of `Epoch`, and a write of the only key in those of
`Commit`. Lean's epoch 0, which starts with an empty log, isn't used. Lean numbers every claim, and
the spec only those of writers, so `Replay.names` has Lean's number of each writer. Lean's node
3 k + i is disk k of the spec's node i.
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

def disk (node d : Nat) : Nat := 3 * d + node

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
  sys : Epoch.Sys := Epoch.init nodes
  names : List (Nat × Nat) := [(0, 0)]
  seen : List String := []

/-- Takes a step that Lean must accept. -/
def Replay.take (r : Replay) (name what : String) (a : Epoch.Action) : Result Replay :=
  match Epoch.step Epoch.majority r.sys a with
  | some sys => pure { r with sys, seen := name :: r.seen }
  | none => throw s!"The spec {what}, and Lean doesn't"

/-- Lean's number of the spec's writer `e`. -/
def Replay.lean (r : Replay) (e : Nat) : Result Nat :=
  match r.names.lookup e with
  | some n => pure n
  | none => throw s!"No claim of writer {e}"

/-- The disk that node `i` has in state `s`. -/
def diskOf (s : State) (i : Nat) : Result Nat := do
  pure (disk i (← nat (← field (← valueAt (← s.var "nodes") (int i)) "disk")))

/-- Every node's disk among the members `j`. -/
def membersOf (j : Json) : Result (List Nat) :=
  nodes.mapM fun i => do pure (disk i (← nat (← valueAt j (int i))))

/-- The disks that took the last group. -/
def tookOf (w : Json) : Result (List Nat) := do
  (← set (← field w "took")).mapM fun t => do
    pure (disk (← nat (← field t "node")) (← nat (← field t "disk")))

/-- The step from state `a` of a trace to `b`. -/
def step (r : Replay) (a b : State) : Result Replay := do
  let spec := do nat (← b.pick "e")
  let epoch := do r.lean (← spec)
  match ← b.action with
  | "claim" =>
    let n := r.sys.next
    let r ← r.take "start" "starts an epoch" (.start n)
    pure { r with names := (← spec, n) :: r.names }
  | "wipe" => pure { r with seen := "wipe" :: r.seen }
  | "admit" =>
    let w ← writerOf b (← spec)
    r.take "admit" "changes the members"
      (.admit (← epoch) (← membersOf (← field w "members")) (← nat (← field w "sent")) (← tookOf w))
  | "seal" =>
    let e ← epoch
    let i ← diskOf a (← nat (← b.pick "i"))
    r.take "seal" s!"seals node {i} for epoch {e}" (.sealNode e i)
  | "recover" =>
    let e ← epoch
    let w ← writerOf a (← spec)
    let members ← membersOf (← field w "members")
    let replied ← (← set (← field w "replies")).mapM fun x => do
      pure (members.getD (← nat (← field x "node")) 0)
    let r ← r.take "recover" s!"recovers epoch {e}" (.recover e replied)
    pure (if (r.sys.base e).isEmpty then r else { r with seen := "recover commits" :: r.seen })
  | "deliver" =>
    let e ← epoch
    let i ← diskOf a (← nat (← b.pick "i"))
    let n ← nat (← field (← writerOf a (← spec)) "sent")
    let node := r.sys.node i
    -- The node has it already, and says so
    if node.epoch = e ∧ n ≤ node.log.length ∧ node.promised ≤ e then
      pure { r with seen := "deliver again" :: r.seen }
    else r.take "deliver" s!"lets node {i} take {n} commits of epoch {e}" (.deliver e i n)
  | "publish" =>
    let e ← epoch
    let w ← writerOf a (← spec)
    let took ← tookOf w
    r.take "acknowledge" s!"acknowledges epoch {e}" (.ack e (← nat (← field w "sent")) took)
  | "commit" =>
    let e ← epoch
    let t ← nat (← b.pick "t")
    let log ← logOf (← field (← writerOf a (← spec)) "log")
    let rv ← nat (← field (← valueAt (← a.var "clients") (int t)) "read")
    let accepted := (← logOf (← field (← writerOf b (← spec)) "log")).length > log.length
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
    let lean := r.sys.node (← diskOf s i)
    if (lean.promised, lean.epoch, lean.log) !=
        (← r.lean (← nat (← field n "promised")), ← r.lean (← nat (← field n "epoch")),
          ← logOf (← field n "log")) then
      throw s!"Node {i} differs"
  for e in epochs do
    match ← writer s e with
    | none => pure ()
    | some w =>
      let log ← if ← bool (← field w "recovered") then some <$> logOf (← field w "log") else pure none
      if (r.names.lookup e).bind r.sys.wlog != log then throw s!"The log of epoch {e} differs"

/-- What traces must cover between them, or the check says little. -/
def required : List String :=
  ["start", "seal", "recover", "recover commits", "deliver", "deliver again", "acknowledge", "commit",
    "commit refused", "wipe", "admit"]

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
