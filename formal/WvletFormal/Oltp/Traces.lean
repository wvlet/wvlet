/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the OLTP models, exported as JSON for the `wvlet-oltp` conformance test.
The format is in plans/2026-12-12-oltp-engine.md ("Conformance traces"). Keys, values, versions,
and log entries are natural numbers.

- `commits`: transactions with fixed write sets submitted in order to an empty store
  (`Commit.submit`): for each, whether it commits and at which version, and the sorted `[k, v]`
  pairs a read at every version sees (`stateAt`, which `replica_reads_prefix` proves a replica
  reads too). The cases are hand-written anomalies (write skew, lost update, blind writes, a
  phantom, a read version in the future, a read version outside the window, deletes, a key
  written twice) and every pair of six transaction shapes under SI and SSI, concurrent and
  sequential, after a transaction that writes keys 0 and 1.
- `index`: transactions of row operations (`Index.rowTxn`) with, at every version, the rows
  `[pk, c, payload]` and the index entries `[c, pk]` (`index_consistent`).
- `mirror`: a log of write sets, each committed as one transaction, and the batches and re-seeds
  a subscriber attempts (`Mirror.step`): whether each lands, and the mirror's cursor and sorted
  rows `[k, v]` after it (`mirror_at_cursor`). The cases are hand-written (a retry, a stale
  subscriber, a cut at the cursor, updates and deletes in one batch, re-seeds) and every two-batch
  sequence over a five-version log.
- `epochs`: runs of the epoch model over 3 nodes with majority quorums (`Epoch.step`): whether
  each step applies, the log each recovery starts from, and each node's promise, epoch, and log
  and each writer's log at the end.
-/
import WvletFormal.Oltp.Commit
import WvletFormal.Oltp.Replica
import WvletFormal.Oltp.Mirror
import WvletFormal.Oltp.Index
import WvletFormal.Oltp.Epoch

namespace Wvlet.Oltp.Traces

open Wvlet.Oltp

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

private def jnats (xs : List Nat) : String := jarr (xs.map toString)

private def jopt (o : Option Nat) : String := o.elim "null" toString

private def jiso : Iso → String
  | .si => jstr "si"
  | .ssi => jstr "ssi"

/-- Sorted distinct naturals. -/
private def sortNats (xs : List Nat) : List Nat := (xs.mergeSort (· ≤ ·)).eraseDups

/-! ### Commits -/

/-- A transaction of the fixture: read ranges `[lo, hi)` and a fixed write set. -/
structure TTx where
  iso : Iso
  rv : Nat
  reads : List (Nat × Nat)
  writes : List (Nat × Option Nat)

def TTx.toTxn (t : TTx) : Txn Nat Nat where
  iso := t.iso
  rv := t.rv
  reads := fun k => t.reads.any fun r => decide (r.1 ≤ k) && decide (k < r.2)
  run := fun _ => t.writes
  dep := fun _ _ _ => rfl

/-- Submit in order: the version each transaction commits at, and the final log. -/
def outcomes {K V : Type} [DecidableEq K] (window : Option Nat) (ts : List (Txn K V)) :
    List (Option Nat) × List (Writes K V) :=
  ts.foldl (fun (acc : List (Option Nat) × List (Writes K V)) t =>
    match submit window acc.2 t with
    | some ws => (acc.1 ++ [some (acc.2.length + 1)], acc.2 ++ [ws])
    | none => (acc.1 ++ [none], acc.2)) ([], [])

def jtx (t : TTx) : String :=
  jobj [("iso", jiso t.iso), ("readVersion", toString t.rv),
    ("reads", jarr (t.reads.map fun r => jnats [r.1, r.2])),
    ("writes", jarr (t.writes.map fun w => jarr [toString w.1, jopt w.2]))]

def jstate (keys : List Nat) (s : State Nat Nat) : String :=
  jarr (keys.filterMap fun k => (s k).map fun v => jnats [k, v])

def commitJson (name : String) (window : Option Nat) (ts : List TTx) : String :=
  let (vs, log) := outcomes window (ts.map TTx.toTxn)
  let keys := sortNats (ts.flatMap fun t => t.writes.map (·.1))
  jobj [("name", jstr name), ("window", jopt window), ("txns", jarr (ts.map jtx)),
    ("results", jarr (vs.map fun v =>
      jobj [("accepted", toString v.isSome), ("version", jopt v)])),
    ("states", jarr ((List.range (log.length + 1)).map fun v => jstate keys (stateAt log v)))]

/-- Version 1: keys 0 and 1 hold 1. -/
def setup : TTx := ⟨.ssi, 0, [], [(0, some 1), (1, some 1)]⟩

def commitScenarios : List (String × Option Nat × List TTx) :=
  [("write skew: SI commits both", none,
      [setup, ⟨.si, 1, [(0, 2)], [(0, some 0)]⟩, ⟨.si, 1, [(0, 2)], [(1, some 0)]⟩]),
    ("write skew: SSI rejects the second", none,
      [setup, ⟨.ssi, 1, [(0, 2)], [(0, some 0)]⟩, ⟨.ssi, 1, [(0, 2)], [(1, some 0)]⟩]),
    ("lost update: SI rejects the second", none,
      [setup, ⟨.si, 1, [(0, 1)], [(0, some 2)]⟩, ⟨.si, 1, [(0, 1)], [(0, some 3)]⟩]),
    ("lost update: SSI rejects the second", none,
      [setup, ⟨.ssi, 1, [(0, 1)], [(0, some 2)]⟩, ⟨.ssi, 1, [(0, 1)], [(0, some 3)]⟩]),
    ("blind writes: SSI commits both", none,
      [setup, ⟨.ssi, 1, [], [(0, some 2)]⟩, ⟨.ssi, 1, [], [(0, some 3)]⟩]),
    ("blind writes: SI rejects the second", none,
      [setup, ⟨.si, 1, [], [(0, some 2)]⟩, ⟨.si, 1, [], [(0, some 3)]⟩]),
    ("phantom: an insert into a read range rejects the reader", none,
      [setup, ⟨.ssi, 1, [], [(15, some 1)]⟩, ⟨.ssi, 1, [(10, 20)], [(0, some 5)]⟩]),
    ("an insert outside the read range does not conflict", none,
      [setup, ⟨.ssi, 1, [], [(15, some 1)]⟩, ⟨.ssi, 1, [(10, 15)], [(0, some 5)]⟩]),
    ("a read version in the future is rejected", none,
      [setup, ⟨.ssi, 5, [], [(0, some 2)]⟩]),
    ("a read version outside the window is rejected", some 1,
      [setup, ⟨.ssi, 1, [], [(2, some 1)]⟩, ⟨.ssi, 0, [(5, 6)], [(3, some 1)]⟩,
        ⟨.ssi, 1, [(5, 6)], [(4, some 1)]⟩]),
    ("delete, then insert again", none,
      [setup, ⟨.ssi, 1, [(0, 1)], [(0, none)]⟩, ⟨.ssi, 2, [(0, 1)], [(0, some 7)]⟩,
        ⟨.si, 2, [], [(0, some 8)]⟩]),
    ("the last write of a key in a transaction wins", none,
      [⟨.ssi, 0, [], [(0, some 1), (0, some 2), (1, some 3), (1, none)]⟩]),
    ("a rejected transaction takes no version", none,
      [setup, ⟨.si, 1, [], [(0, some 2)]⟩, ⟨.si, 1, [], [(0, some 3)]⟩, ⟨.si, 2, [], [(1, some 4)]⟩])]

/-- Six transaction shapes over keys 0, 1, and 2: reads and the keys written. -/
def shapes : List (String × List (Nat × Nat) × List Nat) :=
  [("write 0", [], [0]), ("read 0, write 0", [(0, 1)], [0]), ("read 0, write 1", [(0, 1)], [1]),
    ("read 1, write 0", [(1, 2)], [0]), ("read [0, 3), write 2", [(0, 3)], [2]),
    ("write 1", [], [1])]

def commitGenerated : List (String × Option Nat × List TTx) :=
  [Iso.si, Iso.ssi].flatMap fun iso => shapes.flatMap fun a => shapes.flatMap fun b =>
    [1, 2].map fun rv2 =>
      let isoName := match iso with | .si => "si" | .ssi => "ssi"
      (s!"{isoName}: {a.1} at 1, then {b.1} at {rv2}", none,
        [setup, ⟨iso, 1, a.2.1, a.2.2.map fun k => (k, some (10 + k))⟩,
          ⟨iso, rv2, b.2.1, b.2.2.map fun k => (k, some (20 + k))⟩])

/-! ### Index -/

open Wvlet.Oltp.Index in
/-- A transaction of row operations. -/
structure TRowTx where
  iso : Iso
  rv : Nat
  ops : List Index.RowOp

open Wvlet.Oltp.Index in
def jrowop : RowOp → String
  | .upsert pk c p => jobj [("upsert", jnats [pk, c, p])]
  | .delete pk => jobj [("delete", toString pk)]

open Wvlet.Oltp.Index in
def indexJson (name : String) (ts : List TRowTx) : String :=
  let txns := ts.map fun t => rowTxn t.iso t.rv t.ops
  let (vs, log) := outcomes none txns
  let pks := sortNats (ts.flatMap fun t => t.ops.map RowOp.pk)
  let cols := sortNats (ts.flatMap fun t => t.ops.filterMap fun
    | .upsert _ c _ => some c
    | .delete _ => none)
  let table := fun (s : State Key Val) =>
    jarr (pks.filterMap fun pk => (s (.row pk)).map fun r => jnats [pk, r.1, r.2])
  let index := fun (s : State Key Val) =>
    jarr (cols.flatMap fun c => pks.filterMap fun pk =>
      if (s (.ix c pk)).isSome then some (jnats [c, pk]) else none)
  jobj [("name", jstr name),
    ("txns", jarr (ts.map fun t => jobj [("iso", jiso t.iso), ("readVersion", toString t.rv),
      ("ops", jarr (t.ops.map jrowop))])),
    ("results", jarr (vs.map fun v =>
      jobj [("accepted", toString v.isSome), ("version", jopt v)])),
    ("versions", jarr ((List.range (log.length + 1)).map fun v =>
      jobj [("table", table (stateAt log v)), ("index", index (stateAt log v))]))]

open Wvlet.Oltp.Index in
/-- Version 1: row 1 with value 0 and row 2 with value 1. -/
def rowSetup : TRowTx := ⟨.ssi, 0, [.upsert 1 0 100, .upsert 2 1 200]⟩

open Wvlet.Oltp.Index in
def indexScenarios : List (String × List TRowTx) :=
  [("insert, change the indexed value, delete",
      [rowSetup, ⟨.ssi, 1, [.upsert 1 5 101]⟩, ⟨.ssi, 2, [.delete 1]⟩]),
    ("change only the payload keeps the entry",
      [rowSetup, ⟨.si, 1, [.upsert 1 0 102]⟩]),
    ("concurrent changes of one row: SI rejects the second",
      [rowSetup, ⟨.si, 1, [.upsert 1 5 101]⟩, ⟨.si, 1, [.upsert 1 6 102]⟩]),
    ("concurrent changes of one row: SSI rejects the second",
      [rowSetup, ⟨.ssi, 1, [.upsert 1 5 101]⟩, ⟨.ssi, 1, [.upsert 1 6 102]⟩]),
    ("concurrent changes of two rows commit both",
      [rowSetup, ⟨.si, 1, [.upsert 1 5 101]⟩, ⟨.si, 1, [.upsert 2 5 201]⟩]),
    ("one row changed twice in a transaction",
      [rowSetup, ⟨.ssi, 1, [.upsert 1 5 101, .upsert 1 6 102, .upsert 1 0 103]⟩]),
    ("delete and insert again in a transaction",
      [rowSetup, ⟨.si, 1, [.delete 2, .upsert 2 7 202]⟩]),
    ("delete of a missing row",
      [rowSetup, ⟨.ssi, 1, [.delete 3]⟩])]

open Wvlet.Oltp.Index in
def rowShapes : List (String × List RowOp) :=
  [("set row 1 to 0", [.upsert 1 0 110]), ("set row 1 to 1", [.upsert 1 1 111]),
    ("delete row 1", [.delete 1]), ("set row 2 to 0", [.upsert 2 0 120]),
    ("set row 1 to 1, delete row 2", [.upsert 1 1 112, .delete 2])]

def indexGenerated : List (String × List TRowTx) :=
  [Iso.si, Iso.ssi].flatMap fun iso => rowShapes.flatMap fun a => rowShapes.flatMap fun b =>
    [1, 2].map fun rv2 =>
      let isoName := match iso with | .si => "si" | .ssi => "ssi"
      (s!"{isoName}: {a.1} at 1, then {b.1} at {rv2}", [rowSetup, ⟨iso, 1, a.2⟩, ⟨iso, rv2, b.2⟩])

/-! ### Mirror -/

open Wvlet.Oltp.Mirror in
def jattempt : Attempt Nat Nat → String
  | .batch f t => jobj [("batch", jnats [f, t])]
  | .reseed t _ => jobj [("reseed", toString t)]

/-- A re-seed at t carries the snapshot at t. -/
def jrows (rows : List (Nat × Nat)) : String :=
  jarr ((rows.mergeSort (fun a b => a.1 ≤ b.1)).map fun r => jnats [r.1, r.2])

open Wvlet.Oltp.Mirror in
def mirrorJson (name : String) (log : List (Writes Nat Nat))
    (attempts : List (Bool × Nat × Nat)) : String :=
  let keys := sortNats (log.flatMap fun ws => ws.map (·.1))
  let snapshot := fun t => keys.filterMap fun k => (stateAt log t k).map (k, ·)
  let acts : List (Attempt Nat Nat) := attempts.map fun (b, f, t) =>
    if b then .batch f t else .reseed t (snapshot t)
  let (results, _) := acts.foldl (fun (acc : List String × Mirror Nat Nat) a =>
    let (applied, m) := match step log acc.2 a with
      | some m' => (true, m')
      | none => (false, acc.2)
    (acc.1 ++ [jobj [("applied", toString applied), ("cursor", toString m.cursor),
      ("rows", jrows m.rows)]], m)) ([], Mirror.init)
  jobj [("name", jstr name),
    ("log", jarr (log.map fun ws => jarr (ws.map fun w => jarr [toString w.1, jopt w.2]))),
    ("attempts", jarr (acts.map jattempt)), ("results", jarr results)]

/-- Versions 1..5 over keys 1..4: inserts, updates, and deletes. -/
def mirrorLog : List (Writes Nat Nat) :=
  [[(1, some 10), (2, some 20)], [(1, some 11), (3, some 30)], [(2, none), (4, some 40)],
    [(3, some 31), (3, none), (1, some 12)], [(2, some 21), (4, none)]]

def mirrorScenarios : List (String × List (Writes Nat Nat) × List (Bool × Nat × Nat)) :=
  [("batches in order", mirrorLog, [(true, 0, 2), (true, 2, 4), (true, 4, 5)]),
    ("one batch of every version", mirrorLog, [(true, 0, 5)]),
    ("a retry of a landed batch is rejected", mirrorLog,
      [(true, 0, 2), (true, 0, 2), (true, 2, 3), (true, 2, 3)]),
    ("a stale subscriber can't move the mirror back", mirrorLog,
      [(true, 0, 3), (true, 0, 2), (true, 0, 3), (true, 0, 4)]),
    ("a batch from an older cursor still lands at its cut", mirrorLog,
      [(true, 0, 2), (true, 0, 4), (true, 1, 5)]),
    ("a cut at the cursor is rejected", mirrorLog, [(true, 0, 3), (true, 3, 3)]),
    ("a re-seed, then batches", mirrorLog,
      [(false, 0, 2), (true, 2, 4), (false, 0, 3), (false, 0, 5)]),
    ("a key written and deleted in one batch", [[(1, some 1)], [(2, some 2), (2, none)],
      [(1, none), (1, some 3)], [(1, none)]], [(true, 0, 1), (true, 1, 3), (true, 3, 4)]),
    ("transactions that write nothing", [[], [(1, some 1)], []],
      [(true, 0, 1), (true, 1, 3)])]

def mirrorGenerated : List (String × List (Writes Nat Nat) × List (Bool × Nat × Nat)) :=
  (List.range 5).flatMap fun i =>
    let t1 := i + 1
    (List.range (t1 + 1)).flatMap fun f2 => (List.range 5).map fun j =>
      let t2 := j + 1
      (s!"batch 0..{t1}, then {f2}..{t2}", mirrorLog, [(true, 0, t1), (true, f2, t2)])

/-! ### Epochs -/

open Wvlet.Oltp.Epoch in
def jaction : Action → String
  | .start e => jobj [("start", toString e)]
  | .sealNode e i => jobj [("seal", jnats [e, i])]
  | .recover e m => jobj [("recover", jarr [toString e, jnats m])]
  | .append e xs => jobj [("append", jarr [toString e, jnats xs])]
  | .deliver e i n => jobj [("deliver", jnats [e, i, n])]
  | .ack e n m => jobj [("ack", jarr [toString e, toString n, jnats m])]

open Wvlet.Oltp.Epoch in
def epochJson (name : String) (acts : List Action) : String :=
  let q := majority 3
  let (results, s) := acts.foldl (fun (acc : List String × Sys) a =>
    match step q acc.2 a with
    | some s' =>
      let extra := match a with
        | .recover e _ => [("log", jnats (s'.base e))]
        | _ => []
      (acc.1 ++ [jobj ([("applied", "true")] ++ extra)], s')
    | none => (acc.1 ++ [jobj [("applied", "false")]], acc.2)) ([], init)
  jobj [("name", jstr name), ("steps", jarr (acts.map jaction)), ("results", jarr results),
    ("nodes", jarr ((List.range 3).map fun i =>
      jobj [("promised", toString (s.node i).promised), ("epoch", toString (s.node i).epoch),
        ("log", jnats (s.node i).log)])),
    ("logs", jarr ((List.range s.next).filterMap fun e =>
      (s.wlog e).map fun l => jarr [toString e, jnats l]))]

open Wvlet.Oltp.Epoch in
def epochScenarios : List (String × List Action) :=
  [("an acknowledged prefix survives failover",
      [.append 0 [1, 2], .deliver 0 0 2, .deliver 0 1 2, .ack 0 2 [0, 1], .start 1,
        .sealNode 1 1, .sealNode 1 2, .recover 1 [1, 2], .append 1 [3], .deliver 1 2 3,
        .deliver 1 0 3, .ack 1 3 [0, 2]]),
    ("an entry on one node is not acknowledged and may be lost",
      [.append 0 [1, 2], .deliver 0 0 2, .ack 0 2 [0], .start 1, .sealNode 1 1, .sealNode 1 2,
        .recover 1 [1, 2], .append 1 [3], .deliver 1 0 1, .deliver 1 1 1, .ack 1 1 [0, 1]]),
    ("a fenced writer cannot acknowledge new entries",
      [.append 0 [1], .deliver 0 0 1, .deliver 0 1 1, .ack 0 1 [0, 1], .start 1, .sealNode 1 0,
        .sealNode 1 1, .recover 1 [0, 1], .append 0 [2], .deliver 0 0 2, .deliver 0 2 2,
        .ack 0 2 [0, 2], .ack 0 2 [2], .ack 0 1 [0, 1]]),
    ("competing recoveries: a node sealed by the later epoch rejects the earlier seal",
      [.start 1, .start 2, .sealNode 2 0, .sealNode 2 1, .sealNode 1 1, .sealNode 1 2,
        .recover 1 [1, 2], .recover 2 [0, 1], .append 2 [5], .deliver 2 1 1]),
    ("recovery takes the longest log of the latest epoch",
      [.append 0 [1, 2, 3], .deliver 0 0 3, .deliver 0 1 1, .deliver 0 2 2, .ack 0 1 [1, 2],
        .start 1, .sealNode 1 1, .sealNode 1 2, .recover 1 [1, 2]]),
    ("a later epoch beats a longer log",
      [.append 0 [1, 2, 3], .deliver 0 0 3, .start 1, .sealNode 1 1, .sealNode 1 2,
        .recover 1 [1, 2], .append 1 [9], .deliver 1 1 1, .ack 1 1 [1, 2], .deliver 1 2 1,
        .ack 1 1 [1, 2], .start 2, .sealNode 2 0, .sealNode 2 1, .recover 2 [0, 1]]),
    ("a late, shorter delivery is ignored",
      [.append 0 [1, 2], .deliver 0 0 2, .deliver 0 0 1, .deliver 0 1 1, .ack 0 2 [0, 1],
        .ack 0 1 [0, 1]]),
    ("a delivery shorter than the base is rejected",
      [.append 0 [1, 2], .deliver 0 0 2, .deliver 0 1 2, .start 1, .sealNode 1 0, .sealNode 1 1,
        .recover 1 [0, 1], .deliver 1 2 1, .deliver 1 2 2]),
    ("seals and recoveries of epochs not started are rejected",
      [.sealNode 1 0, .start 1, .recover 1 [0, 1], .sealNode 1 0, .recover 1 [0, 1],
        .sealNode 1 1, .recover 1 [0, 1], .recover 1 [0, 1]])]

def fixture : String :=
  let commits := (commitScenarios ++ commitGenerated).map fun (n, w, ts) => commitJson n w ts
  let index := (indexScenarios ++ indexGenerated).map fun (n, ts) => indexJson n ts
  let epochs := epochScenarios.map fun (n, acts) => epochJson n acts
  let mirror := (mirrorScenarios ++ mirrorGenerated).map fun (n, log, as) => mirrorJson n log as
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe oltp-traces (do not edit by hand)\",\n" ++
  "  \"commits\": [\n" ++ ",\n".intercalate (commits.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"index\": [\n" ++ ",\n".intercalate (index.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"epochs\": [\n" ++ ",\n".intercalate (epochs.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"mirror\": [\n" ++ ",\n".intercalate (mirror.map ("    " ++ ·)) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.Oltp.Traces
