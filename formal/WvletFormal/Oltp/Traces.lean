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
- `mirrorMarks`: logs of several copies of a store, each version as `[mark, writes]`, and the cuts
  and rebuilds they attempt on one mirror (`History.mstep`, `History.rebuild`): the store, the
  version and mark `base` that the subscriber read from the mirror (absent when it is the
  mirror's), and `batch` or `rebuild`. For each, whether it lands, and the mirror's cursor, mark,
  and sorted rows after it (`marked_mirror_at_cursor`).
- `mirrorFiles`: the same log mirrored as data files and delete files (`Mirror.lstep`):
  merge-on-read and copy-on-write cuts, re-seeds, compactions from a base (the state after that
  many attempts) of the files with the given ids that retire the delete files with the given
  seqs in the same commit, retired delete files by seq, and cuts read through the change feed
  (`feed`: the log after `lo`, then an archive of versions `archive[0]`+1..`archive[1]`, with the
  feed's result `ok`, `expired`, or `gap`). For each, whether it lands, and the cursor, the sorted
  rows a reader sees (`lmirror_at_cursor`), the files `[id, since]`, and the delete files
  `[seq, keys]` after it. The cases are hand-written, every compaction of the files after one to
  three cuts, and a cut from every pinned log and archive range.
- `freshReads`: reads of the mirror after a cut at `cut` and the changes after it up to version `at`
  (`FreshRead.freshRead`), of the rows whose value is below `below` when given: the sorted rows,
  which are the store's at `at` (`fresh_read_snapshot`). Every cut and version of two logs.
- `epochs`: runs of the epoch model over the disks of 3 nodes with majority quorums (`Epoch.step`),
  where disk 3 k + i is the k-th that node i got after it lost one: whether
  each step applies, the log each recovery starts from, and each node's promise, epoch, and log
  and each writer's log at the end.
- `replicas`: a client replica started from a checkpoint `gc h (replica log F)`
  (`checkpoint_valid`) that takes tail batches and newer checkpoints (`rstep`), with
  reads at a version and reads with a session token (`readSince`) between them: whether each step
  applies and the applied version after it, and each read's value, or that the version is below
  the horizon or not applied yet (`replica_reads`, `read_your_writes`). The cases are hand-written
  (repeated, overlapping, and gapped batches, switches, tokens) and, for every checkpoint of a
  six-version log, a run of batches and a switch with reads of every key at every version.
- `pipelines`: commits that arrive during syncs (`Pipeline.arrive`, `synced`): after each step, the
  newest checked, written, and applied versions, the rejections held back, and the number of
  transactions answered. The cases are hand-written, and three updates of two keys around syncs.
- `compactions`: a store's flushes and merges of neighbouring runs (`mrun`), with the number of runs
  and the value of every key at every version from the highest horizon to the flushed version
  after each step (`mrun_valid`). A flush is `[upTo]` and a merge `[h, i, n]`, of the n runs from
  the i-th oldest. The cases are hand-written (a delete over an older run, a delete in the oldest
  run) and every merge of four one- or two-version runs at every horizon, then a merge of all.
- `checkpoints`: published checkpoints and runs under replica leases and collection
  (`Checkpoints.gstep`): whether each step applies, and the published checkpoint versions and
  sorted run names after it (`reads_published`). The cases are hand-written (keep the newest, a
  lease, a switch, a read still running after a switch, the grace bound, shared runs, rejected
  leases and attaches) and, for a replica leasing each of four checkpoints, collections keeping
  one to three of the newest.
-/
import WvletFormal.Oltp.Commit
import WvletFormal.Oltp.Pipeline
import WvletFormal.Oltp.Replica
import WvletFormal.Oltp.Compaction
import WvletFormal.Oltp.Checkpoints
import WvletFormal.Oltp.Mirror
import WvletFormal.Oltp.FreshRead
import WvletFormal.Oltp.History
import WvletFormal.Oltp.Index
import WvletFormal.Oltp.Epoch
import WvletFormal.Oltp.ObjectLog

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

/-! ### Pipeline -/

/-- A transaction arrives, or the append in flight becomes durable. -/
inductive PTrace where
  | submit (t : TTx)
  | synced

def pipelineJson (name : String) (steps : List PTrace) : String :=
  let (_, _, items) := steps.foldl (fun (acc : PState Nat Nat × Nat × List String) st =>
    let (s, answered, items) := acc
    let (s', input) := match st with
      | .submit t => (arrive none s t.toTxn, ("submit", jtx t))
      | .synced => (synced s, ("synced", "true"))
    let answered' := answered + (s'.applied - s.applied) + (s.rejected.length +
      (match st with
        | .submit _ => if s'.hist.length = s.hist.length then 1 else 0
        | .synced => 0) - s'.rejected.length)
    (s', answered', items ++ [jobj [input, ("checked", toString s'.hist.length),
      ("written", toString s'.written), ("applied", toString s'.applied),
      ("held", toString s'.rejected.length), ("answered", toString answered')]]))
    (PState.empty, 0, [])
  jobj [("name", jstr name), ("steps", jarr items)]

/-- An update of key k that read it at version rv. -/
private def upd1 (rv k : Nat) : PTrace := .submit ⟨.ssi, rv, [(k, k + 1)], [(k, some (10 * rv + k))]⟩

def pipelineScenarios : List (String × List PTrace) :=
  [("commits that arrive during a sync form the next group",
      [upd1 0 0, upd1 0 1, upd1 0 2, .synced, upd1 1 3, .synced, .synced]),
    ("a conflict with the append in flight is answered after it",
      [upd1 0 0, upd1 0 0, .synced, upd1 1 0, .synced]),
    ("a conflict with a commit that waits for the log is answered after its own sync",
      [upd1 0 0, upd1 0 1, upd1 0 1, .synced, .synced, upd1 2 1, .synced]),
    ("a retry at the published version still conflicts with a later unpublished one",
      [upd1 0 0, upd1 0 1, .synced, upd1 1 1, .synced, upd1 2 1, .synced]),
    ("a conflict with nothing in flight is answered at once",
      [upd1 0 0, .synced, upd1 0 0, upd1 1 0, .synced])]

/-- Every way to put three updates of two keys, each at version 0, before or after two syncs. -/
def pipelineGenerated : List (String × List PTrace) :=
  (List.range 8).flatMap fun ks => (List.range 4).map fun gaps =>
    let key := fun i => (ks / 2 ^ i) % 2
    let gap := fun i => if (gaps / 2 ^ i) % 2 = 1 then [PTrace.synced] else []
    (s!"keys {(List.range 3).map key}, syncs {gaps}",
      [upd1 0 (key 0)] ++ gap 0 ++ [upd1 0 (key 1)] ++ gap 1 ++ [upd1 0 (key 2)] ++
        [.synced, .synced, .synced])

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

/-! ### Fresh reads -/

open Wvlet.Oltp.Mirror Wvlet.Oltp.FreshRead in
def freshReadJson (log : List (Writes Nat Nat)) : String :=
  let reads := (List.range (log.length + 1)).flatMap fun c =>
    ((List.range (log.length + 1)).filter (c ≤ ·)).flatMap fun v =>
      [none, some 12, some 31].map fun (below : Option Nat) =>
        let m : Mirror Nat Nat := ⟨rewrite [] (slice log 0 c).flatten, c⟩
        let rows := freshRead log m (fun r => below.all (r.2 < ·)) v
        jobj [("cut", toString c), ("at", toString v), ("below", jopt below), ("rows", jrows rows)]
  jobj [("log", jarr (log.map fun ws => jarr (ws.map fun w => jarr [toString w.1, jopt w.2]))),
    ("reads", jarr reads)]

def freshReadLogs : List (List (Writes Nat Nat)) :=
  [mirrorLog, [[(1, some 40), (2, some 5)], [(1, some 6), (2, some 50)], [(1, none)],
    [(1, some 7), (3, some 8), (3, none)]]]

/-! ### History marks -/

/-- An attempt of store `store`: a batch f..t from `base`, or the mirror's own, or a rebuild at t. -/
inductive MarkStep where
  | batch (store f t : Nat) (base : Option (Nat × Nat))
  | rebuild (store t : Nat)

def jmarkStep : MarkStep → String
  | .batch s f t base => jobj ([("store", toString s), ("batch", jnats [f, t])] ++
      (base.map fun b => ("base", jnats [b.1, b.2])).toList)
  | .rebuild s t => jobj [("store", toString s), ("rebuild", toString t)]

def marksJson (name : String) (stores : List (List (Nat × Writes Nat Nat)))
    (steps : List MarkStep) : String :=
  let keys := sortNats (stores.flatten.flatMap fun e => e.2.map (·.1))
  let snapshot := fun log t =>
    keys.eraseDups.filterMap fun k => (stateAt (History.writes log) t k).map (k, ·)
  let run := fun (m : History.Marked Nat Nat) => fun
    | .batch s f t base =>
      History.mstep (stores.getD s []) m (base.getD (m.mirror.cursor, m.mark)) (.batch f t)
    | .rebuild s t => History.rebuild (stores.getD s []) t (snapshot (stores.getD s []) t)
  let (results, _) := steps.foldl (fun (acc : List String × History.Marked Nat Nat) a =>
    let r := run acc.2 a
    let m := r.getD acc.2
    (acc.1 ++ [jobj [("applied", toString r.isSome), ("cursor", toString m.mirror.cursor),
      ("mark", toString m.mark), ("rows", jrows m.mirror.rows)]], m)) ([], History.Marked.init)
  jobj [("name", jstr name),
    ("stores", jarr (stores.map fun log => jarr (log.map fun e =>
      jarr [toString e.1, jarr (e.2.map fun w => jarr [toString w.1, jopt w.2])]))),
    ("attempts", jarr (steps.map jmarkStep)), ("results", jarr results)]

/-- `mirrorLog` under mark 1. -/
def original : List (Nat × Writes Nat Nat) := mirrorLog.map ((1, ·))

/-- The first n versions of `original`, then three others under mark 2. -/
def diverged (n : Nat) : List (Nat × Writes Nat Nat) :=
  original.take n ++ [(2, [(1, some 91)]), (2, [(5, some 95), (2, none)]), (2, [(3, some 93)])]

/-- `original` as a store from before marks wrote it up to n. -/
def upgraded (n : Nat) : List (Nat × Writes Nat Nat) :=
  (mirrorLog.take n).map ((0, ·)) ++ (mirrorLog.drop n).map ((3, ·))

def marksScenarios : List (String × List (List (Nat × Writes Nat Nat)) × List MarkStep) :=
  [("a copy that hasn't reached the mirror's version", [original, original.take 2],
      [.batch 0 0 3 none, .batch 1 0 2 none]),
    ("a copy level with the mirror, then past it", [original, diverged 1],
      [.batch 0 0 3 none, .batch 1 3 4 none, .batch 0 3 5 none]),
    ("a copy from after the mirror's version goes on", [original, diverged 3],
      [.batch 0 0 2 none, .batch 1 2 5 none, .batch 0 5 5 none, .batch 1 5 6 none]),
    ("two live copies cut from what both read", [original, diverged 2],
      [.batch 0 0 2 none, .batch 0 2 3 (some (2, 1)), .batch 1 2 4 (some (2, 1)),
        .batch 1 3 4 none, .batch 0 3 4 none]),
    ("a rebuild from the copy, which the original can't follow", [original, diverged 1],
      [.batch 0 0 5 none, .batch 1 0 4 none, .rebuild 1 3, .batch 1 3 4 none, .batch 0 4 5 none]),
    ("a rebuild at a version below the mirror's", [original], [.batch 0 0 5 none, .rebuild 0 2,
      .batch 0 2 4 none]),
    ("a base that isn't the mirror's", [original],
      [.batch 0 0 2 none, .batch 0 2 3 none, .batch 0 2 4 (some (2, 1)), .batch 0 3 4 none]),
    ("a store from before marks gets its first", [upgraded 2],
      [.batch 0 0 2 none, .batch 0 2 4 none, .batch 0 4 5 none]),
    ("a store from before marks is mirrored up to its last version without one", [upgraded 5,
      upgraded 3], [.batch 0 0 3 none, .batch 1 3 5 none, .batch 0 5 5 none])]

/-- A copy at every version against a mirror at every version of the original. -/
def marksGenerated : List (String × List (List (Nat × Writes Nat Nat)) × List MarkStep) :=
  (List.range 5).flatMap fun n => (List.range 5).map fun i =>
    let c := i + 1
    let last := (diverged n).length
    (s!"a copy at version {n} and a mirror at {c}", [original, diverged n],
      [.batch 0 0 c none, .batch 1 c last none, .rebuild 1 last])

/-! ### Mirror over files: merge-on-read cuts, compactions, and the archive -/

/-- A trace step of the mirror over files; `compact` names its base as the state after that many
attempts, and picks files by id; `retire` picks delete files by seq. -/
inductive FTrace where
  | mor (f t : Nat)
  | cow (f t : Nat)
  | reseed (t : Nat)
  | compact (base : Nat) (ids : List Nat) (retire : List Nat)
  | retire (seqs : List Nat)
  | feed (lo aLo aHi f t : Nat)

def jftrace : FTrace → String
  | .mor f t => jobj [("mor", jnats [f, t])]
  | .cow f t => jobj [("cow", jnats [f, t])]
  | .reseed t => jobj [("reseed", toString t)]
  | .compact b ids rm => jobj [("compact", jobj [("base", toString b), ("files", jnats ids),
      ("retire", jnats rm)])]
  | .retire seqs => jobj [("retire", jnats seqs)]
  | .feed lo aLo aHi f t => jobj [("feed", jobj [("lo", toString lo),
      ("archive", jnats [aLo, aHi]), ("from", toString f), ("to", toString t)])]

open Wvlet.Oltp.Mirror in
def jfeed : FeedResult Nat Nat → String
  | .ok _ => jstr "ok"
  | .expired => jstr "expired"
  | .gap => jstr "gap"

open Wvlet.Oltp.Mirror in
def jlayers (L : Layers Nat Nat) : List (String × String) :=
  [("rows", jrows (view L)),
    ("files", jarr (L.files.map fun f => jnats [f.id, f.since])),
    ("deletes", jarr (L.dels.map fun d => jarr [toString d.seq, jnats (sortNats d.keys)]))]

open Wvlet.Oltp.Mirror in
def filesJson (name : String) (log : List (Writes Nat Nat)) (steps : List FTrace) : String :=
  let keys := sortNats (log.flatMap fun ws => ws.map (·.1))
  let snapshot := fun t => keys.filterMap fun k => (stateAt log t k).map (k, ·)
  let toAttempt := fun (hist : List (LMirror Nat Nat)) (s : FTrace) => match s with
    | .mor f t => LAttempt.mor f t
    | .cow f t => .cow f t
    | .reseed t => .reseed t (snapshot t)
    | .compact b ids rm => .compact ((hist.getD b LMirror.init).layers) (fun f => ids.contains f.id)
        (fun d => rm.contains d.seq)
    | .retire seqs => .retire (fun d => seqs.contains d.seq)
    | .feed lo aLo aHi f t => .feed (slice log aLo aHi) aLo lo f t
  let feedOf := fun (s : FTrace) => match s with
    | .feed lo aLo aHi f t => [("feed", jfeed (feed log (slice log aLo aHi) aLo lo f t))]
    | _ => []
  let (results, _) := steps.foldl (fun (acc : List String × List (LMirror Nat Nat)) s =>
    let m := acc.2.getLast?.getD LMirror.init
    let (applied, m') := match lstep log m (toAttempt acc.2 s) with
      | some m' => (true, m')
      | none => (false, m)
    (acc.1 ++ [jobj ([("applied", toString applied)] ++ feedOf s ++
      [("cursor", toString m'.cursor)] ++ jlayers m'.layers)], acc.2 ++ [m'])) ([], [LMirror.init])
  jobj [("name", jstr name),
    ("log", jarr (log.map fun ws => jarr (ws.map fun w => jarr [toString w.1, jopt w.2]))),
    ("attempts", jarr (steps.map jftrace)), ("results", jarr results)]

def filesScenarios : List (String × List (Writes Nat Nat) × List FTrace) :=
  [("merge-on-read cuts in order", mirrorLog, [.mor 0 2, .mor 2 4, .mor 4 5]),
    ("a retried merge-on-read cut is rejected", mirrorLog,
      [.mor 0 2, .mor 0 2, .mor 2 3, .mor 2 3]),
    ("a merge-on-read cut from an older cursor", mirrorLog, [.mor 0 3, .mor 0 2, .mor 1 4]),
    ("a key written and deleted in one cut", [[(1, some 1)], [(2, some 2), (2, none)],
      [(1, none), (1, some 3)], [(1, none)]], [.mor 0 1, .mor 1 3, .mor 3 4]),
    ("transactions that write nothing", [[], [(1, some 1)], []], [.mor 0 1, .mor 1 3]),
    ("copy-on-write cuts over delete files", mirrorLog,
      [.mor 0 2, .cow 2 3, .mor 3 4, .cow 4 5]),
    ("a re-seed replaces every file", mirrorLog, [.mor 0 2, .reseed 3, .mor 3 5]),
    ("a compaction folds the deletes in, then they retire", mirrorLog,
      [.mor 0 2, .mor 2 4, .compact 2 [1, 2] [], .retire [1, 2]]),
    ("a compaction retires the deletes it applied in its own commit", mirrorLog,
      [.mor 0 2, .mor 2 4, .compact 2 [1, 2] [1, 2]]),
    ("a compaction can't retire a delete file a file it keeps is dated before", mirrorLog,
      [.mor 0 2, .mor 2 3, .mor 3 5, .compact 3 [2] [2, 3]]),
    ("a compaction from an older base after a cut", mirrorLog,
      [.mor 0 2, .mor 2 3, .mor 3 5, .compact 2 [1, 2] []]),
    ("a retried compaction is rejected", mirrorLog,
      [.mor 0 2, .mor 2 4, .compact 2 [1, 2] [], .compact 2 [1, 2] []]),
    ("a compaction of the oldest file dates it at the deletes it applied", mirrorLog,
      [.mor 0 2, .mor 2 3, .mor 3 5, .compact 3 [1] [], .retire [2, 3], .retire [2]]),
    ("a delete file a live file is dated before can't retire", mirrorLog,
      [.mor 0 2, .mor 2 4, .retire [2]]),
    ("a compaction whose source another compaction retired is rejected", mirrorLog,
      [.mor 0 2, .mor 2 4, .compact 2 [1, 2] [], .compact 2 [2] []]),
    ("a cut read from the log after its pin", mirrorLog, [.feed 0 0 0 0 2, .feed 2 0 0 2 5]),
    ("a cut read from the archive and then the log", mirrorLog, [.mor 0 1, .feed 3 0 4 1 5]),
    ("a cut read only from the archive", mirrorLog, [.mor 0 1, .feed 5 0 5 1 4]),
    ("an archive that starts after the cursor has expired, then a re-seed", mirrorLog,
      [.mor 0 1, .feed 4 2 5 1 5, .reseed 5]),
    ("an archive that ends before the log starts is a gap", mirrorLog,
      [.mor 0 1, .feed 4 0 2 1 5]),
    ("a catch-up from the archive in steps", mirrorLog,
      [.feed 4 0 5 0 2, .feed 4 0 5 2 4, .feed 4 0 5 4 5]),
    ("a retried cut from the archive is rejected", mirrorLog,
      [.feed 4 0 5 0 3, .feed 4 0 5 0 3, .feed 4 0 5 3 5])]

/-- Every compaction of a nonempty set of the files live after one, two, or three cuts, committed
after the third cut and retiring every delete file it can, then the retirement of every delete
file; and a cut from 1 to 5 with every pinned log and archive range. -/
def filesGenerated : List (String × List (Writes Nat Nat) × List FTrace) :=
  let subsets : List Nat → List (List Nat) := fun l =>
    l.foldr (fun x acc => acc ++ acc.map (x :: ·)) [[]]
  ((List.range 3).flatMap fun i =>
    let base := i + 1
    ((subsets ((List.range base).map (· + 1))).filter (· ≠ [])).map fun ids =>
      (s!"compaction of files {ids} from base {base}", mirrorLog,
        [.mor 0 2, .mor 2 4, .mor 4 5, .compact base ids [1, 2, 3], .retire [1, 2, 3]])) ++
  ((List.range 6).flatMap fun lo => (List.range 3).flatMap fun aLo =>
    ((List.range 6).filter (aLo ≤ ·)).map fun aHi =>
      (s!"a cut from 1 to 5 with the log after {lo} and an archive of {aLo + 1}..{aHi}", mirrorLog,
        [.mor 0 1, .feed lo aLo aHi 1 5, .reseed 5]))

/-! ### Epochs -/

open Wvlet.Oltp.Epoch in
def jaction : Action → String
  | .start e => jobj [("start", toString e)]
  | .admit e c n m => jobj [("admit", jarr [toString e, jnats c, toString n, jnats m])]
  | .sealNode e i => jobj [("seal", jnats [e, i])]
  | .recover e m => jobj [("recover", jarr [toString e, jnats m])]
  | .append e xs => jobj [("append", jarr [toString e, jnats xs])]
  | .deliver e i n => jobj [("deliver", jnats [e, i, n])]
  | .ack e n m => jobj [("ack", jarr [toString e, toString n, jnats m])]

/-- How many disks each node may get in an epoch trace. -/
def epochDisks : Nat := 3

open Wvlet.Oltp.Epoch in
def epochJson (name : String) (acts : List Action) : String :=
  let (results, s) := acts.foldl (fun (acc : List String × Sys) a =>
    match step majority acc.2 a with
    | some s' =>
      let extra := match a with
        | .recover e _ => [("log", jnats (s'.base e))]
        | _ => []
      (acc.1 ++ [jobj ([("applied", "true")] ++ extra)], s')
    | none => (acc.1 ++ [jobj [("applied", "false")]], acc.2)) ([], init [0, 1, 2])
  jobj [("name", jstr name), ("steps", jarr (acts.map jaction)), ("results", jarr results),
    ("nodes", jarr ((List.range (3 * epochDisks)).map fun i =>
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
        .sealNode 1 1, .recover 1 [0, 1], .recover 1 [0, 1]]),
    ("a node that lost its disk takes the log and becomes a member, and its commits survive",
      [.start 1, .sealNode 1 0, .sealNode 1 1, .recover 1 [0, 1], .append 1 [1, 2], .deliver 1 0 2,
        .deliver 1 2 2, .ack 1 2 [0, 2], .append 1 [3], .deliver 1 5 3, .deliver 1 0 3,
        .ack 1 3 [0, 5], .admit 1 [0, 1, 5] 3 [0, 5], .ack 1 3 [0, 5], .append 1 [4],
        .deliver 1 5 4, .deliver 1 1 4, .ack 1 4 [1, 5], .start 3, .sealNode 3 0, .sealNode 3 5,
        .recover 3 [0, 5]]),
    ("an empty node's reply doesn't make a majority",
      [.append 0 [1, 2], .deliver 0 0 2, .deliver 0 2 2, .ack 0 2 [0, 2], .start 1, .sealNode 1 1,
        .sealNode 1 5, .recover 1 [1, 5], .sealNode 1 0, .recover 1 [0, 1]]),
    ("a new disk isn't a member before a majority with it holds every acknowledged entry",
      [.append 0 [1, 2, 3], .deliver 0 0 3, .deliver 0 2 3, .ack 0 3 [0, 2], .deliver 0 5 2,
        .admit 0 [0, 1, 5] 3 [0, 5], .admit 0 [0, 1, 5] 2 [0, 5], .admit 0 [0, 1, 5] 3 [0],
        .deliver 0 5 3, .admit 0 [0, 1, 5] 3 [0, 5]]),
    ("a replaced writer can't change the members",
      [.append 0 [1], .deliver 0 0 1, .deliver 0 1 1, .ack 0 1 [0, 1], .start 1, .sealNode 1 1,
        .sealNode 1 2, .recover 1 [1, 2], .deliver 0 3 1, .admit 0 [3, 1, 2] 1 [3, 1],
        .append 0 [2], .deliver 0 3 2, .deliver 0 0 2, .ack 0 2 [0, 3], .append 1 [5],
        .deliver 1 2 2, .deliver 1 1 2, .ack 1 2 [1, 2]]),
    ("every node loses its disk, one after another",
      [.append 0 [1], .deliver 0 0 1, .deliver 0 1 1, .deliver 0 2 1, .ack 0 1 [0, 1, 2],
        .deliver 0 3 1, .admit 0 [3, 1, 2] 1 [3, 1], .deliver 0 4 1, .admit 0 [3, 4, 2] 1 [3, 4],
        .deliver 0 5 1, .admit 0 [3, 4, 5] 1 [4, 5], .append 0 [2], .deliver 0 4 2, .deliver 0 5 2,
        .ack 0 2 [4, 5], .start 4, .sealNode 4 3, .sealNode 4 5, .recover 4 [3, 5]])]


/-! ### Replicas -/

/-- A step of a replica trace: a replica step, a read at a version, or a read with a token. -/
inductive RTrace where
  | tail (first last : Nat)
  | switch (f h : Nat)
  | read (v k : Nat)
  | since (t k : Nat)

def jrtrace : RTrace → String
  | .tail a b => jobj [("tail", jnats [a, b])]
  | .switch f h => jobj [("switch", jnats [f, h])]
  | .read v k => jobj [("read", jnats [v, k])]
  | .since t k => jobj [("readSince", jnats [t, k])]

def jread (s : RState Nat Nat) (v k : Nat) : String :=
  if v < s.gcAt then jobj [("read", jstr "expired")]
  else if s.applied < v then jobj [("read", jstr "pending")]
  else jobj [("value", jopt (readAt s.store v k))]

def replicaJson (name : String) (log : List (Writes Nat Nat)) (f h : Nat) (steps : List RTrace) :
    String :=
  let ckpt := fun f h => gc h (replica log f)
  let (results, _) := steps.foldl (fun (acc : List String × RState Nat Nat) st =>
    let s := acc.2
    let move := fun (a : RStep Nat Nat) => match rstep log s a with
      | some s' => (acc.1 ++ [jobj [("applied", "true"), ("version", toString s'.applied)]], s')
      | none => (acc.1 ++ [jobj [("applied", "false"), ("version", toString s.applied)]], s)
    match st with
    | .tail a b => move (.tail a b)
    | .switch f' h' => move (.switch f' h' (ckpt f' h'))
    | .read v k => (acc.1 ++ [jread s v k], s)
    | .since t k =>
      (acc.1 ++ [if s.applied < t then jobj [("read", jstr "pending")] else jread s s.applied k], s))
    ([], boot f h (ckpt f h))
  jobj [("name", jstr name),
    ("log", jarr (log.map fun ws => jarr (ws.map fun w => jarr [toString w.1, jopt w.2]))),
    ("checkpoint", jnats [f, h]), ("steps", jarr (steps.map jrtrace)), ("results", jarr results)]

/-- Versions 1..6 over keys 1..4: inserts, updates, deletes, and a key written twice. -/
def replicaLog : List (Writes Nat Nat) :=
  [[(1, some 10), (2, some 20)], [(1, some 11), (3, some 30)], [(2, none), (4, some 40)],
    [(3, some 31), (3, none), (1, some 12)], [(2, some 21), (4, none)], [(1, some 13), (3, some 32)]]

def readsAll : List RTrace :=
  (List.range 7).flatMap fun v => [1, 2, 3, 4].map fun k => .read v k

def replicaScenarios : List (String × Nat × Nat × List RTrace) :=
  [("a repeated or overlapping batch takes only the versions after the applied one",
      (0, 0, [.tail 1 2, .tail 1 2, .tail 2 4, .read 4 1, .read 2 1])),
    ("a batch that skips versions is rejected",
      (2, 1, [.tail 4 5, .read 4 3, .tail 3 3, .tail 4 5, .read 4 3, .read 5 2])),
    ("a read below the checkpoint's horizon expires",
      (3, 2, [.read 1 1, .read 2 1, .read 3 1, .read 4 1, .tail 4 6, .read 6 3])),
    ("a switch keeps the tail above the new checkpoint",
      (1, 0, [.tail 2 5, .read 2 1, .switch 3 3, .read 2 1, .read 3 1, .read 4 1, .read 5 4])),
    ("a switch past the applied version jumps ahead",
      (1, 1, [.tail 2 2, .switch 5 4, .read 5 2, .read 3 1, .tail 3 6, .read 6 1])),
    ("an older checkpoint is rejected", (3, 2, [.switch 2 1, .read 2 1, .read 3 3])),
    ("a read with a token waits until the replica applied it",
      (0, 0, [.since 3 4, .tail 1 2, .since 3 4, .tail 3 3, .since 3 4, .since 2 2, .tail 4 6,
        .since 3 4, .since 6 1]))]

def replicaGenerated : List (String × Nat × Nat × List RTrace) :=
  (List.range 6).flatMap fun f => (List.range (f + 1)).map fun h =>
    (s!"checkpoint at {f}, horizon {h}",
      (f, h, readsAll ++ ([(f + 1, f + 1), (f + 3, 6), (f + 1, 6)].filter (fun b => b.1 ≤ b.2)).map
        (fun b => RTrace.tail b.1 b.2) ++ readsAll ++
        [.switch (min 6 (f + 2)) (min 6 (f + 2))] ++ readsAll))


/-! ### Compactions -/

def jmstep : MStep → String
  | .flush f => jobj [("flush", toString f)]
  | .merge h i n => jobj [("merge", jnats [h, i, n])]

def compactionJson (name : String) (log : List (Writes Nat Nat)) (steps : List MStep) : String :=
  let (results, _) := steps.foldl (fun (acc : List String × MState Nat Nat) st =>
    let s := mstep log acc.2 st
    let versions := (List.range (s.flushed + 1)).filter (s.horizon ≤ ·)
    let reads := versions.map fun v =>
      jarr (toString v :: [1, 2, 3, 4].map fun k => jopt (readAt s.runs.flatten v k))
    (acc.1 ++ [jobj [("runs", toString s.runs.length), ("reads", jarr reads)]], s))
    ([], ⟨0, 0, []⟩)
  jobj [("name", jstr name),
    ("log", jarr (log.map fun ws => jarr (ws.map fun w => jarr [toString w.1, jopt w.2]))),
    ("steps", jarr (steps.map jmstep)), ("results", jarr results)]

def compactionScenarios : List (String × List MStep) :=
  [("a delete stays while an older run holds the key",
      [.flush 1, .flush 2, .flush 3, .merge 3 1 2, .merge 3 0 2]),
    ("a delete in the oldest run goes", [.flush 3, .flush 5, .merge 4 0 1, .merge 5 0 2]),
    ("versions above the horizon stay", [.flush 2, .flush 4, .flush 6, .merge 3 1 2, .merge 3 0 2]),
    ("a horizon past the flushed version", [.flush 1, .flush 2, .merge 4 0 2, .flush 4, .flush 6])]

def compactionGenerated : List (String × List MStep) :=
  (List.range 4).flatMap fun i => (List.range (4 - i)).flatMap fun m => (List.range 6).map fun h =>
    (s!"merge {m + 1} runs from {i} at {h + 1}",
      [.flush 1, .flush 3, .flush 4, .flush 6, .merge (h + 1) i (m + 1), .merge 6 0 4])

/-! ### Checkpoint collection -/

def jgstep : GStep → String
  | .publish v rs => jobj [("publish", jarr [toString v, jnats rs])]
  | .lease r v => jobj [("lease", jnats [r, v])]
  | .attach r v => jobj [("attach", jnats [r, v])]
  | .release r v => jobj [("release", jnats [r, v])]
  | .expire r => jobj [("expire", toString r)]
  | .collect keep bound => jobj [("collect", jnats [keep, bound])]

private def insertNat (x : Nat) : List Nat → List Nat
  | [] => [x]
  | y :: ys => if x ≤ y then x :: y :: ys else y :: insertNat x ys

private def sortedNats (xs : List Nat) : List Nat := (xs.eraseDups).foldr insertNat []

def ckptJson (name : String) (steps : List GStep) : String :=
  let (results, _) := steps.foldl (fun (acc : List String × GState) a =>
    let (ok, s') := match gstep acc.2 a with
      | some s' => (true, s')
      | none => (false, acc.2)
    (acc.1 ++ [jobj [("applied", toString ok), ("checkpoints", jnats (s'.ckpts.map (·.ver))),
      ("runs", jnats (sortedNats s'.runs))]], s'))
    ([], ⟨[], [], [], []⟩)
  jobj [("name", jstr name), ("steps", jarr (steps.map jgstep)), ("results", jarr results)]

def ckptScenarios : List (String × List GStep) :=
  [("collection keeps the newest checkpoints and the runs they name",
      [.publish 1 [1], .publish 2 [1, 2], .publish 3 [3], .collect 2 100, .collect 1 100]),
    ("a lease keeps the checkpoint a replica reads until it expires",
      [.publish 1 [1], .lease 0 1, .attach 0 1, .publish 2 [2], .publish 3 [3], .collect 1 100,
        .expire 0, .collect 1 100]),
    ("a switch keeps both checkpoints until the lease moves",
      [.publish 1 [1], .lease 0 1, .attach 0 1, .publish 2 [1, 2], .attach 0 2, .collect 1 100,
        .release 0 1, .lease 0 2, .collect 1 100, .publish 3 [3], .collect 1 100]),
    ("a read still running on the old checkpoint holds the lease after a switch",
      [.publish 1 [1], .lease 0 1, .attach 0 1, .publish 2 [2], .attach 0 2, .lease 0 2,
        .collect 1 100, .release 0 1, .lease 0 2, .collect 1 100]),
    ("a lease past the checkpoint a replica reads is rejected",
      [.publish 1 [1], .lease 0 1, .attach 0 1, .publish 2 [2], .lease 0 2, .collect 1 100]),
    ("attaching to a collected checkpoint or below the lease is rejected",
      [.publish 1 [1], .publish 2 [2], .collect 1 100, .lease 0 1, .attach 0 1, .attach 0 2,
        .lease 1 3, .attach 1 2, .attach 2 2]),
    ("the grace bound keeps superseded checkpoints",
      [.publish 1 [1], .publish 2 [2], .publish 3 [3], .collect 1 2, .collect 1 100]),
    ("a run stays while a kept checkpoint names it",
      [.publish 1 [1, 2], .publish 2 [2, 3], .collect 1 100, .publish 3 [3, 4], .collect 1 100]),
    ("publishing a version not newer than the last is rejected",
      [.publish 2 [1], .publish 2 [2], .publish 1 [3], .publish 3 [3]]),
    ("the oldest lease of several replicas sets the floor",
      [.publish 1 [1], .publish 2 [2], .publish 3 [3], .lease 0 2, .attach 0 3, .lease 1 1,
        .attach 1 1, .collect 1 100, .expire 1, .collect 1 100, .lease 0 3, .collect 1 100])]

def ckptGenerated : List (String × List GStep) :=
  [1, 2, 3, 4].flatMap fun v => [1, 2, 3].map fun keep =>
    (s!"a replica leasing checkpoint {v}, keeping the newest {keep}",
      [.publish 1 [1], .publish 2 [1, 2], .publish 3 [3], .publish 4 [3, 4], .lease 0 v,
        .attach 0 v, .collect keep 100, .publish 5 [5], .collect keep 100, .attach 0 5,
        .collect keep 100, .release 0 v, .lease 0 5, .collect keep 100])

/-! ### The log on an object store -/

def joaction : ObjectLog.Action → String
  | .claim w => jobj [("claim", toString w)]
  | .append w v x => jobj [("append", jnats [w, v, x])]
  | .checkpoint => jobj [("checkpoint", "true")]

/-- Each step with whether it commits, and the committed values after it. -/
def objectLogJson (name : String) (acts : List ObjectLog.Action) : String :=
  let (results, _) := acts.foldl (fun (acc : List String × List ObjectLog.Entry) a =>
    let (ok, log) := ObjectLog.step a acc.2
    (acc.1 ++ [jobj [("applied", toString ok), ("versions", jnats (ObjectLog.versions log))]], log))
    ([], [])
  jobj [("name", jstr name), ("steps", jarr (acts.map joaction)), ("results", jarr results)]

def objectLogScenarios : List (String × List ObjectLog.Action) :=
  [("one writer appends versions in order",
      [.claim 0, .append 0 1 10, .append 0 2 20, .append 0 3 30]),
    ("a version that doesn't follow the last is rejected",
      [.claim 0, .append 0 2 20, .append 0 1 10, .append 0 1 11, .append 0 3 30, .append 0 2 20]),
    ("a second writer takes over and the first is fenced",
      [.claim 0, .append 0 1 10, .claim 1, .append 0 2 20, .append 1 2 21, .append 0 3 30,
        .append 1 3 31]),
    ("a writer that lands before the takeover is read by the next",
      [.claim 0, .append 0 1 10, .append 0 2 20, .claim 1, .append 1 2 21, .append 1 3 31]),
    ("the newest of several claims holds the log",
      [.claim 0, .claim 1, .claim 2, .append 0 1 10, .append 1 1 11, .append 2 1 12, .claim 3,
        .append 2 2 22, .append 3 2 23]),
    ("a writer opens from a checkpoint and continues its versions",
      [.claim 0, .append 0 1 10, .append 0 2 20, .checkpoint, .claim 1, .append 1 1 11,
        .append 1 3 31, .append 0 4 40, .append 1 4 41]),
    ("a checkpoint of a log with claims only",
      [.claim 0, .checkpoint, .claim 1, .append 0 1 10, .append 1 1 11]),
    ("a writer goes on after its log was checkpointed",
      [.claim 0, .append 0 1 10, .checkpoint, .append 0 2 20, .checkpoint, .append 0 3 30,
        .claim 1, .append 1 4 41]),
    ("a fenced writer stays fenced after a checkpoint",
      [.claim 0, .append 0 1 10, .claim 1, .append 1 2 21, .checkpoint, .append 0 3 30,
        .append 1 3 31, .claim 0, .append 0 4 40])]

/-- Every order of four appends of two writers. Writer 0 takes the log over from writer 1, which
opens it again after two of them. -/
def objectLogGenerated : List (String × List ObjectLog.Action) :=
  (List.range 16).map fun n =>
    let picks := (List.range 4).map fun i => (n / 2 ^ i) % 2
    let (acts, _) := picks.foldl (fun (acc : List ObjectLog.Action × (Nat × Nat)) w =>
      let (a, b) := acc.2
      let v := if w = 0 then a else b
      (acc.1 ++ [.append w v (10 * v + w)], if w = 0 then (a + 1, b) else (a, b + 1))) ([], (1, 1))
    (s!"interleaving {picks}", [.claim 1, .claim 0] ++ acts.take 2 ++ [.claim 1] ++ acts.drop 2)

def fixture : String :=
  let commits := (commitScenarios ++ commitGenerated).map fun (n, w, ts) => commitJson n w ts
  let pipelines := (pipelineScenarios ++ pipelineGenerated).map fun (n, st) => pipelineJson n st
  let index := (indexScenarios ++ indexGenerated).map fun (n, ts) => indexJson n ts
  let epochs := epochScenarios.map fun (n, acts) => epochJson n acts
  let mirror := (mirrorScenarios ++ mirrorGenerated).map fun (n, log, as) => mirrorJson n log as
  let freshReads := freshReadLogs.map freshReadJson
  let marks := (marksScenarios ++ marksGenerated).map fun (n, s, as) => marksJson n s as
  let mirrorFiles := (filesScenarios ++ filesGenerated).map fun (n, log, st) => filesJson n log st
  let replicas := (replicaScenarios ++ replicaGenerated).map fun (n, f, h, st) =>
    replicaJson n replicaLog f h st
  let compactions := (compactionScenarios ++ compactionGenerated).map fun (n, st) =>
    compactionJson n replicaLog st
  let ckpts := (ckptScenarios ++ ckptGenerated).map fun (n, st) => ckptJson n st
  let objectLogs := (objectLogScenarios ++ objectLogGenerated).map fun (n, as) => objectLogJson n as
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe oltp-traces (do not edit by hand)\",\n" ++
  "  \"commits\": [\n" ++ ",\n".intercalate (commits.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"pipelines\": [\n" ++ ",\n".intercalate (pipelines.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"index\": [\n" ++ ",\n".intercalate (index.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"epochs\": [\n" ++ ",\n".intercalate (epochs.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"mirror\": [\n" ++ ",\n".intercalate (mirror.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"freshReads\": [\n" ++ ",\n".intercalate (freshReads.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"mirrorMarks\": [\n" ++ ",\n".intercalate (marks.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"mirrorFiles\": [\n" ++ ",\n".intercalate (mirrorFiles.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"replicas\": [\n" ++ ",\n".intercalate (replicas.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"compactions\": [\n" ++ ",\n".intercalate (compactions.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"checkpoints\": [\n" ++ ",\n".intercalate (ckpts.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"objectLogs\": [\n" ++ ",\n".intercalate (objectLogs.map ("    " ++ ·)) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.Oltp.Traces
