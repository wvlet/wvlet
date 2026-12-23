/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the L-Store catalog model, exported as JSON so that a Scala test can replay
them against a committer and versioned relations. Each case submits batches of transactions; batch
k is committed at seq k. For each batch the fixture gives which transactions the committer
accepts (`validateBatch`), and for every N from 0 to the last seq the tables and files a read at N
sees (`readCat` over the versioned rows, which `catalog_read_replay` proves equal to replaying
records 1..N).

The cases are hand-written scenarios (recreate of a dropped name, rename then reuse of the old
name, a name taken twice in one batch, a drop inside the transaction that created the table, a
transaction rejected as a whole, appends in one batch), plus every choice of three single-op
transactions in batches 2 and 3 from six operations, after `create a` in batch 1.

`pruning` lists `mayMatch` of the pruning model (`Pruning.mayMatch`, proved sound by
`mayMatch_sound`) over a grid of a file's row count, its statistics of column 0 (none, or each
choice of unknown or known min and max, and of no or all nulls), and predicates on column 0, alone
or with a range on column 1 that the file's column 1 statistics exclude.

`partitionSets` are runs of the partition-set model (`PartitionSets.runS`, which `run_vis` proves equal to the
pointer bookkeeping of `PartitionSets.Tbl`, and `attach_as_add` to the same run with inline files): a
table created at seq 1, then one operation per seq from 2, each an add, an attach, a retire, a
retire-all, or a clone that later operations go to. For each step the fixture gives whether it
applies and the visible file ids after it, `expiry` gives for each floor (the operations applied
at it) the files and partition-set pointers expiry keeps (`Expiry.keepIds` and `Expiry.keepPtrs`,
which `expire_keeps` and `expire_keeps_ptr` prove hold every one a retained read uses), `dropped`
gives, for the table dropped after the last operation while the drop is protected, the files expiry
keeps past the drop (`Expiry.dropFloor`, `dropped_keeps`) and the files a restore reads
(`restore_after_expire`), `restoredExpiry` gives, for the table then dropped and restored with its
files unchanged, the files expiry keeps at each floor, the drop's included (`Expiry.keepVis`,
`expire_keeps_vis`), and `roots` gives for each prefix of the operations
the root a compaction after it writes (`Roots.rootAt`): its bound (the first operation it doesn't
cover) and the ids of its live and history files, which `read_root` proves give every read the
statistics of full replay. `rewriteRuns` are runs of the rewrite model (`Rewrite.run`, of which
`rows_every_version`, `rewrite_after_delete`, `delete_after_rewrites`, and
`delete_accepted_unless_overlap` hold) on a table created at seq 1: appends, rewrites, and deletes
under `NoMatchingFileSince` with the rewrite skip, one per seq from 2, each file holding the values
of column 0 the run gives it; for each step the fixture gives whether it is accepted and the live
files and their rows. `partitionSetPruning` lists `mayMatch` of a pointer over two
files (`PartitionSets.pointerFile`, proved never to skip a pointer holding a matching row) for each pair
of the pruning grid's statistics and each range on column 0.

`subscriptions` gives, for each partition-set run and each cursor (the operations applied at it),
the floor an expiry pass records when the policy alone would retain only the last version
(`Subscriptions.capFloor`) and the files it keeps, which `cap_keeps` proves hold every file
`changes` from the cursor reads. `staleSubscriptions` lists whether a pass pins a subscription with
or without a stale record, and whether a read that starts then succeeds (`Subscriptions.pinned`,
`readOk`, `stale_read_keeps`).

`requestRuns` are runs of attempts that commit under request ids (`Requests.run`, of which
`run_once` holds): every four steps out of batches of attempts and horizons. For each step the
fixture gives the last version after it, how many attempts have committed, and the version at or
above the horizon that each request committed at.

`mergeBaseRuns` are runs of branch events (`MergeBase.run`): forks, commits, and merges of a head,
from an empty log. For each the fixture gives every branch's head as `[branch, seq]` of the log that
holds it and its clock, the merge base of each pair of branches (`MergeBase.base`, which
`base_lowest` proves is the lowest common ancestor) or the candidates when there is none, and the
oldest version of each branch's log another head names (`MergeBase.pins`, `pins_keep`).

`merge3` gives, for every combination of no file and three contents at the base, in the target, and
in the source, whether a merge conflicts and the entry it leaves (`Merge.merge3`), with a content
merge that always conflicts, as for binary files.

`horizon` lists, for horizons 0 to 5, pinned versions (none, a snapshot at 1, snapshots at 2 and 4),
and past reads at versions 1 to 5, whether the horizon commit rule accepts the read
(`Horizon.pastOk`, which `validate_root` proves makes validation the same on a pruned root).
-/
import WvletFormal.LogCatalog.Commit
import WvletFormal.LogCatalog.Merge
import WvletFormal.LogCatalog.MergeBase
import WvletFormal.LogCatalog.Pruning
import WvletFormal.LogCatalog.PartitionSets
import WvletFormal.LogCatalog.Roots
import WvletFormal.LogCatalog.Expiry
import WvletFormal.LogCatalog.Schema
import WvletFormal.LogCatalog.Rewrite
import WvletFormal.LogCatalog.DeleteFiles
import WvletFormal.LogCatalog.Horizon
import WvletFormal.LogCatalog.Requests
import WvletFormal.LogCatalog.Workspace
import WvletFormal.LogCatalog.PathChanges
import WvletFormal.LogCatalog.Subscriptions

namespace Wvlet.LogCatalog.Traces

open Wvlet.LogCatalog

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

def jid (i : Id) : String := jarr [toString i.1, toString i.2.1, toString i.2.2]

/-- A schema: `null` for `main`. -/
def jsch : Sch → String
  | none => "null"
  | some s => jid s

def jop : Op → String
  | .create s n => jobj [("op", jstr "create"), ("schema", jsch s), ("name", jstr n)]
  | .drop t => jobj [("op", jstr "drop"), ("table", jid t)]
  | .rename t s n =>
    jobj [("op", jstr "rename"), ("table", jid t), ("schema", jsch s), ("name", jstr n)]
  | .append t => jobj [("op", jstr "append"), ("table", jid t)]
  | .createSchema n => jobj [("op", jstr "createSchema"), ("name", jstr n)]
  | .dropSchema s => jobj [("op", jstr "dropSchema"), ("schema", jid s)]
  | .renameSchema s n => jobj [("op", jstr "renameSchema"), ("schema", jid s), ("name", jstr n)]

/-- Whether the committer accepts each transaction, as `validateBatch` decides. -/
def accepted (c : Cat) (seq n : Nat) : List Tx → List Bool
  | [] => []
  | tx :: txs =>
    if validTx c seq n 0 tx then true :: accepted (applyTx c seq n 0 tx) seq (n + 1) txs
    else false :: accepted c seq n txs

/-- Commit each batch in turn: the records and the accepted flags. -/
def commitAll (batches : List (List Tx)) : List (List Tx) × List (List Bool) :=
  let step := fun (acc : Cat × Nat × List (List Tx) × List (List Bool)) (txs : List Tx) =>
    let (c, seq, records, flags) := acc
    let seq' := seq + 1
    let r := validateBatch c seq' 0 txs
    (replayRecord c seq' 0 r, seq', records ++ [r], flags ++ [accepted c seq' 0 txs])
  let (_, _, records, flags) := batches.foldl step (Cat.empty, 0, [], [])
  (records, flags)

def jread (c : Cat) (N : Nat) : String :=
  jobj [("seq", toString N),
    ("tables", jarr (c.tables.map fun (i, s, n) => jarr [jid i, jsch s, jstr n])),
    ("files", jarr (c.files.map fun (i, t) => jarr [jid i, jid t])),
    ("schemas", jarr (c.schemas.map fun (i, n) => jarr [jid i, jstr n]))]

def caseJson (name : String) (batches : List (List Tx)) : String :=
  let (records, flags) := commitAll batches
  let v := versioned records
  let reads := (List.range (batches.length + 1)).map fun N => jread (readCat v N) N
  jobj [("name", jstr name),
    ("batches", jarr (batches.map fun txs => jarr (txs.map fun tx => jarr (tx.map jop)))),
    ("accepted", jarr (flags.map fun fs => jarr (fs.map toString))),
    ("reads", jarr reads)]

def A : Id := (1, 0, 0)
def S : Id := (1, 0, 0)
def B : Id := (1, 1, 0)

def scenarios : List (String × List (List Tx)) :=
  [("recreate a dropped name",
      [[[.create none "a"]], [[.append A]], [[.drop A]], [[.create none "a"]], [[.append (4, 0, 0)]]]),
    ("rename, then reuse the old name",
      [[[.create none "a"]], [[.rename A none "b"]], [[.create none "a"]], [[.drop A]]]),
    ("rename to a taken name is rejected",
      [[[.create none "a"], [.create none "b"]], [[.rename A none "b"]], [[.rename B none "c"], [.rename A none "b"]]]),
    ("one name created twice in a batch",
      [[[.create none "a"], [.create none "a"], [.create none "c"]]]),
    ("create and drop in one transaction",
      [[[.create none "a", .drop A]], [[.create none "a"]]]),
    ("a transaction is rejected as a whole",
      [[[.create none "a"]], [[.append A, .drop A, .append A]], [[.append A, .create none "b"]]]),
    ("a drop before an append in one batch",
      [[[.create none "a"]], [[.drop A], [.append A], [.create none "a"]]]),
    ("appends in one batch never conflict",
      [[[.create none "a"], [.create none "b"]], [[.append A], [.append B], [.append A, .append B]]]),
    ("swap two names in one transaction",
      [[[.create none "a"], [.create none "b"]], [[.rename A none "t", .rename B none "a", .rename A none "b"]]]),
    ("drop of an unknown or dropped table is rejected",
      [[[.create none "a"]], [[.drop (9, 0, 0)], [.drop A]], [[.drop A]], [[.rename A none "a"]]]),
    ("a dropped name is free later in the batch",
      [[[.create none "a"]], [[.drop A], [.create none "a"], [.append (2, 1, 0)]]]),
    ("rename to the same name is rejected",
      [[[.create none "a"]], [[.rename A none "a"]]]),
    ("an empty batch takes a seq",
      [[[.create none "a"]], [], [[.drop A]]]),
    ("a table name is taken per schema",
      [[[.createSchema "s"]], [[.create (some S) "a"], [.create none "a"], [.create (some S) "a"]],
        [[.rename (2, 0, 0) none "a"], [.rename (2, 1, 0) (some S) "b"]]]),
    ("a rename moves a table across schemas",
      [[[.createSchema "s", .create none "a"]], [[.rename (1, 0, 1) (some S) "a"]],
        [[.dropSchema S], [.rename (1, 0, 1) none "a", .dropSchema S]]]),
    ("a schema with a table can't be dropped",
      [[[.createSchema "s"]], [[.create (some S) "a"]], [[.dropSchema S], [.drop (2, 0, 0)]],
        [[.dropSchema S]], [[.create (some S) "b"]]]),
    ("a table can't be created in a dropped or unknown schema",
      [[[.createSchema "s"]], [[.dropSchema S]], [[.create (some S) "a"], [.create (some (9, 0, 0)) "a"]],
        [[.createSchema "s"]], [[.create (some (4, 0, 0)) "a"]]]),
    ("schema names are unique ignoring case and reserved",
      [[[.createSchema "s"], [.createSchema "S"], [.createSchema "main"], [.createSchema "System"],
        [.createSchema "$x"], [.createSchema ""], [.createSchema "t"]],
        [[.renameSchema S "T"], [.renameSchema S "s"], [.renameSchema S "u"]],
        [[.renameSchema (1, 1, 0) "s"], [.createSchema "u"], [.createSchema "U"]]]),
    ("a schema rename keeps its tables",
      [[[.createSchema "s", .create (some (1, 0, 0)) "a"]], [[.renameSchema S "r"]],
        [[.append (1, 0, 1)], [.create (some S) "a"]]]),
    ("create a schema and a table in one transaction, then drop both",
      [[[.createSchema "s", .create (some S) "a"]],
        [[.createSchema "s", .create (some (2, 0, 0)) "a"], [.dropSchema S, .drop (1, 0, 1)],
          [.drop (1, 0, 1), .dropSchema S]],
        [[.createSchema "s", .create (some (3, 0, 0)) "a"]]])]


/-- Six single-op transactions over A, created in batch 1, and the first table of batch 2. -/
def alphabet : List Op :=
  [.create none "a", .create none "b", .drop A, .rename A none "b", .append A, .append (2, 0, 0)]

def generated : List (String × List (List Tx)) :=
  alphabet.flatMap fun x => alphabet.flatMap fun y => alphabet.map fun z =>
    ("generated", [[[.create none "a"]], [[x], [y]], [[z]]])

/--
Six single-op transactions over schema S and table T, both created in batch 1, and the first
schema of batch 2.
-/
def nsAlphabet : List Op :=
  [.createSchema "r", .dropSchema S, .renameSchema S "r", .create (some S) "a",
    .rename (1, 0, 1) none "a", .create (some (2, 0, 0)) "b"]

def nsGenerated : List (String × List (List Tx)) :=
  nsAlphabet.flatMap fun x => nsAlphabet.flatMap fun y => nsAlphabet.map fun z =>
    ("generated schemas", [[[.createSchema "s", .create (some S) "a"]], [[x], [y]], [[z]]])

/-! ### Pruning -/

def jopt : Option Int → String
  | none => "null"
  | some x => toString x

def statOptions : List (Option Pruning.Stat) :=
  none :: ([none, some 2].flatMap fun mn => [none, some 5].flatMap fun mx =>
    [0, 3].map fun nl => some { col := 0, min := mn, max := mx, nulls := nl })

def rangeOptions : List Pruning.Range :=
  [none, some 1, some 3, some 6].flatMap fun lo =>
    [none, some 1, some 4, some 6].map fun hi => { col := 0, lo := lo, hi := hi }

/-- Column 1 holds 1..9, so a range below 1 on it excludes the file. -/
def col1 : Pruning.Stat := { col := 1, min := some 1, max := some 9, nulls := 0 }

def pruningCases : List (Nat × List Pruning.Stat × List Pruning.Range) :=
  [0, 3].flatMap fun n => statOptions.flatMap fun st => rangeOptions.flatMap fun r =>
    let stats := st.toList
    [(n, stats, [r]), (n, stats ++ [col1], [r, { col := 1, lo := none, hi := some 0 }])]

def pruningJson : Nat × List Pruning.Stat × List Pruning.Range → String
  | (n, stats, p) =>
    let f : Pruning.File := { rows := List.replicate n [], stats := stats }
    jobj [("rows", toString n),
      ("stats", jarr (stats.map fun s =>
        jarr [toString s.col, jopt s.min, jopt s.max, toString s.nulls])),
      ("predicate", jarr (p.map fun r => jarr [toString r.col, jopt r.lo, jopt r.hi])),
      ("mayMatch", toString (Pruning.mayMatch f p))]

/-! ### Partition sets -/


def jsetOp : PartitionSets.Op Unit → String
  | .add fs => jobj [("op", jstr "add"), ("files", toString fs.length)]
  | .attach fs => jobj [("op", jstr "attach"), ("files", toString fs.length)]
  | .retire i => jobj [("op", jstr "retire"), ("file", jarr [toString i.1, toString i.2])]
  | .retireAll => jobj [("op", jstr "retire_all")]
  | .clone => jobj [("op", jstr "clone")]

/-- Whether each operation applies, and the visible file ids after it. -/
def setSteps : List (PartitionSets.FileId × Unit) → Nat → List (PartitionSets.Op Unit) →
    List (Bool × List (PartitionSets.FileId × Unit))
  | _, _, [] => []
  | s, n, op :: ops =>
    let ok := op.valid s
    let s' := if ok then PartitionSets.stepS s n op else s
    (ok, s') :: setSteps s' (n + 1) ops

def jids (s : List (PartitionSets.FileId × Unit)) : String :=
  jarr (s.map fun (i, _) => jarr [toString i.1, toString i.2])

def setCaseJson (name : String) (ops : List (PartitionSets.Op Unit)) : String :=
  let steps := setSteps [] 2 ops
  jobj [("name", jstr name),
    ("ops", jarr (ops.map jsetOp)),
    ("valid", jarr (steps.map fun (ok, _) => toString ok)),
    ("reads", jarr (steps.map fun (_, s) => jids s)),
    ("roots", jarr ((List.range (ops.length + 1)).map fun k =>
      let r := Roots.rootAt 2 (ops.take k)
      jobj [("bound", toString r.bound), ("live", jids r.live), ("hist", jids r.hist)])),
    ("expiry", jarr ((List.range (ops.length + 1)).map fun f =>
      jobj [("floor", toString f),
        ("files", jarr ((Expiry.keepIds 2 ops f []).eraseDups.map fun i =>
          jarr [toString i.1, toString i.2])),
        ("sets", jarr ((Expiry.keepPtrs (PartitionSets.Op.clone :: ops) (f + 1) []).eraseDups.map toString))])),
    ("dropped", let d := ops.length
      jobj [("files", jarr ((Expiry.keepIds 2 ops (Expiry.dropFloor (d + 1) d true) []).eraseDups.map
          fun i => jarr [toString i.1, toString i.2])),
        ("restored", jids (PartitionSets.runS [] 2 (ops.take d)))]),
    ("subscriptions", jarr ((List.range (ops.length + 1)).map fun c =>
      let f := Subscriptions.capFloor 0 ops.length [c]
      jobj [("cursor", toString c), ("floor", toString f),
        ("files", jarr ((Expiry.keepIds 2 ops f []).eraseDups.map fun i =>
          jarr [toString i.1, toString i.2]))])),
    ("restoredExpiry", let hs := ops.map Expiry.Ev.op ++ [.drop, .restore]
      jarr ((List.range (hs.length + 1)).map fun f =>
        jobj [("floor", toString f),
          ("files", jarr ((Expiry.keepVis 2 hs f []).eraseDups.map fun i =>
            jarr [toString i.1, toString i.2]))]))]

def files (k : Nat) : List Unit := List.replicate k ()

def setScenarios : List (String × List (PartitionSets.Op Unit)) :=
  [("retire one file of a pointer, then all",
      [.attach (files 3), .retire (2, 1), .retire (2, 1), .retireAll, .attach (files 1)]),
    ("a clone retires inherited inline and pointer files",
      [.add (files 2), .attach (files 2), .clone, .retire (2, 0), .retire (3, 1), .retireAll,
        .add (files 1)]),
    ("a clone of a clone",
      [.attach (files 2), .clone, .attach (files 1), .clone, .retire (2, 0), .retire (4, 0),
        .retireAll]),
    ("an empty pointer", [.attach [], .add (files 1), .retire (2, 0), .retireAll]),
    ("retire a file past the pointer's end", [.attach (files 2), .retire (2, 2), .retire (2, 1)])]

/-- Operations at seqs 4..6 after an add (seq 2) and an attach of three files (seq 3). -/
def setAlphabet : List (PartitionSets.Op Unit) :=
  [.add (files 1), .attach (files 2), .retire (2, 0), .retire (3, 1), .retire (3, 3), .retireAll,
    .clone, .attach []]

def setGenerated : List (String × List (PartitionSets.Op Unit)) :=
  setAlphabet.flatMap fun x => setAlphabet.flatMap fun y => setAlphabet.map fun z =>
    ("generated", [.add (files 1), .attach (files 3), x, y, z])

def setPruningJson : Option Pruning.Stat × Option Pruning.Stat × Pruning.Range → String
  | (a, b, r) =>
    let file := fun (st : Option Pruning.Stat) =>
      ({ rows := List.replicate 3 [], stats := st.toList } : Pruning.File)
    let fs := [file a, file b]
    let jfile := fun (st : Option Pruning.Stat) =>
      jobj [("rows", "3"), ("stats", jarr (st.toList.map fun s =>
        jarr [toString s.col, jopt s.min, jopt s.max, toString s.nulls]))]
    jobj [("files", jarr [jfile a, jfile b]),
      ("predicate", jarr [jarr [toString r.col, jopt r.lo, jopt r.hi]]),
      ("mayMatch", toString (Pruning.mayMatch (PartitionSets.pointerFile [0] fs) [r]))]

def setPruningCases : List (Option Pruning.Stat × Option Pruning.Stat × Pruning.Range) :=
  statOptions.flatMap fun a => statOptions.flatMap fun b => rangeOptions.map fun r => (a, b, r)

def jty : Schema.Ty → String
  | .int => jstr "int"
  | .long => jstr "long"
  | .double => jstr "double"
  | .str => jstr "string"

def jstep : Schema.Step → String
  | .write => jobj [("step", jstr "write")]
  | .change (.add n t) => jobj [("step", jstr "add"), ("name", jstr n), ("type", jty t)]
  | .change (.drop n) => jobj [("step", jstr "drop"), ("name", jstr n)]
  | .change (.rename a b) => jobj [("step", jstr "rename"), ("from", jstr a), ("to", jstr b)]
  | .change (.widen n t) => jobj [("step", jstr "widen"), ("name", jstr n), ("type", jty t)]

def jval : Schema.Val → String
  | none => "null"
  | some v => toString v

/-- Whether a step applies to the state: a write always does. -/
def applies (st : Schema.St) : Schema.Step → Bool
  | .write => true
  | .change c => (Schema.apply st.next st.cur c).isSome

/-- The rows a read sees, each file read by id, by the first column's value. -/
def schemaRows (st : Schema.St) : List (List Schema.Val) :=
  let rows := st.files.map fun p => Schema.read p.1 st.cur
  rows.mergeSort fun x y => (x.head?.join.getD 0) ≤ (y.head?.join.getD 0)

def schemaSteps : Schema.St → List Schema.Step → List String
  | _, [] => []
  | st, x :: xs =>
    let ok := applies st x
    let st' := Schema.step st x
    jobj [("applied", toString ok),
      ("columns", jarr (st'.cur.map fun c => jarr [jstr c.name, jty c.ty])),
      ("rows", jarr ((schemaRows st').map fun r => jarr (r.map jval)))] :: schemaSteps st' xs

def schemaStart : Schema.Schema := [⟨0, "a", .long⟩, ⟨1, "b", .int⟩]

def schemaCaseJson (name : String) (steps : List Schema.Step) : String :=
  jobj [("name", jstr name), ("steps", jarr (steps.map jstep)),
    ("after", jarr (schemaSteps (Schema.start schemaStart) steps))]

def schemaScenarios : List (String × List Schema.Step) :=
  let w := Schema.Step.write
  let ch := Schema.Step.change
  [("rename, add, widen, drop, add again",
      [w, ch (.rename "b" "bb"), w, ch (.add "c" .str), w, ch (.widen "bb" .long), w,
        ch (.drop "c"), w, ch (.add "c" .str), w]),
    ("drop and add a column of the same name", [w, ch (.drop "b"), w, ch (.add "b" .int), w]),
    ("rename back and forth", [w, ch (.rename "b" "c"), w, ch (.rename "c" "b"), w]),
    ("swap names through a third", [w, ch (.add "c" .int), w, ch (.rename "b" "x"),
      ch (.rename "c" "b"), ch (.rename "x" "c"), w]),
    ("widen int to long to double", [w, ch (.widen "b" .long), w, ch (.widen "b" .double), w]),
    ("refused changes", [w, ch (.drop "z"), ch (.add "a" .int), ch (.rename "b" "a"),
      ch (.widen "a" .int), w])]

def schemaAlphabet : List Schema.Change :=
  [.add "c" .str, .add "b" .int, .drop "b", .drop "c", .rename "b" "bb", .rename "bb" "b",
    .widen "b" .long, .widen "b" .double]

def changeName : Schema.Change → String
  | .add n _ => s!"add {n}"
  | .drop n => s!"drop {n}"
  | .rename a b => s!"rename {a} {b}"
  | .widen n .long => s!"widen {n} long"
  | .widen n _ => s!"widen {n} double"

def schemaGenerated : List (String × List Schema.Step) :=
  schemaAlphabet.flatMap fun x => schemaAlphabet.map fun y =>
    (s!"generated {changeName x}, {changeName y}",
      [.write, .change x, .write, .change y, .write])


/-! ### Rewrite runs -/

/-- An operation of a rewrite run, with the values of column 0 of each file it adds. -/
inductive ROp where
  | append (files : List (List Int))
  | rewrite (srcs : List Rewrite.Key) (files : List (List Int))
  | delete (base : Nat) (lo hi : Int) (retire : List Rewrite.Key) (files : List (List Int))

def ROp.files : ROp → List (List Int)
  | .append fs => fs
  | .rewrite _ fs => fs
  | .delete _ _ _ _ fs => fs

def ROp.toOp : ROp → Rewrite.Op
  | .append fs => .append fs.length
  | .rewrite srcs fs => .rewrite srcs fs.length
  | .delete b lo hi r fs => .delete b [⟨0, some lo, some hi⟩] r fs.length

/-- A file of rows holding the values, with exact statistics. -/
def fileOf (vals : List Int) : Pruning.File :=
  { rows := vals.map fun v => [some v],
    stats := match vals.min?, vals.max? with
      | some a, some b => [⟨0, some a, some b, 0⟩]
      | _, _ => [] }

/-- The files of a run that starts at seq 2: file `n` of the operation at seq `q`. -/
def runFiles (ops : List ROp) (k : Rewrite.Key) : Pruning.File :=
  fileOf (((ops.getD (k.1 - 2) (.append [])).files).getD k.2 [])

def jkey (k : Rewrite.Key) : String := jarr [toString k.1, toString k.2]

def jints (vs : List Int) : String := jarr (vs.map toString)

def jrop : ROp → String
  | .append fs => jobj [("op", jstr "append"), ("files", jarr (fs.map jints))]
  | .rewrite srcs fs =>
    jobj [("op", jstr "rewrite"), ("srcs", jarr (srcs.map jkey)), ("files", jarr (fs.map jints))]
  | .delete b lo hi r fs =>
    jobj [("op", jstr "delete"), ("base", toString b), ("lo", toString lo), ("hi", toString hi),
      ("retire", jarr (r.map jkey)), ("files", jarr (fs.map jints))]

def rewriteSteps (F : Rewrite.Key → Pruning.File) : Rewrite.State → Nat → List ROp → List String
  | _, _, [] => []
  | s, q, op :: ops =>
    let ok := Rewrite.valid F s op.toOp
    let s' := Rewrite.step F s q op.toOp
    let rows := (Rewrite.rowsS F s').filterMap fun r => (r.head?).join
    jobj [("accepted", toString ok), ("files", jarr ((Rewrite.keys s').map jkey)),
      ("rows", jints rows)] :: rewriteSteps F s' (q + 1) ops

def rewriteCaseJson (name : String) (ops : List ROp) : String :=
  jobj [("name", jstr name), ("ops", jarr (ops.map jrop)),
    ("steps", jarr (rewriteSteps (runFiles ops) [] 2 ops))]

def rewriteScenarios : List (String × List ROp) :=
  [("appends and a rewrite keep the rows",
      [.append [[1]], .append [[2]], .append [[3]], .rewrite [(2, 0), (3, 0), (4, 0)] [[1, 2, 3]],
        .append [[4]]]),
    ("a rewrite into two files",
      [.append [[1]], .append [[2]], .append [[3]], .rewrite [(2, 0), (3, 0), (4, 0)] [[1, 2], [3]]]),
    ("a rewrite of a retired file is rejected",
      [.append [[1]], .append [[5]], .delete 3 5 5 [(3, 0)] [], .rewrite [(2, 0), (3, 0)] [[1, 5]]]),
    ("a rewrite after a delete of other files is accepted",
      [.append [[1]], .append [[5]], .append [[7]], .delete 4 7 7 [(4, 0)] [],
        .rewrite [(2, 0), (3, 0)] [[1, 5]]]),
    ("a delete after a rewrite of its base's files is accepted",
      [.append [[1]], .append [[9]], .append [[5]], .rewrite [(2, 0), (3, 0)] [[1, 9]],
        .delete 4 4 6 [(4, 0)] []]),
    ("a delete after a rewrite of a file it retires is rejected",
      [.append [[1]], .append [[5]], .rewrite [(2, 0), (3, 0)] [[1, 5]],
        .delete 3 5 5 [(3, 0)] []]),
    ("a rewrite of a file added after the delete's base is checked by statistics",
      [.append [[1]], .append [[9]], .rewrite [(2, 0), (3, 0)] [[1, 9]], .delete 2 4 10 [] []]),
    ("a second rewrite of a rewritten file keeps the skip",
      [.append [[1]], .append [[9]], .append [[3]], .append [[5]],
        .rewrite [(2, 0), (3, 0)] [[1, 9]], .rewrite [(6, 0), (4, 0)] [[1, 9, 3]],
        .delete 5 5 5 [(5, 0)] []]),
    ("a rewrite with a source after the base loses the skip",
      [.append [[1]], .append [[9]], .append [[3]], .rewrite [(2, 0), (4, 0)] [[1, 3]],
        .delete 3 2 2 [] []]),
    ("an append after the base that may match is a conflict",
      [.append [[1]], .append [[5]], .delete 2 5 5 [] []]),
    ("rewrites after appends never conflict",
      [.append [[1]], .append [[2]], .append [[3]], .rewrite [(2, 0), (3, 0)] [[1, 2]],
        .append [[4]], .rewrite [(4, 0), (5, 0)] [[3, 4]], .rewrite [(6, 0), (7, 0)] [[1, 2, 3, 4]]])]

/-- Rewrites and deletes from a base of three appends, in both orders. -/
def rewriteAlphabet : List (List Rewrite.Key × List (List Int)) :=
  [([(2, 0), (3, 0)], [[1, 5]]), ([(3, 0), (4, 0)], [[5, 9]]), ([(2, 0)], [[1]])]

def deleteAlphabet : List ROp :=
  [.delete 4 5 5 [(3, 0)] [], .delete 4 9 9 [(4, 0)] [], .delete 4 4 6 [(3, 0)] [],
    .delete 4 2 3 [] [], .delete 4 0 9 [(2, 0), (3, 0), (4, 0)] []]

def rewriteGenerated : List (String × List ROp) :=
  let base : List ROp := [.append [[1]], .append [[5]], .append [[9]]]
  rewriteAlphabet.zipIdx.flatMap fun ((srcs, fs), i) => deleteAlphabet.zipIdx.flatMap fun (d, j) =>
    [(s!"generated rewrite {i}, then delete {j}", base ++ [.rewrite srcs fs, d]),
      (s!"generated delete {j}, then rewrite {i}", base ++ [d, .rewrite srcs fs])]

/-! ### Delete-file runs -/

open Wvlet.Oltp.Mirror in
/-- The rows `[[k, v], ...]` in key, then value order. -/
def jrows (rs : List (Int × Int)) : String :=
  jarr ((rs.mergeSort fun a b => decide (a.1 < b.1) || (decide (a.1 = b.1) && decide (a.2 ≤ b.2))).map
    fun r => jarr [toString r.1, toString r.2])

def jnats (ns : List Nat) : String := jarr (ns.map toString)

open Wvlet.Oltp.Mirror in
/-- An operation of a delete-file run, with what the writer computes at its base. -/
def jdop (hist : List DeleteFiles.State) (q : Nat) : DeleteFiles.Op → String
  | .append rows => jobj [("op", jstr "append"), ("rows", jrows rows)]
  | .cut keys rows =>
    jobj [("op", jstr "cut"), ("keys", jarr (keys.map toString)), ("rows", jrows rows)]
  | .compact b ids rm =>
    let bL := (DeleteFiles.stateAt hist b).L
    let pick := DeleteFiles.pickIds ids
    jobj [("op", jstr "compact"), ("base", toString b), ("ids", jnats ids), ("rm", jnats rm),
      ("since", toString (compactSince bL pick)),
      ("rows", jrows ((sources bL pick).flatMap (visible bL.dels))), ("seq", toString q)]
  | .retire rm => jobj [("op", jstr "retire"), ("rm", jnats rm)]
  | .delete b lo hi ids =>
    jobj [("op", jstr "delete"), ("base", toString b), ("lo", toString lo), ("hi", toString hi),
      ("ids", jnats ids),
      ("rows", jrows (DeleteFiles.keptRows (DeleteFiles.stateAt hist b).L lo hi ids))]
  | .guarded b rows => jobj [("op", jstr "guarded"), ("base", toString b), ("rows", jrows rows)]

open Wvlet.Oltp.Mirror in
def deleteSteps (hist : List DeleteFiles.State) (s : DeleteFiles.State) (q : Nat) :
    List DeleteFiles.Op → List (String × String)
  | [] => []
  | op :: ops =>
    let (ok, s') := DeleteFiles.step hist s q op
    (jdop hist q op,
      jobj [("accepted", toString ok), ("files", jnats (s'.L.files.map (·.id))),
        ("dels", jnats (s'.L.dels.map (·.seq))), ("rows", jrows (view s'.L))]) ::
      deleteSteps (hist ++ [s']) s' (q + 1) ops

def deleteCaseJson (name : String) (ops : List DeleteFiles.Op) : String :=
  let steps := deleteSteps [DeleteFiles.State.init] DeleteFiles.State.init 2 ops
  jobj [("name", jstr name), ("ops", jarr (steps.map (·.1))), ("steps", jarr (steps.map (·.2)))]

open DeleteFiles.Op in
def deleteScenarios : List (String × List DeleteFiles.Op) :=
  [("a cut hides older rows, not its own",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)]]),
    ("a key cut twice shows the last cut's row",
      [append [(1, 10), (2, 20)], cut [2] [(2, 21)], cut [2] [(2, 22)]]),
    ("a cut that only deletes",
      [append [(1, 10), (2, 20)], cut [1, 3] []]),
    ("a compaction applies the deletes and retires them",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)], compact 3 [2] [3]]),
    ("a compaction of every file retires every delete",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)], cut [2] [(2, 21)], compact 4 [2, 3, 4] [3, 4]]),
    ("a retire of a delete that still hides a row is rejected",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)], retire [3]]),
    ("a retire after a compaction applied the delete is accepted",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)], compact 3 [2] [], retire [3]]),
    ("a compaction keeps a delete committed after its base",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)], cut [2] [], compact 3 [2] [3]]),
    ("a compaction that retires a delete it didn't apply is rejected",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)], cut [2] [], compact 3 [2] [4]]),
    ("a compaction of a retired file is rejected",
      [append [(1, 10)], append [(2, 20)], compact 3 [2] [], compact 3 [2, 3] []]),
    ("a cut after a compaction hides the compacted row",
      [append [(1, 10), (2, 20)], cut [1] [(1, 11)], compact 3 [2, 3] [3], cut [2] [(2, 22)]]),
    ("a copy-on-write delete after a cut of a key in its range is rejected",
      [append [(1, 10), (5, 50)], cut [5] [], delete 2 4 6 [2]]),
    ("a copy-on-write delete after a cut of a key it keeps is rejected",
      [append [(1, 10), (5, 50)], cut [1] [], delete 2 5 5 [2]]),
    ("a copy-on-write delete after a cut of other files' keys is accepted",
      [append [(1, 10), (5, 50)], append [(8, 80)], cut [8] [], delete 3 5 5 [2]]),
    ("a copy-on-write delete after a compaction of other files at its base is accepted",
      [append [(1, 10)], append [(5, 50)], compact 3 [2] [], delete 3 5 5 [3]]),
    ("a copy-on-write delete sees the deletes at its base",
      [append [(1, 10), (5, 50)], cut [1] [], delete 3 5 5 [2]]),
    ("a cut is a file change",
      [append [(1, 10)], cut [1] [], guarded 2 [(3, 30)]]),
    ("a retire of a delete is a file change",
      [append [(1, 10)], cut [1] [], compact 3 [2] [], retire [3], guarded 4 [(3, 30)]]),
    ("a write after the last file change is accepted",
      [append [(1, 10)], cut [1] [(1, 11)], guarded 3 [(3, 30)]])]

open DeleteFiles.Op in
/-- From a base of an append and a cut, every pair of a compaction, a retire, and a cut. -/
def deleteGenerated : List (String × List DeleteFiles.Op) :=
  let base := [append [(1, 10), (2, 20), (3, 30)], cut [2] [(2, 21)]]
  let alphabet : List DeleteFiles.Op :=
    [compact 3 [2] [3], compact 3 [2] [], compact 3 [2, 3] [3], retire [3], cut [3] [],
      cut [1] [(1, 11)], delete 3 1 1 [2]]
  alphabet.zipIdx.flatMap fun (a, i) => alphabet.zipIdx.map fun (b, j) =>
    (s!"generated {i}, then {j}", base ++ [a, b])

/-- Stale records (none, or put at 5), and times of a pass or a read's start, with a grace of 3. -/
def staleCases : List (Option Nat × Nat) :=
  [none, some 5].flatMap fun m => (List.range 10).map fun t => (m, t)

def staleJson : Option Nat × Nat → String
  | (m, t) =>
    jobj [("mark", m.elim "null" toString), ("grace", "3"), ("time", toString t),
      ("pinned", toString (Subscriptions.pinned m 3 t)),
      ("readOk", toString (Subscriptions.readOk m t))]

/-- Horizons, pinned versions, and past reads of the horizon commit rule (`Horizon.pastOk`). -/
def horizonCases : List (Nat × List Nat × Nat) :=
  (List.range 6).flatMap fun h => [[], [1], [2, 4]].flatMap fun pins =>
    (List.range 5).map fun n => (h, pins, n + 1)

def horizonJson : Nat × List Nat × Nat → String
  | (h, pins, n) =>
    jobj [("horizon", toString h), ("pins", jarr (pins.map toString)), ("seq", toString n),
      ("ok", toString (Horizon.pastOk h pins n))]

/-! ### Request ids -/

/-- The seq of the commit of request `k` that counts under the horizon, if any. -/
def requestSeq (s : Requests.St Nat) (k : Nat) : Option Nat :=
  (s.cs.find? (Requests.counts s.h k)).map Prod.snd

/-- Each step applied in turn: the step, the last version after it, and the version each of
requests 0 to 2 committed at, null when none counts. -/
def requestSteps (s : Requests.St Nat) : List (Requests.Step Nat) → List String
  | [] => []
  | st :: rest =>
    let s' := Requests.step s st
    let fields := match st with
      | .batch ks => ("ids", jarr (ks.map toString))
      | .horizon h => ("horizon", toString h)
    jobj [fields, ("head", toString s'.seq), ("commits", toString s'.cs.length),
      ("committed", jarr ((List.range 3).map fun k => (requestSeq s' k).elim "null" toString))] ::
      requestSteps s' rest

/-- A run starts at version 1, which creates the table the requests append to. -/
def requestRunJson (steps : List (Requests.Step Nat)) : String :=
  jobj [("steps", jarr (requestSteps ⟨0, 1, []⟩ steps))]

/-- Every run of four steps out of batches of attempts and horizons. -/
def requestRuns : List (List (Requests.Step Nat)) :=
  let alphabet : List (Requests.Step Nat) :=
    [.batch [0], .batch [0, 0], .batch [1, 0], .batch [2, 1, 2], .horizon 3, .horizon 4]
  alphabet.flatMap fun a => alphabet.flatMap fun b => alphabet.flatMap fun c =>
    alphabet.map fun d => [a, b, c, d]

/-! ### Workspaces -/

/-- A step of one workspace's run: a put of entries (path, tag), a delete of selectors, or a put
under `NoPathChangeSince(base, selectors)`, where version `base` is the state after `base` accepted
steps. A selector ending in `/` names a folder, and `/` the whole workspace. -/
inductive WStep where
  | put (es : List (String × Nat))
  | del (sels : List String)
  | guarded (base : Nat) (sels : List String) (es : List (String × Nat))

def toPath (p : String) : Workspace.Path := p.splitOn "/"

def toSel (s : String) : Workspace.Sel :=
  if s == "/" then .under []
  else if s.endsWith "/" then .under (toPath (String.ofList s.toList.dropLast))
  else .path (toPath s)

def putOp (es : List (String × Nat)) : Workspace.WOp Nat := .put (es.map fun (p, t) => (toPath p, t))

def jentries (s : Snap Workspace.Path Nat) : String :=
  let es := (s.map fun (p, t) => ("/".intercalate p, t)).mergeSort
    (fun a b => a.1 < b.1 || a.1 == b.1)
  jarr (es.map fun (p, t) => jarr [jstr p, toString t])

def jwstep : WStep → String
  | .put es => jobj [("kind", jstr "put"),
      ("entries", jarr (es.map fun (p, t) => jarr [jstr p, toString t]))]
  | .del sels => jobj [("kind", jstr "delete"), ("paths", jarr (sels.map jstr))]
  | .guarded b sels es => jobj [("kind", jstr "guarded"), ("base", toString b),
      ("paths", jarr (sels.map jstr)),
      ("entries", jarr (es.map fun (p, t) => jarr [jstr p, toString t]))]

/-- Each step applied in turn: whether it commits, and the entries after it. `hist` holds the state
at each version, oldest first, and `log` the operation each accepted step committed. -/
def wsSteps (hist : List (Snap Workspace.Path Nat)) (log : List (Workspace.WOp Nat)) :
    List WStep → List String
  | [] => []
  | st :: rest =>
    let s := hist.getLast?.getD []
    let (op, cond) : Workspace.WOp Nat × Bool := match st with
      | .put es => (putOp es, true)
      | .del sels => (.del (sels.map toSel), true)
      | .guarded b sels es =>
        (putOp es, Workspace.npcs (hist.getD b []) (log.drop b) (sels.map toSel))
    let ok := cond && Workspace.valid s op
    let s' := if ok then Workspace.applyW s op else s
    jobj [("step", jwstep st), ("ok", toString ok), ("entries", jentries s')] ::
      (if ok then wsSteps (hist ++ [s']) (log ++ [op]) rest else wsSteps hist log rest)

def wsCaseJson (name : String) (steps : List WStep) : String :=
  jobj [("name", jstr name), ("steps", jarr (wsSteps [[]] [] steps))]

open WStep in
def wsScenarios : List (String × List WStep) :=
  [("a put replaces the entry at its path",
      [put [("a", 1), ("b/c", 2)], put [("a", 3)]]),
    ("a path is never a folder of another entry",
      [put [("a/b", 1)], put [("a", 2)], put [("a/b/c", 3)], put [("x", 4), ("x/y", 5)]]),
    ("a delete of a missing path or an empty folder fails",
      [put [("a", 1), ("d/x", 2)], del ["b"], del ["e/"], del ["d/", "d/x"], del ["/"]]),
    ("a guarded put fails when a path it names changed after its base",
      [put [("a", 1), ("d/x", 2)], put [("d/x", 3)], guarded 1 ["d/x"] [("d/x", 4)],
        guarded 1 ["a", "e/"] [("a", 5)], guarded 2 ["d/"] [("d/y", 6)]]),
    ("a delete is a path change",
      [put [("a", 1), ("b", 2)], del ["b"], guarded 1 ["b"] [("b", 3)],
        guarded 1 ["/"] [("c", 4)]])]

/-- From a put of `a` and `d/x`, every pair of these steps. -/
def wsGenerated : List (String × List WStep) :=
  let base := [WStep.put [("a", 1), ("d/x", 2)]]
  let alphabet : List WStep :=
    [.put [("a", 3)], .put [("d", 4)], .put [("d/y", 5)], .put [("a/z", 6)], .del ["a"],
      .del ["d/"], .del ["/"], .guarded 1 ["a"] [("a", 7)], .guarded 1 ["d/"] [("d/y", 8)]]
  alphabet.zipIdx.flatMap fun (a, i) => alphabet.zipIdx.map fun (b, j) =>
    (s!"generated {i}, then {j}", base ++ [a, b])

/-! ### Path changes of a workspace -/

/-- A traced entry's key (its content): a tag's last digit, so tags 3 and 13 hold the same bytes in
different objects, as a repack leaves them. -/
def tagKey (t : Nat) : Nat := t % 10

def jtag : Option Nat → String
  | none => "null"
  | some t => toString t

/-- Path changes as `[path, old tag, new tag]`, by path. -/
def jchanges (d : List (PathChanges.Change Nat)) : String :=
  let rows := (d.map fun c => ("/".intercalate c.path, c.old, c.new)).mergeSort
    (fun a b => a.1 < b.1 || a.1 == b.1)
  jarr (rows.map fun (p, o, n) => jarr [jstr p, jtag o, jtag n])

/-- The states after each accepted step of a run, the empty workspace first. -/
def wsStates (hist : List (Snap Workspace.Path Nat)) (log : List (Workspace.WOp Nat)) :
    List WStep → List (Snap Workspace.Path Nat)
  | [] => hist
  | st :: rest =>
    let s := hist.getLast?.getD []
    let (op, cond) : Workspace.WOp Nat × Bool := match st with
      | .put es => (putOp es, true)
      | .del sels => (.del (sels.map toSel), true)
      | .guarded b sels es =>
        (putOp es, Workspace.npcs (hist.getD b []) (log.drop b) (sels.map toSel))
    if cond && Workspace.valid s op then wsStates (hist ++ [Workspace.applyW s op]) (log ++ [op]) rest
    else wsStates hist log rest

/-- A run's path changes: each accepted step's (one transaction each), and the direct diff of
every pair of versions `a < b`, which `net: true` reads. -/
def pathChangeCaseJson (name : String) (steps : List WStep) : String :=
  let hs := wsStates [[]] [] steps
  let txs := (hs.zip hs.tail).map fun (a, b) => jchanges (PathChanges.diff tagKey a b)
  let nets := hs.zipIdx.flatMap fun (a, i) => hs.zipIdx.filterMap fun (b, j) =>
    if i < j then some (jarr [toString i, toString j, jchanges (PathChanges.diff tagKey a b)])
    else none
  jobj [("name", jstr name), ("steps", jarr (steps.map jwstep)), ("changes", jarr txs),
    ("net", jarr nets)]

open WStep in
def pathChangeScenarios : List (String × List WStep) :=
  [("a put of the same bytes in another object is no change",
      [put [("a", 3), ("b/c", 4)], put [("a", 13)], put [("a", 23), ("b/c", 5)]]),
    ("a folder delete changes every path under it",
      [put [("d/x", 1), ("d/y", 2), ("e", 3)], del ["d/"], put [("d/x", 11)], del ["/"]]),
    ("a path put back to its first bytes nets to no change",
      [put [("a", 1)], put [("a", 2)], put [("a", 11)], put [("b", 4)]])]

/-! ### Merge bases -/

def jev : MergeBase.Ev → String
  | .fork c b => jarr [jstr "fork", toString c, toString b]
  | .commit b => jarr [jstr "commit", toString b]
  | .merge t b => jarr [jstr "merge", toString t, toString b]

def jnode (n : MergeBase.Node) : String := jarr [toString n.1, toString n.2]

def mergeBaseJson (name : String) (evs : List MergeBase.Ev) : String :=
  let s := MergeBase.run evs
  let bs := (s.heads.map (·.1)).mergeSort
  let heads := bs.map fun b =>
    let h := s.head b
    let ck := (bs.map fun c => (c, MergeBase.clock s.hist h c)).filter (1 ≤ ·.2)
    jobj [("branch", toString b), ("head", jnode h), ("clock", jarr (ck.map jnode))]
  let pairs := bs.flatMap fun a => (bs.filter (a < ·)).map fun b =>
    let base := (MergeBase.base s.hist bs (s.head a) (s.head b)).elim "null" jnode
    let cs := MergeBase.cands s.hist bs (s.head a) (s.head b)
    jobj [("a", toString a), ("b", toString b), ("base", base),
      ("candidates", jarr (cs.map jnode))]
  let ps := bs.filterMap fun b => (MergeBase.pins s b).min?.map fun p => jnode (b, p)
  jobj [("name", jstr name), ("events", jarr (evs.map jev)), ("heads", jarr heads),
    ("bases", jarr pairs), ("pins", jarr ps)]

open MergeBase.Ev in
def mergeBaseScenarios : List (String × List MergeBase.Ev) :=
  [("a fork of an empty database shares only version 0", [fork 1 0, commit 1, commit 0]),
    ("a branch merged once, then again",
      [commit 0, fork 1 0, commit 1, commit 0, merge 0 1, commit 1, commit 0, merge 0 1, commit 1]),
    ("a branch that follows main", [commit 0, fork 1 0, commit 1, commit 0, merge 1 0, commit 1,
      commit 0, merge 0 1, commit 0]),
    ("a branch of a branch merges into main",
      [commit 0, fork 1 0, commit 1, fork 2 1, commit 2, commit 1, merge 0 2, commit 0, commit 1]),
    ("a criss-cross merge through forks of both old heads",
      [commit 0, fork 1 0, commit 0, commit 1, fork 2 0, fork 3 1, merge 0 3, merge 1 2, commit 0,
        commit 1]),
    ("a third branch brings one branch's changes to another",
      [commit 0, fork 1 0, fork 2 0, commit 1, commit 2, merge 2 1, commit 2, merge 0 2,
        commit 1])]

/-- After a commit, two forks, and a commit on each, every three of these events. -/
def mergeBaseGenerated : List (String × List MergeBase.Ev) :=
  let pre : List MergeBase.Ev :=
    [.commit 0, .fork 1 0, .commit 1, .commit 0, .fork 2 0, .commit 2]
  let alphabet : List MergeBase.Ev :=
    [.commit 0, .commit 1, .merge 0 1, .merge 1 0, .merge 0 2, .merge 2 1]
  let xs := alphabet.zipIdx
  xs.flatMap fun (a, i) => xs.flatMap fun (b, j) => xs.map fun (c, k) =>
    (s!"generated {i}, {j}, then {k}", pre ++ [a, b, c])

/-- The contents 1 to 3 of a file, or no file. -/
def merge3Entries : List (Option Nat) := [none, some 1, some 2, some 3]

def merge3Json (b o t : Option Nat) : String :=
  let je : Option Nat → String := fun e => e.elim "null" toString
  let r := Merge.merge3 id (fun _ _ _ => none) b o t
  jobj [("base", je b), ("ours", je o), ("theirs", je t),
    ("conflict", if r = .conflict then "true" else "false"), ("entry", je (r.entry o))]

/-- The fixture document. -/
def fixture : String :=
  let cases := (scenarios ++ generated ++ nsGenerated).map fun (n, b) => caseJson n b
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe log-catalog-traces (do not edit by hand)\",\n" ++
  "  \"cases\": [\n" ++ ",\n".intercalate (cases.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"pruning\": [\n" ++
    ",\n".intercalate (pruningCases.map fun c => "    " ++ pruningJson c) ++ "\n  ],\n" ++
  "  \"partitionSets\": [\n" ++
    ",\n".intercalate ((setScenarios ++ setGenerated).map fun (n, ops) =>
      "    " ++ setCaseJson n ops) ++ "\n  ],\n" ++
  "  \"partitionSetPruning\": [\n" ++
    ",\n".intercalate (setPruningCases.map fun c => "    " ++ setPruningJson c) ++ "\n  ],\n" ++
  "  \"schemaRuns\": [\n" ++
    ",\n".intercalate ((schemaScenarios ++ schemaGenerated).map fun (n, steps) =>
      "    " ++ schemaCaseJson n steps) ++ "\n  ],\n" ++
  "  \"rewriteRuns\": [\n" ++
    ",\n".intercalate ((rewriteScenarios ++ rewriteGenerated).map fun (n, ops) =>
      "    " ++ rewriteCaseJson n ops) ++ "\n  ],\n" ++
  "  \"deleteRuns\": [\n" ++
    ",\n".intercalate ((deleteScenarios ++ deleteGenerated).map fun (n, ops) =>
      "    " ++ deleteCaseJson n ops) ++ "\n  ],\n" ++
  "  \"horizon\": [\n" ++
    ",\n".intercalate (horizonCases.map fun c => "    " ++ horizonJson c) ++ "\n  ],\n" ++
  "  \"requestRuns\": [\n" ++
    ",\n".intercalate (requestRuns.map fun c => "    " ++ requestRunJson c) ++ "\n  ],\n" ++
  "  \"staleSubscriptions\": [\n" ++
    ",\n".intercalate (staleCases.map fun c => "    " ++ staleJson c) ++ "\n  ],\n" ++
  "  \"workspaceRuns\": [\n" ++
    ",\n".intercalate ((wsScenarios ++ wsGenerated).map fun (n, steps) =>
      "    " ++ wsCaseJson n steps) ++ "\n  ],\n" ++
  "  \"pathChangeRuns\": [\n" ++
    ",\n".intercalate ((pathChangeScenarios ++ wsScenarios ++ wsGenerated).map fun (n, steps) =>
      "    " ++ pathChangeCaseJson n steps) ++ "\n  ],\n" ++
  "  \"mergeBaseRuns\": [\n" ++
    ",\n".intercalate ((mergeBaseScenarios ++ mergeBaseGenerated).map fun (n, evs) =>
      "    " ++ mergeBaseJson n evs) ++ "\n  ],\n" ++
  "  \"merge3\": [\n" ++
    ",\n".intercalate (merge3Entries.flatMap fun b => merge3Entries.flatMap fun o =>
      merge3Entries.map fun t => "    " ++ merge3Json b o t) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.LogCatalog.Traces
