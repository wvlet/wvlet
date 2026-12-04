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
-/
import WvletFormal.LogCatalog.Commit
import WvletFormal.LogCatalog.Pruning

namespace Wvlet.LogCatalog.Traces

open Wvlet.LogCatalog

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

def jid (i : Id) : String := jarr [toString i.1, toString i.2.1, toString i.2.2]

def jop : Op → String
  | .create n => jobj [("op", jstr "create"), ("name", jstr n)]
  | .drop t => jobj [("op", jstr "drop"), ("table", jid t)]
  | .rename t n => jobj [("op", jstr "rename"), ("table", jid t), ("name", jstr n)]
  | .append t => jobj [("op", jstr "append"), ("table", jid t)]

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
    ("tables", jarr (c.tables.map fun (i, n) => jarr [jid i, jstr n])),
    ("files", jarr (c.files.map fun (i, t) => jarr [jid i, jid t]))]

def caseJson (name : String) (batches : List (List Tx)) : String :=
  let (records, flags) := commitAll batches
  let v := versioned records
  let reads := (List.range (batches.length + 1)).map fun N => jread (readCat v N) N
  jobj [("name", jstr name),
    ("batches", jarr (batches.map fun txs => jarr (txs.map fun tx => jarr (tx.map jop)))),
    ("accepted", jarr (flags.map fun fs => jarr (fs.map toString))),
    ("reads", jarr reads)]

def A : Id := (1, 0, 0)
def B : Id := (1, 1, 0)

def scenarios : List (String × List (List Tx)) :=
  [("recreate a dropped name",
      [[[.create "a"]], [[.append A]], [[.drop A]], [[.create "a"]], [[.append (4, 0, 0)]]]),
    ("rename, then reuse the old name",
      [[[.create "a"]], [[.rename A "b"]], [[.create "a"]], [[.drop A]]]),
    ("rename to a taken name is rejected",
      [[[.create "a"], [.create "b"]], [[.rename A "b"]], [[.rename B "c"], [.rename A "b"]]]),
    ("one name created twice in a batch",
      [[[.create "a"], [.create "a"], [.create "c"]]]),
    ("create and drop in one transaction",
      [[[.create "a", .drop A]], [[.create "a"]]]),
    ("a transaction is rejected as a whole",
      [[[.create "a"]], [[.append A, .drop A, .append A]], [[.append A, .create "b"]]]),
    ("a drop before an append in one batch",
      [[[.create "a"]], [[.drop A], [.append A], [.create "a"]]]),
    ("appends in one batch never conflict",
      [[[.create "a"], [.create "b"]], [[.append A], [.append B], [.append A, .append B]]]),
    ("swap two names in one transaction",
      [[[.create "a"], [.create "b"]], [[.rename A "t", .rename B "a", .rename A "b"]]]),
    ("drop of an unknown or dropped table is rejected",
      [[[.create "a"]], [[.drop (9, 0, 0)], [.drop A]], [[.drop A]], [[.rename A "a"]]]),
    ("a dropped name is free later in the batch",
      [[[.create "a"]], [[.drop A], [.create "a"], [.append (2, 1, 0)]]]),
    ("rename to the same name is rejected",
      [[[.create "a"]], [[.rename A "a"]]]),
    ("an empty batch takes a seq",
      [[[.create "a"]], [], [[.drop A]]])]

/-- Six single-op transactions over A, created in batch 1, and the first table of batch 2. -/
def alphabet : List Op :=
  [.create "a", .create "b", .drop A, .rename A "b", .append A, .append (2, 0, 0)]

def generated : List (String × List (List Tx)) :=
  alphabet.flatMap fun x => alphabet.flatMap fun y => alphabet.map fun z =>
    ("generated", [[[.create "a"]], [[x], [y]], [[z]]])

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

/-- The fixture document. -/
def fixture : String :=
  let cases := (scenarios ++ generated).map fun (n, b) => caseJson n b
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe log-catalog-traces (do not edit by hand)\",\n" ++
  "  \"cases\": [\n" ++ ",\n".intercalate (cases.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"pruning\": [\n" ++
    ",\n".intercalate (pruningCases.map fun c => "    " ++ pruningJson c) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.LogCatalog.Traces
