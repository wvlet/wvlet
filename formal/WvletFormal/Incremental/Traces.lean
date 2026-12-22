/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the Z-set model of incremental models, exported as JSON so that a Scala
test can replay them against the engine's file diff (`FileDiff`), the cancellation of a model's
inserted and deleted rows (`ZSet.consolidate`), and the whole-row apply (`RowDeletes`).

Sources `s0` and `s1` have columns (c0, c1), both nullable integers. Each case gives the live
files of each source at the recorded version (`before`) and the current one (`after`): appends,
appends to the groups of existing rows, a delete by a rewritten file, a compaction that merges files
with a new row, a replaced table, and no change. The linear queries are a scan, a filter, a
projection, and a `union all` of both sources (`ZSet.lean`); the join queries (`Join.lean`) are an inner join, a self-join, a filter and
projection over a join, a three-way join, a join in a `union all`, and left joins: one, its rows
without a match (an antijoin), a chain of two, one whose right side is a join, one whose right side
is a left join, one of a source with itself, one on the left of an inner join, and one in a `union
all` with constant rows. A join's delta is its signed terms (`JQuery.terms`): the added ones minus
the subtracted ones. The fixture records the retired
and added file ids of each source, the consolidated change of the query over the sources' changes
(`delta`), and the apply of that change to the model's table at the old result (split into two
files) and to a table missing its first row, which fails when the change deletes that row's last
copy.

The aggregation queries (`Aggregate.lean`) are a grouping with count, sum, and max, the same with
`having`, a grouping over a join, one over a left join, `distinct`, and window functions: `rank`
partitioned by c0, its first rows (a filter over it), and a window over a left join. Their cases also record the keys of the input rows
whose weight changed (`keys`), the change of recomputing those keys (`delta`), and, for an
insert-only change of a grouping whose aggregates all merge, the merge of the stored rows with the
aggregates of the inserted rows (`merged`).

The keyed cases (`Keyed.lean`) apply a change by the key c0 to a stored table: an update, stored
rows that differ from the old result outside the key, a NULL key, a delete of a key the table
doesn't hold, an insert of a key the table holds, and two inserts of one key. Each records the
stored rows, the delete rows (only their keys match), the inserts, and the result or a failure.

The changeset cases (`changes` of an L-Store table) give a table's live files before its first
transaction and after each one. Each transaction's change is consolidated and its deletes and
inserts paired by the key c0 (`pairByKey`); the fixture records the labeled rows of each
transaction and the net change of the whole sequence.

The delete-file changeset cases (`layerChange` in `LogCatalog/DeleteFiles.lean`) give a table's
layers before its first transaction and after each one: its data files (id, the seq its rows date
from, rows `[k, v]`) and delete files (seq, keys). Files of the same id are kept, the others added or
retired; each transaction's change is consolidated and paired by k, and the fixture records the
labeled rows of each transaction and the net change of the whole sequence.

The schema changeset cases (`readFile` in `ZSet.lean`) give a table's schema versions (each a
list of column ids and names) and its stored files (id, the version they were written at, rows in
that version's columns) before its first transaction and after each one. Every file is read in the
last version's columns by column id, a column the file's version lacks reading as NULL: an added
column, a dropped one, a rename, a dropped and re-added name (a new id), a type change that makes
a new column, and a restore of an older version. The fixture records the labeled rows of each
transaction, paired by the first column, and the net change.

The window cases (`Window.lean`) move the time of a filter `c0 > t`, where `t` is the day of the
month of `now()`, from `old` to `new`, with the sources unchanged: a filter on `s0`, the
filter on one side of a join, the filter over a join, the filter in a `union all`, the filter on the
left side of a left join, and the filter over a left join. The filter is
the placeholder source 2, read through the delta plan's terms (`window_terms`) over the rows
entering the window and over the rows leaving it.
-/
import WvletFormal.Incremental.ZSet
import WvletFormal.Incremental.Join
import WvletFormal.Incremental.Aggregate
import WvletFormal.Incremental.Keyed
import WvletFormal.Incremental.Window
import WvletFormal.LogCatalog.DeleteFiles

namespace Wvlet.Incremental.Traces

open Wvlet.Incremental
open Wvlet.Incremental.Query

abbrev Row := List (Option Int)

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

def jcell : Option Int → String
  | none => "null"
  | some n => toString n

def jrow (r : Row) : String := jarr (r.map jcell)

def jrows (rs : List Row) : String := jarr (rs.map jrow)

def jfiles (fs : List (File Row)) : String :=
  jarr (fs.map fun f => jobj [("id", toString f.id), ("rows", jrows f.rows)])

def col (r : Row) (i : Nat) : Option Int := (r[i]?).getD none

/-- SQL's `c0 > 1`: a NULL c0 doesn't pass. -/
def gt1 (r : Row) : Bool := match col r 0 with | some v => decide (v > 1) | none => false

def notNull1 (r : Row) : Bool := (col r 1).isSome

def plusOne (r : Row) : Row := [(col r 0).map (· + 1), col r 1]

def swap (r : Row) : Row := [col r 1, col r 0]

/-- Linear queries with their SQL text over `s0` and `s1`. -/
def queries : List (String × Query Row) :=
  [("scan", .scan 0),
   ("filter", .filter gt1 (.scan 0)),
   ("project", .project plusOne (.scan 0)),
   ("union", .unionAll (.filter notNull1 (.scan 0)) (.project swap (.scan 1)))]

/-- SQL's `=`: NULL matches nothing. -/
def eqv (x y : Option Int) : Bool :=
  match x, y with
  | some a, some b => decide (a = b)
  | _, _ => false

/-- `s0 join s1 on s0.c0 = s1.c1`, keeping every column. -/
def joinKey (a b : Row) : Option Row := if eqv (col a 0) (col b 1) then some (a ++ b) else none

/-- The row of a left row without a match: NULL right columns. -/
def pad2 (a : Row) : Row := a ++ [none, none]

/-- `a.c1 > b.c1`; a NULL doesn't pass. -/
def gtCol (a b : Row) : Bool :=
  match col a 1, col b 1 with | some x, some y => decide (x > y) | _, _ => false

/-- `a.c0 = b.c0`, keeping every column. -/
def joinFirst (a b : Row) : Option Row := if eqv (col a 0) (col b 0) then some (a ++ b) else none

/-- `select s0.c0, s1.c0 as c1 from s0 join s1 on s0.c0 = s1.c1` -/
def joined : JQuery Nat Row :=
  .project (fun r => [col r 0, col r 2]) (.join joinKey (.scan 0) (.scan 1))

/-- Queries with inner and left joins and their SQL text over `s0` and `s1`. -/
def joinQueries : List (String × JQuery Nat Row) :=
  [("join", .project (fun r => [col r 1, col r 2]) (.join joinKey (.scan 0) (.scan 1))),
   ("self_join", .join (fun a b => if eqv (col a 1) (col b 1) then some [col a 0, col b 0] else none)
      (.scan 0) (.scan 0)),
   ("join_filter", .project (fun r => [(col r 0).map (· + 1), col r 2])
      (.filter notNull1 (.join joinKey (.scan 0) (.scan 1)))),
   ("three_way_join", .join (fun x c => if eqv (col x 0) (col c 1) then some [col x 1, col c 0]
        else none)
      (.join joinKey (.scan 0) (.scan 1)) (.scan 1)),
   ("join_union", .unionAll (.project (fun r => [col r 1, col r 2])
      (.join joinKey (.scan 0) (.scan 1))) (.scan 1)),
   ("left_join", .project (fun r => [col r 1, col r 2]) (.leftJoin joinKey pad2 (.scan 0) (.scan 1))),
   ("left_join_unmatched", .project (fun r => [col r 0, col r 1])
      (.filter (fun r => (col r 3).isNone) (.leftJoin joinKey pad2 (.scan 0) (.scan 1)))),
   ("left_join_chain", .project (fun r => [col r 2, col r 4])
      (.leftJoin (fun x c => if eqv (col x 2) (col c 0) then some (x ++ c) else none) pad2
        (.leftJoin joinKey pad2 (.scan 0) (.scan 1)) (.scan 1))),
   ("left_join_right_join", .project (fun r => [col r 1, col r 2])
      (.leftJoin joinFirst pad2 (.scan 0) joined)),
   ("left_join_right_left_join", .project (fun r => [col r 1, col r 2])
      (.leftJoin joinFirst pad2 (.scan 1)
        (.project (fun r => [col r 1, col r 2]) (.leftJoin joinKey pad2 (.scan 0) (.scan 1))))),
   ("left_join_self", .project (fun r => [col r 0, col r 2])
      (.leftJoin (fun a b => if eqv (col a 0) (col b 0) && gtCol a b then some (a ++ b) else none) pad2
        (.scan 0) (.scan 0))),
   ("left_join_then_join", .project (fun r => [col r 2, col r 4])
      (.join (fun x c => if eqv (col x 0) (col c 1) then some (x ++ c) else none)
        (.leftJoin joinKey pad2 (.scan 0) (.scan 1)) (.scan 1))),
   ("left_join_union_values", .unionAll
      (.project (fun r => [col r 1, col r 2]) (.leftJoin joinKey pad2 (.scan 0) (.scan 1)))
      (.scan 3))]

def r (a b : Option Int) : Row := [a, b]

/-- Source changes: (name, s0 before, s0 after, s1 before, s1 after). -/
def changes : List (String × List (File Row) × List (File Row) × List (File Row) × List (File Row)) :=
  let g1 : File Row := ⟨11, [r (some 10) (some 1)]⟩
  let g2 : File Row := ⟨12, [r none (some 2), r (some 20) (some 3)]⟩
  [("append",
      [⟨1, [r (some 1) (some 10), r (some 2) (some 20)]⟩],
      [⟨1, [r (some 1) (some 10), r (some 2) (some 20)]⟩,
       ⟨2, [r (some 3) (some 30), r none (some 40)]⟩],
      [g1], [g1, g2]),
   ("append_existing",
      [⟨1, [r (some 1) (some 10), r (some 2) (some 20), r none (some 7)]⟩],
      [⟨1, [r (some 1) (some 10), r (some 2) (some 20), r none (some 7)]⟩,
       ⟨2, [r (some 1) (some 5), r (some 2) none, r none (some 8)]⟩],
      [g1], [g1, ⟨14, [r (some 11) (some 1)]⟩]),
   ("delete",
      [⟨1, [r (some 1) (some 10), r (some 2) (some 20), r (some 2) (some 20)]⟩,
       ⟨2, [r (some 3) none]⟩],
      [⟨2, [r (some 3) none]⟩, ⟨3, [r (some 2) (some 20), r (some 1) (some 10)]⟩],
      [g1, g2], [g2]),
   ("compaction",
      [⟨1, [r (some 1) (some 10)]⟩, ⟨2, [r (some 2) (some 20), r none none]⟩],
      [⟨3, [r (some 1) (some 10), r (some 2) (some 20), r none none, r (some 4) none]⟩],
      [g1], [⟨13, [r (some 10) (some 1)]⟩]),
   ("replace",
      [⟨1, [r (some 1) (some 10), r (some 5) (some 50)]⟩],
      [⟨2, [r (some 7) (some 70), r (some 5) (some 50)]⟩],
      [], [g1]),
   ("none",
      [⟨1, [r (some 1) (some 10)]⟩], [⟨1, [r (some 1) (some 10)]⟩],
      [g1], [g1])]

/-- Sources `s0`, `s1`, and the constant rows `[[7, 7], [8, NULL]]` as source 3. -/
def envOf (a b : List Row) : Nat → List Row := fun s =>
  if s = 0 then a else if s = 1 then b
  else if s = 3 then [[some 7, some 7], [some 8, none]] else []

/-- The changed rows of `s0` and `s1`; constant rows never change. -/
def changeEnv (a b : List Row) : Nat → List Row := fun s => if s = 0 then a else if s = 1 then b else []

def zenvOf (a b : ZSet Row) : Nat → ZSet Row := fun s =>
  if s = 0 then a else if s = 1 then b else []

def jdelta (z : ZSet Row) : String :=
  jarr (z.map fun (a, w) => jobj [("row", jrow a), ("weight", toString w)])

def japply : Option (List Row) → String
  | none => jstr "fail"
  | some t => jrows t

def jsource (before after : List (File Row)) : String :=
  jobj [("before", jfiles before), ("after", jfiles after),
    ("retired", jarr ((retired before after).map fun f => toString f.id)),
    ("added", jarr ((added before after).map fun f => toString f.id))]

def caseJsonOf (c : String × List (File Row) × List (File Row) × List (File Row) × List (File Row))
    (query : String) (old new : List Row) (delta : ZSet Row)
    (extra : List (String × String) := []) : String :=
  let (name, b0, a0, b1, a1) := c
  let half := old.length / 2
  let target := [old.take half, old.drop half]
  let broken := old.drop 1
  jobj ([("change", jstr name), ("query", jstr query),
    ("s0", jsource b0 a0), ("s1", jsource b1 a1),
    ("old", jrows old), ("new", jrows new), ("delta", jdelta delta),
    ("target", jarr (target.map jrows)), ("applied", japply (apply old delta)),
    ("broken_target", jrows broken), ("broken_applied", japply (apply broken delta))] ++
    extra)

def caseJson (c : String × List (File Row) × List (File Row) × List (File Row) × List (File Row))
    (q : String × Query Row) : String :=
  let (_, b0, a0, b1, a1) := c
  let old := eval (envOf (rowsOf b0) (rowsOf b1)) q.2
  let new := eval (envOf (rowsOf a0) (rowsOf a1)) q.2
  let dz := evalZ (zenvOf (change (rowsOf (added b0 a0)) (rowsOf (retired b0 a0)))
    (change (rowsOf (added b1 a1)) (rowsOf (retired b1 a1)))) q.2
  caseJsonOf c q.1 old new (consolidate dz)

/-- The rows of the added and of the subtracted delta terms of a query over a change. -/
def sidesOf (c : String × List (File Row) × List (File Row) × List (File Row) × List (File Row))
    (q : JQuery Nat Row) : List Row × List Row :=
  let (_, b0, a0, b1, a1) := c
  let env := JQuery.termEnv (envOf (rowsOf b0) (rowsOf b1)) (envOf (rowsOf a0) (rowsOf a1))
    (changeEnv (rowsOf (added b0 a0)) (rowsOf (added b1 a1)))
    (changeEnv (rowsOf (retired b0 a0)) (rowsOf (retired b1 a1)))
  (evalSide env true (JQuery.terms q), evalSide env false (JQuery.terms q))

/-- A join query's case: its added terms minus its subtracted terms. -/
def joinCaseJson (c : String × List (File Row) × List (File Row) × List (File Row) ×
    List (File Row)) (q : String × JQuery Nat Row) : String :=
  let (_, b0, a0, b1, a1) := c
  let (plus, minus) := sidesOf c q.2
  caseJsonOf c q.1 (JQuery.eval (envOf (rowsOf b0) (rowsOf b1)) q.2)
    (JQuery.eval (envOf (rowsOf a0) (rowsOf a1)) q.2) (consolidate (change plus minus))

/-- An aggregation, `distinct`, or window functions over a query with a delta rule. -/
structure AggQuery where
  input : JQuery Nat Row
  /-- The key of an input row. -/
  key : Row → Row
  /-- The output rows over a bag of input rows. -/
  op : List Row → List Row
  /-- The key of an output row. -/
  outKey : Row → Row
  /-- Each group's aggregates and their merge, when the output rows are the groups' rows. -/
  merge : Option ((List Row → Row) × (Row → Row → Row))

/-- A grouping's rows: each key followed by its group's aggregates. -/
def groupRows (key : Row → Row) (f : List Row → Row) (xs : List Row) : List Row :=
  (groupAgg key f xs).map fun (k, v) => k ++ v

/-- `count(*)`, `sum(c1)`, and `max(c1)` of a group. -/
def countSumMax (g : List Row) : Row :=
  [some (g.length : Int), sumNull (col · 1) g, maxOf (col · 1) g]

def mergeCountSumMax (x y : Row) : Row :=
  [addNull (col x 0) (col y 0), addNull (col x 1) (col y 1), maxNull (col x 2) (col y 2)]

/-- `count(*)` and `sum(s0.c1)` of a group of joined rows. -/
def countSum (g : List Row) : Row := [some (g.length : Int), sumNull (col · 1) g]

def mergeCountSum (x y : Row) : Row := [addNull (col x 0) (col y 0), addNull (col x 1) (col y 1)]

def key0 (r : Row) : Row := [col r 0]

def atLeast2 (r : Row) : Bool := match col r 1 with | some n => decide (n ≥ 2) | none => false

/-- Orders c1 descending, NULLs last. -/
def before (x y : Option Int) : Bool :=
  match x, y with
  | some a, some b => decide (a > b)
  | some _, none => true
  | none, _ => false

/-- `rank() over (partition by c0 order by c1 desc nulls last)` added to the rows of a partition. -/
def rankRows (g : List Row) : List Row :=
  g.map fun a => [col a 0, col a 1,
    some (((g.filter fun b => before (col b 1) (col a 1)).length : Int) + 1)]

/-- Aggregation queries and their SQL text over `s0` and `s1`. -/
def aggQueries : List (String × AggQuery) :=
  [("group_sum", ⟨.scan 0, key0, groupRows key0 countSumMax, key0,
      some (countSumMax, mergeCountSumMax)⟩),
   ("group_having", ⟨.scan 0, key0, fun xs => (groupRows key0 countSumMax xs).filter atLeast2,
      key0, none⟩),
   ("group_join", ⟨.join joinKey (.scan 0) (.scan 1), fun r => [col r 2],
      groupRows (fun r => [col r 2]) countSum, key0, some (countSum, mergeCountSum)⟩),
   ("group_left_join", ⟨.leftJoin joinKey pad2 (.scan 0) (.scan 1), fun r => [col r 2],
      groupRows (fun r => [col r 2]) countSum, key0, none⟩),
   ("distinct", ⟨.project (fun r => [col r 1]) (.scan 0), id, dedup, id, none⟩),
   ("window_rank", ⟨.scan 0, key0, partitioned key0 (fun _ => rankRows), key0, none⟩),
   ("window_first", ⟨.scan 0, key0,
      fun xs => (partitioned key0 (fun _ => rankRows) xs).filter (fun r => col r 2 == some 1),
      key0, none⟩),
   ("window_left_join", ⟨.project (fun r => [col r 0, col r 2])
      (.leftJoin joinKey pad2 (.scan 0) (.scan 1)), key0, partitioned key0 (fun _ => rankRows),
      key0, none⟩)]

def noneRetired (c : String × List (File Row) × List (File Row) × List (File Row) ×
    List (File Row)) : Bool :=
  let (_, b0, a0, b1, a1) := c
  (retired b0 a0).isEmpty && (retired b1 a1).isEmpty

/-- An aggregation query's case: the keys its input change touches, and their recomputed rows. -/
def aggCaseJson (c : String × List (File Row) × List (File Row) × List (File Row) ×
    List (File Row)) (q : String × AggQuery) : String :=
  let (_, b0, a0, b1, a1) := c
  let a := q.2
  let oldEnv := envOf (rowsOf b0) (rowsOf b1)
  let newEnv := envOf (rowsOf a0) (rowsOf a1)
  let (plus, minus) := sidesOf c a.input
  let dz := consolidate (change plus minus)
  let ck := dedup (dz.map fun e => a.key e.1)
  let old := a.op (JQuery.eval oldEnv a.input)
  let new := a.op (JQuery.eval newEnv a.input)
  let delta := consolidate (change (ofKeys a.outKey ck new) (ofKeys a.outKey ck old))
  let merged := match a.merge with
    | some (f, m) =>
      if noneRetired c then
        let stored := fun k => (old.find? fun r => a.outKey r = k).map (·.drop k.length)
        jrows ((dedup (plus.map a.key)).map fun k =>
          k ++ match stored k with
            | some v => m v (f (group a.key plus k))
            | none => f (group a.key plus k))
      else "null"
    | none => "null"
  caseJsonOf c q.1 old new delta [("keys", jrows ck), ("merged", merged)]

/-- A keyed case from the old and new result of a model and its stored rows. -/
def ofChange (name : String) (stored old new : List Row) :
    String × List Row × List Row × List Row :=
  (name, stored, old.filter (· ∉ new), new.filter (· ∉ old))

/-- Keyed cases: name, stored rows, delete rows, and insert rows. -/
def keyedCases : List (String × List Row × List Row × List Row) :=
  let t := [r (some 1) (some 10), r (some 2) (some 20), r (some 3) (some 30)]
  [ofChange "update" t t [r (some 1) (some 10), r (some 2) (some 21), r (some 4) (some 40)],
   ofChange "stale" [r (some 1) (some 99), r (some 2) (some 98)]
     [r (some 1) (some 10), r (some 2) (some 20)] [r (some 1) (some 10), r (some 2) (some 22)],
   ofChange "null_key" [r none (some 1), r (some 5) (some 5)]
     [r none (some 1), r (some 5) (some 5)] [r none (some 2), r (some 5) (some 5)],
   ("missing_delete", [r (some 1) (some 10)], [r (some 7) none], []),
   ("duplicate_insert", [r (some 1) (some 10)], [], [r (some 1) (some 11)]),
   ("repeated_insert", [], [], [r (some 2) (some 1), r (some 2) (some 2)])]

def keyedJson (c : String × List Row × List Row × List Row) : String :=
  let (name, stored, dels, ins) := c
  jobj [("keyed", jstr name), ("stored", jrows stored), ("deletes", jrows dels),
    ("inserts", jrows ins),
    ("applied", japply (keyedApply (col · 0) stored (dels.map (col · 0)) ins))]

/-- `c0 > t`; a NULL c0 doesn't pass. -/
def after (t : Int) (r : Row) : Bool := match col r 0 with | some v => decide (v > t) | none => false

/-- Sources `s0`, `s1`, and the window's filter as source 2. -/
def envOf3 (a b w : List Row) : Nat → List Row := fun s =>
  if s = 0 then a else if s = 1 then b else if s = 2 then w else []

/-- Window queries: the filter's input (over `s0` and `s1`) and the query over the filter. -/
def windowQueries : List (String × (List Row → List Row → List Row) × JQuery Nat Row) :=
  [("window_filter", (fun a _ => a), .scan 2),
   ("window_join_side", (fun a _ => a),
     .project (fun r => [col r 1, col r 2]) (.join joinKey (.scan 2) (.scan 1))),
   ("window_over_join", (fun a b => JQuery.eval (envOf a b) (.join joinKey (.scan 0) (.scan 1))),
     .project (fun r => [col r 1, col r 2]) (.scan 2)),
   ("window_union", (fun a _ => a), .unionAll (.scan 2) (.scan 1)),
   ("window_left_side", (fun a _ => a),
     .project (fun r => [col r 1, col r 2]) (.leftJoin joinKey pad2 (.scan 2) (.scan 1))),
   ("window_over_left_join",
     (fun a b => JQuery.eval (envOf a b) (.leftJoin joinKey pad2 (.scan 0) (.scan 1))),
     .project (fun r => [col r 1, col r 2]) (.scan 2))]

def windowRows0 : List Row :=
  [r (some 1) (some 10), r (some 3) (some 30), r (some 3) (some 31), r (some 5) (some 50),
   r none (some 60)]

def windowRows1 : List Row := [r (some 7) (some 3), r (some 8) (some 5), r (some 9) (some 1)]

/-- The old and new days of the window's time. -/
def windowMoves : List (Int × Int) := [(2, 4), (4, 2), (2, 2)]

def windowJson (q : String × (List Row → List Row → List Row) × JQuery Nat Row) (m : Int × Int) :
    String :=
  let (name, input, query) := q
  let (t0, t1) := m
  let xs := input windowRows0 windowRows1
  let oldEnv := envOf3 windowRows0 windowRows1 (xs.filter (after t0))
  let newEnv := envOf3 windowRows0 windowRows1 (xs.filter (after t1))
  let entering := xs.filter fun a => after t1 a && !after t0 a
  let leaving := xs.filter fun a => after t0 a && !after t1 a
  let ts := JQuery.terms query
  let env := JQuery.termEnv oldEnv newEnv (envOf3 [] [] entering) (envOf3 [] [] leaving)
  let plus := evalSide env true ts
  let minus := evalSide env false ts
  jobj [("window", jstr name), ("s0", jrows windowRows0), ("s1", jrows windowRows1),
    ("old", toString t0), ("new", toString t1),
    ("old_rows", jrows (JQuery.eval oldEnv query)), ("new_rows", jrows (JQuery.eval newEnv query)),
    ("delta", jdelta (consolidate (change plus minus)))]

/-- The rows of a Z-set with a negative weight, each as many times as its weight: the deletes. -/
def negRows (z : ZSet Row) : List Row :=
  z.flatMap fun (a, w) => if w < 0 then List.replicate w.natAbs a else []

/-- The rows of a Z-set with a positive weight, each as many times as its weight: the inserts. -/
def posRows (z : ZSet Row) : List Row :=
  z.flatMap fun (a, w) => if w > 0 then List.replicate w.natAbs a else []

def kindName : ChangeKind → String
  | .insert => "insert"
  | .delete => "delete"
  | .updateBefore => "update_before"
  | .updateAfter => "update_after"

/-- One transaction's rows as `changes` labels them: its consolidated change, paired by key c0. -/
def txLabeled (before after : List (File Row)) : List (Row × ChangeKind) :=
  let z := consolidate (txChange before after)
  pairByKey (col · 0) (negRows z) (posRows z)

/--
Changeset cases: the live files of a table before its first transaction and after each one. A
copy-on-write delete (its kept rows cancel), an update by key, a key with two deleted rows (no
pairing), a compaction then an append, a NULL key, a replace of other keys, and a duplicate row.
-/
def changesetCases : List (String × List (List (File Row))) :=
  [("append_then_delete",
      [[⟨1, [r (some 1) (some 10), r (some 2) (some 20)]⟩],
       [⟨1, [r (some 1) (some 10), r (some 2) (some 20)]⟩, ⟨2, [r (some 3) (some 30)]⟩],
       [⟨2, [r (some 3) (some 30)]⟩, ⟨3, [r (some 1) (some 10)]⟩]]),
   ("update_by_key",
      [[⟨1, [r (some 1) (some 10), r (some 2) (some 20)]⟩],
       [⟨2, [r (some 1) (some 11), r (some 2) (some 20)]⟩]]),
   ("key_not_unique",
      [[⟨1, [r (some 1) (some 10), r (some 1) (some 12)]⟩],
       [⟨2, [r (some 1) (some 11)]⟩]]),
   ("compaction_then_append",
      [[⟨1, [r (some 1) (some 10)]⟩, ⟨2, [r (some 2) (some 20)]⟩],
       [⟨3, [r (some 1) (some 10), r (some 2) (some 20)]⟩],
       [⟨3, [r (some 1) (some 10), r (some 2) (some 20)]⟩, ⟨4, [r (some 3) (some 30)]⟩]]),
   ("null_key",
      [[⟨1, [r none (some 1)]⟩], [⟨2, [r none (some 2)]⟩]]),
   ("replace_other_keys",
      [[⟨1, [r (some 1) (some 10), r (some 2) (some 20)]⟩],
       [⟨2, [r (some 1) (some 10), r (some 3) (some 30)]⟩]]),
   ("duplicate_row",
      [[⟨1, [r (some 1) (some 10), r (some 1) (some 10)]⟩],
       [⟨2, [r (some 1) (some 10)]⟩]])]

def changesetJson (c : String × List (List (File Row))) : String :=
  let (name, states) := c
  let steps := states.zip states.tail
  jobj [("changeset", jstr name), ("states", jarr (states.map jfiles)),
    ("transactions", jarr (steps.map fun (b, a) =>
      jarr ((txLabeled b a).map fun (row, k) =>
        jobj [("row", jrow row), ("change", jstr (kindName k))]))),
    ("net", jdelta (consolidate (txChange (states.headD []) (states.getLastD []))))]

open Wvlet.Oltp.Mirror (DataFile DelFile Layers)

/-- A data file's or a layer's rows as fixture rows. -/
def lrows (rs : List (Int × Int)) : List Row := rs.map fun (k, v) => [some k, some v]

/-- The data files of `L'` whose id `L` has, and the data files only one side has. -/
def layerKept (L L' : Layers Int Int) : List (DataFile Int Int) :=
  L'.files.filter fun f => L.files.any (·.id == f.id)

def layerAdded (L L' : Layers Int Int) : List (DataFile Int Int) :=
  L'.files.filter fun f => !L.files.any (·.id == f.id)

def layerRetired (L L' : Layers Int Int) : List (DataFile Int Int) :=
  L.files.filter fun f => !L'.files.any (·.id == f.id)

/-- The change of one transaction from layers `L` to `L'`, as fixture rows. -/
def layerZ (L L' : Layers Int Int) : ZSet Row :=
  (Wvlet.LogCatalog.DeleteFiles.layerChange L.dels L'.dels (layerKept L L') (layerAdded L L')
    (layerRetired L L')).map fun ((k, v), w) => ([some k, some v], w)

def layerLabeled (L L' : Layers Int Int) : List (Row × ChangeKind) :=
  let z := consolidate (layerZ L L')
  pairByKey (col · 0) (negRows z) (posRows z)

def df (id since : Nat) (rows : List (Int × Int)) : DataFile Int Int := ⟨id, since, rows⟩

def dl (seq : Nat) (keys : List Int) : DelFile Int := ⟨seq, keys⟩

/--
Delete-file changeset cases: a keyed upsert (an update), a keyed delete, a delete file that hides a
key an older one already hid, a compaction that applies and retires a delete file (nothing), a
replace of a table with delete files, two transactions of one batch (a delete file and an append at
the same seq, which it doesn't hide), and a delete file of keys outside a file's key range.
-/
def deleteCases : List (String × List (Layers Int Int)) :=
  let base : Layers Int Int := ⟨[df 1 1 [(1, 10), (2, 20)]], [], 1⟩
  [("upsert", [base, ⟨[df 1 1 [(1, 10), (2, 20)], df 2 2 [(1, 11)]], [dl 2 [1]], 2⟩]),
   ("keyed_delete", [base, ⟨[df 1 1 [(1, 10), (2, 20)]], [dl 2 [2]], 2⟩]),
   ("hidden_twice",
      [base, ⟨[df 1 1 [(1, 10), (2, 20)], df 2 2 [(1, 11)]], [dl 2 [1]], 2⟩,
       ⟨[df 1 1 [(1, 10), (2, 20)], df 2 2 [(1, 11)]], [dl 2 [1], dl 3 [1]], 3⟩]),
   ("compaction_applies_deletes",
      [⟨[df 1 1 [(1, 10), (2, 20)], df 2 2 [(1, 11)]], [dl 2 [1]], 2⟩,
       ⟨[df 2 2 [(1, 11)], df 3 2 [(2, 20)]], [], 3⟩]),
   ("replace_with_deletes",
      [⟨[df 1 1 [(1, 10), (2, 20)], df 2 2 [(1, 11)]], [dl 2 [1]], 2⟩,
       ⟨[df 3 3 [(3, 30)]], [], 3⟩]),
   ("group_commit",
      [base, ⟨[df 1 1 [(1, 10), (2, 20)]], [dl 2 [2]], 2⟩,
       ⟨[df 1 1 [(1, 10), (2, 20)], df 2 2 [(2, 21)]], [dl 2 [2]], 2⟩]),
   ("keys_outside_range",
      [⟨[df 1 1 [(1, 10), (2, 20)], df 2 1 [(5, 50)]], [], 1⟩,
       ⟨[df 1 1 [(1, 10), (2, 20)], df 2 1 [(5, 50)]], [dl 2 [5, 7]], 2⟩])]

def jlayers (L : Layers Int Int) : String :=
  jobj [("files", jarr (L.files.map fun f =>
      jobj [("id", toString f.id), ("since", toString f.since), ("rows", jrows (lrows f.rows))])),
    ("dels", jarr (L.dels.map fun d =>
      jobj [("seq", toString d.seq), ("keys", jarr (d.keys.map toString))]))]

def deleteJson (c : String × List (Layers Int Int)) : String :=
  let (name, states) := c
  let steps := states.zip states.tail
  let first := states.headD ⟨[], [], 0⟩
  let last := states.getLastD ⟨[], [], 0⟩
  jobj [("changeset", jstr name), ("layers", jarr (states.map jlayers)),
    ("transactions", jarr (steps.map fun (b, a) =>
      jarr ((layerLabeled b a).map fun (row, k) =>
        jobj [("row", jrow row), ("change", jstr (kindName k))]))),
    ("net", jdelta (consolidate (layerZ first last)))]

/-- A schema version: its columns' ids and names, in order. -/
abbrev Version := List (Nat × String)

/-- A row written at version `v`, read in the columns `target` by column id. -/
def readById (versions : List Version) (target : Version) (v : Nat) (row : Row) : Row :=
  target.map fun (c, _) =>
    match ((versions.getD v []).findIdx? (·.1 == c)) with
    | some i => (row[i]?).getD none
    | none => none

def sf (id v : Nat) (rows : List Row) : Stored Row := ⟨id, v, rows⟩

def r3 (a b c : Option Int) : Row := [a, b, c]

/--
Schema changeset cases: (name, schema versions, the stored files before the first transaction and
after each one). The files are read in the last version's columns.
-/
def schemaCases : List (String × List Version × List (List (Stored Row))) :=
  [("add_column", [[(0, "k"), (1, "a")], [(0, "k"), (1, "a"), (2, "b")]],
      [[sf 1 0 [r (some 1) (some 10), r (some 2) (some 20)]],
       [sf 1 0 [r (some 1) (some 10), r (some 2) (some 20)]],
       [sf 1 0 [r (some 1) (some 10), r (some 2) (some 20)], sf 2 1 [r3 (some 3) (some 30) (some 300)]],
       [sf 2 1 [r3 (some 3) (some 30) (some 300)],
        sf 3 1 [r3 (some 1) (some 11) (some 100), r3 (some 2) (some 20) none]]]),
   ("drop_column", [[(0, "k"), (1, "a"), (2, "b")], [(0, "k"), (2, "b")]],
      [[sf 1 0 [r3 (some 1) (some 10) (some 100), r3 (some 2) (some 20) (some 200)]],
       [sf 1 0 [r3 (some 1) (some 10) (some 100), r3 (some 2) (some 20) (some 200)]],
       [sf 2 1 [r (some 1) (some 100), r (some 2) (some 201)]]]),
   ("rename_column", [[(0, "k"), (1, "a")], [(0, "k"), (1, "b")]],
      [[sf 1 0 [r (some 1) (some 10)]],
       [sf 1 0 [r (some 1) (some 10)], sf 2 1 [r (some 2) (some 20)]],
       [sf 2 1 [r (some 2) (some 20)], sf 3 1 [r (some 1) (some 11)]]]),
   ("drop_and_readd", [[(0, "k"), (1, "a")], [(0, "k")], [(0, "k"), (2, "a")]],
      [[sf 1 0 [r (some 1) (some 10)]],
       [sf 1 0 [r (some 1) (some 10)], sf 2 1 [[some 2]]],
       [sf 1 0 [r (some 1) (some 10)], sf 2 1 [[some 2]], sf 3 2 [r (some 3) (some 30)]]]),
   ("rewrite_new_type", [[(0, "k"), (1, "a")], [(0, "k"), (2, "a")]],
      [[sf 1 0 [r (some 1) (some 10), r (some 2) (some 20)]],
       [sf 2 1 [r (some 1) (some 10), r (some 2) (some 20)]]]),
   ("restore", [[(0, "k"), (1, "a")], [(0, "k"), (1, "a"), (2, "b")], [(0, "k"), (1, "a")]],
      [[sf 1 0 [r (some 1) (some 10)]],
       [sf 1 0 [r (some 1) (some 10)], sf 2 1 [r3 (some 2) (some 20) (some 200)]],
       [sf 3 0 [r (some 1) (some 10)]]])]

def jversion (v : Version) : String :=
  jarr (v.map fun (i, n) => jobj [("id", toString i), ("name", jstr n)])

def jstored (fs : List (Stored Row)) : String :=
  jarr (fs.map fun f =>
    jobj [("id", toString f.id), ("version", toString f.version), ("rows", jrows f.rows)])

def schemaJson (c : String × List Version × List (List (Stored Row))) : String :=
  let (name, versions, states) := c
  let read := readById versions (versions.getLastD [])
  let files := states.map (readFiles read)
  let steps := files.zip files.tail
  jobj [("changeset", jstr name), ("versions", jarr (versions.map jversion)),
    ("states", jarr (states.map jstored)),
    ("transactions", jarr (steps.map fun (b, a) =>
      jarr ((txLabeled b a).map fun (row, k) =>
        jobj [("row", jrow row), ("change", jstr (kindName k))]))),
    ("net", jdelta (consolidate (txChange (files.headD []) (files.getLastD []))))]

/-- The fixture document. -/
def fixture : String :=
  let cases := changes.flatMap fun c =>
    queries.map (caseJson c) ++ joinQueries.map (joinCaseJson c) ++
      aggQueries.map (aggCaseJson c)
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe incremental-traces (do not edit by hand)\",\n" ++
  "  \"cases\": [\n" ++ ",\n".intercalate (cases.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"keyed\": [\n" ++ ",\n".intercalate (keyedCases.map (fun c => "    " ++ keyedJson c)) ++
  "\n  ],\n" ++
  "  \"window\": [\n" ++ ",\n".intercalate (windowQueries.flatMap (fun q =>
    windowMoves.map (fun m => "    " ++ windowJson q m))) ++
  "\n  ],\n" ++
  "  \"changesets\": [\n" ++
  ",\n".intercalate (changesetCases.map (fun c => "    " ++ changesetJson c)) ++
  "\n  ],\n" ++
  "  \"deleteChangesets\": [\n" ++
  ",\n".intercalate (deleteCases.map (fun c => "    " ++ deleteJson c)) ++
  "\n  ],\n" ++
  "  \"schemaChangesets\": [\n" ++
  ",\n".intercalate (schemaCases.map (fun c => "    " ++ schemaJson c)) ++
  "\n  ]\n" ++
  "}\n"

end Wvlet.Incremental.Traces
