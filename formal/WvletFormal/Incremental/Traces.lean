/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the Z-set model of incremental models, exported as JSON so that a Scala
test can replay them against the engine's file diff (`FileDiff`), the cancellation of a model's
inserted and deleted rows (`ZSet.consolidate`), and the whole-row apply (`RowDeletes`).

Sources `s0` and `s1` have columns (c0, c1), both nullable integers. Each case gives the live
files of each source at the recorded version (`before`) and the current one (`after`): appends,
a delete by a rewritten file, a compaction that merges files with a new row, a replaced table,
and no change. The linear queries are a scan, a filter, a projection, and a `union all` of both
sources (`ZSet.lean`); the join queries (`Join.lean`) are an inner join, a self-join, a filter and
projection over a join, a three-way join, and a join in a `union all`. A join's delta is its terms
(`JQuery.terms`) run over the added rows and over the retired rows. The fixture records the retired
and added file ids of each source, the consolidated change of the query over the sources' changes
(`delta`), and the apply of that change to the model's table at the old result (split into two
files) and to a table missing its first row, which fails when the change deletes that row's last
copy.
-/
import WvletFormal.Incremental.ZSet
import WvletFormal.Incremental.Join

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

/-- Queries with inner joins and their SQL text over `s0` and `s1`. -/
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
      (.join joinKey (.scan 0) (.scan 1))) (.scan 1))]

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

def envOf (a b : List Row) : Nat → List Row := fun s => if s = 0 then a else if s = 1 then b else []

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
    (query : String) (old new : List Row) (delta : ZSet Row) : String :=
  let (name, b0, a0, b1, a1) := c
  let half := old.length / 2
  let target := [old.take half, old.drop half]
  let broken := old.drop 1
  jobj [("change", jstr name), ("query", jstr query),
    ("s0", jsource b0 a0), ("s1", jsource b1 a1),
    ("old", jrows old), ("new", jrows new), ("delta", jdelta delta),
    ("target", jarr (target.map jrows)), ("applied", japply (apply old delta)),
    ("broken_target", jrows broken), ("broken_applied", japply (apply broken delta))]

def caseJson (c : String × List (File Row) × List (File Row) × List (File Row) × List (File Row))
    (q : String × Query Row) : String :=
  let (_, b0, a0, b1, a1) := c
  let old := eval (envOf (rowsOf b0) (rowsOf b1)) q.2
  let new := eval (envOf (rowsOf a0) (rowsOf a1)) q.2
  let dz := evalZ (zenvOf (change (rowsOf (added b0 a0)) (rowsOf (retired b0 a0)))
    (change (rowsOf (added b1 a1)) (rowsOf (retired b1 a1)))) q.2
  caseJsonOf c q.1 old new (consolidate dz)

/-- A join query's case: its terms over the added rows minus its terms over the retired rows. -/
def joinCaseJson (c : String × List (File Row) × List (File Row) × List (File Row) ×
    List (File Row)) (q : String × JQuery Nat Row) : String :=
  let (_, b0, a0, b1, a1) := c
  let oldEnv := envOf (rowsOf b0) (rowsOf b1)
  let newEnv := envOf (rowsOf a0) (rowsOf a1)
  let plus := evalAll (JQuery.termEnv oldEnv newEnv (envOf (rowsOf (added b0 a0)) (rowsOf (added b1 a1))))
    (JQuery.terms q.2)
  let minus := evalAll (JQuery.termEnv oldEnv newEnv
    (envOf (rowsOf (retired b0 a0)) (rowsOf (retired b1 a1)))) (JQuery.terms q.2)
  caseJsonOf c q.1 (JQuery.eval oldEnv q.2) (JQuery.eval newEnv q.2)
    (consolidate (change plus minus))

/-- The fixture document. -/
def fixture : String :=
  let cases := changes.flatMap fun c =>
    queries.map (caseJson c) ++ joinQueries.map (joinCaseJson c)
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe incremental-traces (do not edit by hand)\",\n" ++
  "  \"cases\": [\n" ++ ",\n".intercalate (cases.map ("    " ++ ·)) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.Incremental.Traces
