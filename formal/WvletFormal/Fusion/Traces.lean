/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the aggregate fusion model, exported as JSON so that a Scala test can
replay them against the engine's `FuseAggregates`. The table `t(a, b, x)` has NULLs in the filter
columns and in the aggregated column, and repeated values. Each filter `W i` is one branch of the
query

  `from {from t where W1 select f(x)} as q1, {from t where W2 select f(x)} as q2, ...`

`rows` lists f over the rows of each `W i` (the original branches), `fused` the masked f over the
rows of their `or` (the `if` form of `wvlet model extract`), and `filtered` f with a FILTER clause
over the rows of their `or` (the engine's form). `fused` agrees with `rows` for the aggregates that
skip NULLs (`masked_eq`, `countStar_eq`) and differs for `array_agg`, which the `if` form refuses
(`masks`); `filtered` agrees for every aggregate (`filterClause_rows`).
-/
import WvletFormal.Fusion.Rule

namespace Wvlet.Fusion.Traces

open Wvlet.Rewrite (Value Tri)
open Wvlet.Algebra

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

def a : Col := 0
def b : Col := 1
def x : Col := 2

def v : Option Int → Value
  | none => .null
  | some n => .int n

/-- The rows of t: (a, b, x). -/
def ts : List (Option Int × Option Int × Option Int) :=
  [(some 1, some 1, some 10), (some 1, some 2, some 10), (some 2, none, some 20),
   (some 2, some 1, none), (none, some 1, some 30), (some 3, some 2, some 40),
   (some 3, none, some 40), (some 4, some 1, some 50), (none, none, none), (some 5, some 2, some 60)]

def tRel : Rel := ts.map fun (p, q, r) => fun c =>
  if c = a then v p else if c = b then v q else if c = x then v r else .null

def lit (n : Int) : Term := .lit (.int n)

/-- A filter as the SQL the Scala test runs, and as a condition. -/
structure Branch where
  sql : String
  cond : Cond

/-- Filters with NULL operands (`a`, `b`), overlapping rows, and one that keeps no rows. -/
def branches : List Branch :=
  [⟨"a < 3", .lt (.col a) (lit 3)⟩,
   ⟨"a = 2 or b = 1", .or (.eq (.col a) (lit 2)) (.eq (.col b) (lit 1))⟩,
   ⟨"not (b = 1)", .not (.eq (.col b) (lit 1))⟩,
   ⟨"a = 9", .eq (.col a) (lit 9)⟩]

/-- The `or` of every filter. -/
def union : Cond := match branches.map (·.cond) with
  | [] => always
  | c :: cs => cs.foldl .or c

def jopt : Option Int → String
  | none => "null"
  | some n => toString n

def jval : Value → String
  | .int n => toString n
  | _ => "null"

def jfrac : Option (Int × Nat) → String
  | none => "null"
  | some (s, n) => jarr [toString s, toString n]

/-- An aggregate over a list of values, as JSON. -/
def aggJson (f : String) (vs : List Value) : String :=
  if f == "count" then toString (countA vs)
  else if f == "count_distinct" then toString (countDistinctA vs)
  else if f == "sum" then jopt (sumA vs)
  else if f == "min" then jopt (minA vs)
  else if f == "max" then jopt (maxA vs)
  else if f == "avg" then jfrac (avgA vs)
  else jarr ((arrayAggA vs).map jval)

def rowsOf (f : String) : String :=
  jarr (branches.map fun br =>
    if f == "count_star" then toString (filter br.cond tRel).length
    else aggJson f ((filter br.cond tRel).map (· x)))

def fusedOf (f : String) : String :=
  jarr (branches.map fun br =>
    if f == "count_star" then toString ((filter union tRel).countP br.cond.holds)
    else aggJson f ((filter union tRel).map (mask br.cond x)))

def filteredOf (f : String) : String :=
  jarr (branches.map fun br =>
    let rs := (filter union tRel).filter br.cond.holds
    if f == "count_star" then toString rs.length
    else aggJson f (rs.map (· x)))

def aggs : List (String × Bool) :=
  [("count_star", true), ("count", true), ("count_distinct", true), ("sum", true), ("min", true),
   ("max", true), ("avg", true), ("array_agg", false)]

def caseJson (f : String) (masks : Bool) : String :=
  jobj [("agg", jstr f), ("masks", toString masks), ("rows", rowsOf f), ("fused", fusedOf f),
    ("filtered", filteredOf f)]

/-- The fixture document. -/
def fixture : String :=
  let cases := aggs.map fun (f, m) => caseJson f m
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe fusion-traces (do not edit by hand)\",\n" ++
  "  \"t\": " ++ jarr (ts.map fun (p, q, r) => jarr [jopt p, jopt q, jopt r]) ++ ",\n" ++
  "  \"filters\": " ++ jarr (branches.map fun br => jstr br.sql) ++ ",\n" ++
  "  \"cases\": [\n" ++ ",\n".intercalate (cases.map ("    " ++ ·)) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.Fusion.Traces
