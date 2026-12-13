/-
Licensed under the Apache License, Version 2.0.

Conformance traces for correlated scalar subqueries, exported as JSON so that a Scala test can
replay them against the engine. An outer table with NULL keys, duplicate rows, and keys without a
group meets an inner table with NULL keys, NULL values, a group whose values are all NULL, and
duplicate rows, through subqueries with `count(*)`, `count(d)`, `sum`, `max`, and expressions
over them whose value over no rows is or is not NULL, correlated by one key, one key and a local
filter, or two keys. Each case gives the value of the engine's plan (`planScalar`) per outer row,
which `Rule.lean` proves equal to SQL's. Items without an aggregate call (constants, `coalesce`,
`is null`) read an inner table with one row per key, where `planItem_sound` holds, and the inner
table with duplicate keys, where the checked plan (`planItem`) fails for outer rows with several
matching rows (`"error"`).

Columns: `a`, `b` on the outer table (ids 0, 1), `c`, `d` on the inner table (ids 2, 3).
-/
import WvletFormal.Scalar.Necessity
import WvletFormal.Decorrelate.Traces

namespace Wvlet.Scalar.Traces

open Wvlet.Algebra
open Wvlet.Decorrelate
open Wvlet.Rewrite (Value Tri)
open Wvlet.Pushdown.Traces (jvalue mkRow)
open Wvlet.Decorrelate.Traces (jwhere)

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

def L : List Col := [0, 1]

private def a : Term := .col 0
private def b : Term := .col 1
private def c : Term := .col 2
private def d : Term := .col 3

private def v (n : Int) : Value := .int n

def leftRows : List (List Value) :=
  [[v 1, v 10], [v 1, v 10], [v 2, .null], [.null, v 30], [v 3, v 40], [v 4, v 5], [v 6, v 6]]

/-- Inner rows, at columns 2 and 3: key 3's only value is NULL, NULL keys have rows, and no row
has key 6. -/
def rightRows : List (List Value) :=
  [[v 1, v 100], [v 1, .null], [v 1, v 100], [v 2, v 5], [v 4, v 5], [.null, v 30], [.null, v 7],
    [v 3, .null], [v 5, v 40]]

def ls : Rel := leftRows.map mkRow
/-- Inner rows with one row per key: key 3's value is NULL, and NULL keys still have two rows. -/
def uniqueRows : List (List Value) :=
  [[v 1, v 100], [v 2, v 5], [v 3, .null], [v 4, v 5], [.null, v 30], [.null, v 7], [v 5, v 40]]

def us : Rel := uniqueRows.map fun r => mkRow ([.null, .null] ++ r)

def rs : Rel := rightRows.map fun r => mkRow ([.null, .null] ++ r)

/-- The integer values of `d` in a group, NULLs skipped. -/
private def ds (r : Rel) : List Int := r.filterMap fun y =>
  match y 3 with
  | .int n => some n
  | _ => none

private def maxOf : List Int → Value
  | [] => .null
  | n :: ns => .int (ns.foldl max n)

/-- Aggregates in SQL, with their value over a group's rows. -/
def aggs : List (String × Agg) :=
  [ ("count(*)", fun r => .int r.length)
  , ("count(d)", fun r => .int (ds r).length)
  , ("sum(d)", fun r => if (ds r).isEmpty then .null else .int (ds r).sum)
  , ("max(d)", fun r => maxOf (ds r))
  , ("count(*) + 1", fun r => .int (r.length + 1))
  , ("coalesce(sum(d), 0)", fun r => .int (ds r).sum)
  , ("case when count(*) > 0 then null else 1 end", fun r => if r.length > 0 then .null else .int 1) ]

private def orElse (x y : Value) : Value := if x = .null then y else x

/-- Items without an aggregate call in SQL, with their value on a row. -/
def items : List (String × RowItem) :=
  [ ("42", fun _ => .int 42)
  , ("d", fun y => y 3)
  , ("coalesce(d, 0)", fun y => orElse (y 3) (.int 0))
  , ("coalesce(c, 9)", fun y => orElse (y 2) (.int 9))
  , ("case when d is null then 1 else 2 end", fun y => if y 3 = .null then .int 1 else .int 2)
  , ("case when d is null then 1 else null end", fun y => if y 3 = .null then .int 1 else .null) ]

/-- Correlations: the keys (`outer = inner`) and the subquery's local conjuncts. -/
def wheres : List (Keys × List Cond) :=
  [ ([(a, c)], [])
  , ([(a, c)], [.not (.isNull d)])
  , ([(a, c)], [.lt d (.lit (v 100))])
  , ([(a, c), (b, d)], []) ]

/-- The subquery's WHERE: `inner = outer` per key, then the local conjuncts. -/
def subWhere (ks : Keys) (lws : List Cond) : List Cond :=
  ks.map (fun (o, i) => Cond.eq i o) ++ lws

def jrow (x : Row) (val : Value) : String := jarr ((L.map fun i => jvalue (x i)) ++ [jvalue val])

def jcase (agg : String × Agg) (w : Keys × List Cond) : String :=
  let (ks, lws) := w
  let rows := planScalar ks agg.2 (filter (andAll lws) rs) ls
  jobj [ ("agg", jstr agg.1)
       , ("where", jwhere (subWhere ks lws))
       , ("emptyIsNull", if agg.2 [] = .null then "true" else "false")
       , ("rows", jarr (rows.map fun (x, val) => jrow x val)) ]

/-- The items' cases are the values of `planScalar` over `rowValue`: NULL over no rows. -/
def jitem (item : String × RowItem) (w : Keys × List Cond) : String :=
  let (ks, lws) := w
  let rows := planScalar ks (rowValue item.2) (filter (andAll lws) us) ls
  jobj [ ("item", jstr item.1)
       , ("where", jwhere (subWhere ks lws))
       , ("rows", jarr (rows.map fun (x, val) => jrow x val)) ]

/-- The items' cases over the inner table with duplicate keys: `planItem`'s value or `"error"`. -/
def jchecked (item : String × RowItem) (w : Keys × List Cond) : String :=
  let (ks, lws) := w
  let rows := planItem ks item.2 (filter (andAll lws) rs) ls
  let jval : Option Value → String
    | some val => jvalue val
    | none => jstr "error"
  jobj [ ("item", jstr item.1)
       , ("where", jwhere (subWhere ks lws))
       , ("rows", jarr (rows.map fun (x, val) => jarr ((L.map fun i => jvalue (x i)) ++ [jval val]))) ]

def fixture : String :=
  let rowCases := wheres.flatMap fun w => items.map fun item => jitem item w
  let checkedCases := wheres.flatMap fun w => items.map fun item => jchecked item w
  let cases := wheres.flatMap fun w => aggs.map fun agg => jcase agg w
  jobj [ ("left", jarr (leftRows.map fun r => jarr (r.map jvalue)))
       , ("right", jarr (rightRows.map fun r => jarr (r.map jvalue)))
       , ("unique", jarr (uniqueRows.map fun r => jarr (r.map jvalue)))
       , ("cases", "[\n  " ++ ",\n  ".intercalate cases ++ "\n]")
       , ("itemCases", "[\n  " ++ ",\n  ".intercalate rowCases ++ "\n]")
       , ("checkedCases", "[\n  " ++ ",\n  ".intercalate checkedCases ++ "\n]") ] ++ "\n"

end Wvlet.Scalar.Traces
