/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the pivot model, exported as JSON. A case is a pivot as Wvlet text over an
inline table `t(id, s, u, k)` or `t(s, k)`, with NULLs in every column, and

- `keys` and `columns`: the grouping keys and the select items of the rewrite, as Trino SQL, which
  `TrinoRewritePivotConformanceTest` (wvlet-lang) compares with the plan of `TrinoRewritePivot`
- `rows`: the rows of `pivot`, which `PivotAgreementTest` (wvlet-runner) compares with those of the
  Wvlet engine, DuckDB's own PIVOT, and Trino. `unsupported` lists the engines that refuse the form

The SQL text comes from the same `combinations`, `eqLit`, and `rewriteKeys` as the rewrite that the
theorem is about, but how a condition is written as text is not proved.
-/
import WvletFormal.Pivot.Rule

namespace Wvlet.Pivot.Traces

open Wvlet.Rewrite (Value Tri)
open Wvlet.Algebra

private def jstr (s : String) : String :=
  "\"" ++ ((s.replace "\\" "\\\\").replace "\"" "\\\"").replace "\n" "\\n" ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

private def jval : Value → String
  | .null => "null"
  | .int n => toString n
  | .bool b => toString b
  | .str s => jstr s

/-- A literal, in Wvlet and in SQL. -/
def lit : Value → String
  | .null => "null"
  | .int n => toString n
  | .bool b => toString b
  | .str s => "'" ++ s ++ "'"

/-- `Literal.unquotedValue`, of which the column names are made. -/
def text : Value → String
  | .null => "null"
  | v => v.text

/-! ### Inputs -/

def id : Col := 0
def s : Col := 1
def u : Col := 2
def k : Col := 3

def colName (c : Col) : String :=
  if c = id then "id" else if c = s then "s" else if c = u then "u" else "k"

structure Input where
  name : String
  cols : List Col
  rows : List (List Value)
  isEmpty : Bool := false

def all : List (List Value) :=
  [[.int 1, .str "a", .str "x", .int 10], [.int 1, .str "b", .str "y", .int 20],
   [.int 1, .str "a", .str "y", .int 5], [.int 2, .str "c", .str "x", .int 7],
   [.int 3, .null, .str "x", .int 9], [.null, .str "a", .str "x", .int 4],
   [.null, .str "b", .null, .null], [.int 4, .str "b", .str "x", .null],
   [.int 1, .str "a", .str "x", .int 10], [.int 3, .null, .null, .null]]

def narrowed : List (List Value) := all.map fun r => [r.getD 1 .null, r.getD 3 .null]

def wide : Input := ⟨"all", [id, s, u, k], all, false⟩
/-- No row has a listed value. -/
def unlisted : Input :=
  ⟨"unlisted", [id, s, u, k], all.filter fun r => r.getD 1 .null == .str "c", false⟩
def empty : Input := ⟨"empty", [id, s, u, k], all, true⟩
/-- A pivot on s that aggregates k has no column left to group by. -/
def narrow : Input := ⟨"narrow", [s, k], narrowed, false⟩
def narrowEmpty : Input := ⟨"narrow-empty", [s, k], narrowed, true⟩

def Input.rel (i : Input) : Rel :=
  if i.isEmpty then []
  else i.rows.map fun r => fun c => ((i.cols.zip r).lookup c).getD .null

/-- The inline table. An empty input filters every row, which keeps the types of its columns. -/
def Input.query (i : Input) : String :=
  "from [" ++ ", ".intercalate (i.rows.map fun r => "[" ++ ", ".intercalate (r.map lit) ++ "]") ++
    "] as t(" ++ ", ".intercalate (i.cols.map colName) ++ ")" ++
    (if i.isEmpty then "\nwhere k > 100" else "")

/-! ### Aggregates -/

/-- An aggregate call with its text: `sql` up to the FILTER clause, and the text of its own. -/
structure SqlCall where
  call : Call
  sql : String
  own : String := ""

inductive SqlItem where
  | call (c : SqlCall)
  | minus (a b : SqlItem)

def subtract : Value → Value → Value
  | .int a, .int b => .int (a - b)
  | _, _ => .null

def SqlItem.item : SqlItem → Item
  | .call c => .call c.call
  | .minus a b => .bin subtract a.item b.item

/-- The text of `Item.filtered`: `w` in a FILTER clause, or `(<own>) and (<w>)`. -/
def SqlItem.filteredSql (w : String) : SqlItem → String
  | .call c =>
    let cond := if c.own.isEmpty then w else s!"({c.own}) and ({w})"
    s!"{c.sql} filter (where {cond})"
  | .minus a b => s!"{a.filteredSql w} - {b.filteredSql w}"

/-- An item of `agg`: its text in Wvlet, its name when it has one, and its name otherwise. -/
structure AggItem where
  wv : String
  name : String := ""
  unnamed : String := ""
  item : SqlItem

/-- The `agg` line, after definitions of the functions it calls. -/
structure Aggs where
  defs : String := ""
  items : List AggItem

def ofInt : Option Int → Value
  | none => .null
  | some n => .int n

def onK (f : List Value → Value) : Rel → Value := fun rs => f (rs.map (· k))

/-- A list as text: `Value` has no arrays. -/
def arrayText (vs : List Value) : Value :=
  if vs.isEmpty then .null else .str (jarr (vs.map jval))

def sumK : SqlItem := .call ⟨⟨onK fun vs => ofInt (Fusion.sumA vs), [k], none⟩, "sum(k)", ""⟩
def maxK : SqlItem := .call ⟨⟨onK fun vs => ofInt (Fusion.maxA vs), [k], none⟩, "max(k)", ""⟩
def countK : SqlItem := .call ⟨⟨onK fun vs => .int (Fusion.countA vs), [k], none⟩, "count(k)", ""⟩
def countAll : SqlItem := .call ⟨⟨fun rs => .int rs.length, [], none⟩, "count(*)", ""⟩
def arrayK : SqlItem := .call ⟨⟨onK arrayText, [k], none⟩, "array_agg(k)", ""⟩
/-- `sum(k) filter (where u = 'x' or u = 'y')`: its own condition needs parentheses. -/
def sumWhere : SqlItem := .call
  ⟨⟨onK fun vs => ofInt (Fusion.sumA vs), [k],
    some (.or (.eq (.col u) (.lit (.str "x"))) (.eq (.col u) (.lit (.str "y"))))⟩,
   "sum(k)", "u = 'x' or u = 'y'"⟩
/-- `count(*) filter (where k is null)`: TRUE on a row whose k is masked. -/
def countNulls : SqlItem := .call
  ⟨⟨fun rs => .int rs.length, [], some (.isNull (.col k))⟩, "count(*)", "k is null"⟩

def noAgg : Aggs := ⟨"", []⟩

/-- Aggregates over any input. -/
def aggs : List Aggs :=
  [noAgg,
   ⟨"", [⟨"_.count", "", "count_star()", countAll⟩]⟩,
   ⟨"", [⟨"k.sum", "", "sum(k)", sumK⟩]⟩,
   ⟨"", [⟨"k.sum", "total", "", sumK⟩, ⟨"k.max", "top", "", maxK⟩]⟩,
   ⟨"", [⟨"k.sum", "", "sum(k)", sumK⟩, ⟨"k.count", "", "count(k)", countK⟩]⟩,
   ⟨"", [⟨"k.to_array", "", "", arrayK⟩]⟩,
   ⟨"def null_count(x: long): long = sql\"count(*) filter (where ${x} is null)\"\n",
    [⟨"null_count(k)", "", "", countNulls⟩]⟩]

/-- Aggregates that also read u. -/
def aggsOfU : List Aggs :=
  [⟨"def sum_xy(x: long, y: string): long = " ++
      "sql\"sum(${x}) filter (where ${y} = 'x' or ${y} = 'y')\"\n",
    [⟨"sum_xy(k, u)", "n", "", sumWhere⟩, ⟨"_.count", "c", "", countAll⟩]⟩]

/-- An expression over two calls, which only Trino takes. -/
def difference : Aggs := ⟨"", [⟨"k.sum - _.count", "", "", .minus sumK countAll⟩]⟩

/-! ### Cases -/

/-- A grouping key: a column, and its new name. -/
structure GroupKey where
  col : Col
  name : String := ""

structure Case where
  input : Input
  on : List Key
  groupBy : List GroupKey
  aggs : Aggs
  unsupported : List String := []

def Case.pivot (c : Case) : Pivot :=
  ⟨c.input.cols, c.on, c.groupBy.map fun g => fun r => r g.col, c.aggs.items.map (·.item.item)⟩

def nameAs (name : String) : String := if name.isEmpty then "" else s!" as {name}"

def Case.query (c : Case) : String :=
  let on := c.on.map fun key =>
    s!"{colName key.col} in ({", ".intercalate (key.values.map lit)})"
  let groupBy := c.groupBy.map fun g => colName g.col ++ nameAs g.name
  let items := c.aggs.items.map fun a => a.wv ++ nameAs a.name
  c.aggs.defs ++ c.input.query ++ "\npivot on " ++ ", ".intercalate on ++
    (if groupBy.isEmpty then "" else "\ngroup by " ++ ", ".intercalate groupBy) ++
    (if items.isEmpty then "" else "\nagg " ++ ", ".intercalate items)

/-- The text of `condOf`. -/
def condSql (c : List (Col × Value)) : String :=
  " and ".intercalate (c.map fun (col, v) =>
    match eqLit col v with
    | .isNull _ => s!"{colName col} is null"
    | _ => s!"{colName col} = {lit v}")

/-- The select items of `pivotItems`: name and SQL. -/
def Case.columns (c : Case) : List (String × String) :=
  let appendsName := c.aggs.items.length > 1 || c.aggs.items.any fun a => !a.name.isEmpty
  (combinations c.on).flatMap fun combination =>
    let values := "_".intercalate (combination.map fun x => text x.2)
    match c.aggs.items with
    | [] => [(values, s!"count_if({condSql combination})")]
    | items => items.map fun a =>
      let name := if a.name.isEmpty then a.unnamed else a.name
      (if appendsName then s!"{values}_{name}" else values,
        a.item.filteredSql (condSql combination))

/-- The grouping keys of `rewriteKeys`: name and SQL. A given key without a name has its column's. An
implied key is the column that reads a row of column ids. -/
def Case.keys (c : Case) : List (String × String) :=
  if c.groupBy.isEmpty then
    (rewriteKeys c.pivot).map fun key =>
      match c.input.cols.find? (fun col => key (fun x => .int x) == .int col) with
      | some col => ("", colName col)
      | none => ("", "?")
  else c.groupBy.map fun g => (if g.name.isEmpty then colName g.col else g.name, colName g.col)

def Case.json (c : Case) : String :=
  let named := fun (n, sql) => jobj [("name", jstr n), ("sql", jstr sql)]
  jobj [("input", jstr c.input.name), ("query", jstr c.query),
    ("keys", jarr (c.keys.map named)), ("columns", jarr (c.columns.map named)),
    ("unsupported", jarr (c.unsupported.map jstr)),
    ("rows", jarr ((Pivot.pivot c.pivot c.input.rel).map fun r => jarr (r.map jval)))]

def ab : Key := ⟨s, [.str "a", .str "b"]⟩
def xy : Key := ⟨u, [.str "x", .str "y"]⟩
def aNull : Key := ⟨s, [.str "a", .null]⟩
def xNull : Key := ⟨u, [.null, .str "x"]⟩
def twice : Key := ⟨s, [.str "a", .str "a"]⟩
def numbers : Key := ⟨k, [.int 10, .int 20]⟩

def groupBys : List (List GroupKey) :=
  [[], [⟨id, ""⟩], [⟨id, "g"⟩, ⟨u, ""⟩], [⟨s, ""⟩]]

def cross (inputs : List Input) (ons : List (List Key)) (bys : List (List GroupKey))
    (as : List Aggs) (unsupported : List String := []) : List Case :=
  inputs.flatMap fun i => ons.flatMap fun on => bys.flatMap fun b => as.map fun a =>
    ⟨i, on, b, a, unsupported⟩

def cases : List Case :=
  cross [wide] [[ab], [ab, xy], [aNull], [aNull, xNull], [numbers]] groupBys (aggs ++ aggsOfU) ++
  -- DuckDB takes no value twice
  cross [wide] [[twice]] groupBys (aggs ++ aggsOfU) ["duckdb"] ++
  cross [unlisted, empty] [[ab], [ab, xy]] groupBys (aggs ++ aggsOfU) ++
  cross [narrow, narrowEmpty] [[ab], [aNull]] [[]] aggs ++
  cross [wide, empty] [[ab], [aNull, xNull]] groupBys [difference] ["duckdb", "wvlet"] ++
  cross [narrowEmpty] [[ab]] [[]] [difference] ["duckdb", "wvlet"]

/-- The fixture document. -/
def fixture : String :=
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe pivot-traces (do not edit by hand)\",\n" ++
  "  \"cases\": [\n" ++ ",\n".intercalate (cases.map fun c => "    " ++ c.json) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.Pivot.Traces
