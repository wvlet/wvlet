/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the pivot model, exported as JSON. A case is a pivot as Wvlet text over an
inline table `t(id, s, u, k)` or `t(s, k)`, with NULLs in every column, and

- `keys` and `columns`: the grouping keys and the select items of the rewrite, as Trino SQL, which
  `TrinoRewritePivotConformanceTest` (wvlet-lang) compares with the plan of `TrinoRewritePivot`
- `rows`: the rows of `pivot`, which `PivotAgreementTest` (wvlet-runner) compares with those of the
  Wvlet engine, DuckDB's own PIVOT, and Trino. `unsupported` lists the engines that refuse the form

The SQL text prints what `rewriteKeys` and `pivotItems` return, the definitions that `rewrite_eq` is
about. That the printed text means what the model says is not proved, and neither are the names.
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

def termSql : Term → String
  | .col c => colName c
  | .lit v => lit v

/-- A condition as SQL, for the forms that the cases use. -/
def condSql : Cond → String
  | .eq a b => s!"{termSql a} = {termSql b}"
  | .lt a b => s!"{termSql a} < {termSql b}"
  | .isNull a => s!"{termSql a} is null"
  | .inList a vs => s!"{termSql a} in ({", ".intercalate (vs.map lit)})"
  | .not p => s!"not ({condSql p})"
  | .and p q => s!"{condSql p} and {condSql q}"
  | .or p q => s!"{condSql p} or {condSql q}"

/-- A call with its FILTER clause. The rule puts parentheses around a clause that the call had
before, and around the condition that it adds. -/
def callSql (c : Call) : String :=
  match c.label, c.own with
  | .countIf w, _ => s!"count_if({condSql w})"
  | .fn sql _, none => sql
  | .fn sql true, some (.and o w) => s!"{sql} filter (where ({condSql o}) and ({condSql w}))"
  | .fn sql _, some w => s!"{sql} filter (where {condSql w})"

/-- An item as SQL. The only operation of the cases is `-`. -/
def itemSql : Item → String
  | .call c => callSql c
  | .lit v => lit v
  | .bin _ a b => s!"{itemSql a} - {itemSql b}"

def subtract : Value → Value → Value
  | .int a, .int b => .int (a - b)
  | _, _ => .null

/-- An item of `agg`: its text in Wvlet, its name when it has one, and its name otherwise. -/
structure AggItem where
  wv : String
  name : String := ""
  unnamed : String := ""
  item : Item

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

/-- `sql` over the values of k. -/
def callK (sql : String) (f : List Value → Value) : Item :=
  .call ⟨.fn sql false, onK f, [k], none⟩

def sumK : Item := callK "sum(k)" fun vs => ofInt (Fusion.sumA vs)
def maxK : Item := callK "max(k)" fun vs => ofInt (Fusion.maxA vs)
def countK : Item := callK "count(k)" fun vs => .int (Fusion.countA vs)
def arrayK : Item := callK "array_agg(k)" arrayText
/-- `sum(k) filter (where u = 'x' or u = 'y')`: its own condition needs parentheses. -/
def sumWhere : Item := .call
  ⟨.fn "sum(k)" true, onK fun vs => ofInt (Fusion.sumA vs), [k],
    some (.or (.eq (.col u) (.lit (.str "x"))) (.eq (.col u) (.lit (.str "y"))))⟩
/-- `count(*) filter (where k is null)`: TRUE on a row whose k is masked. -/
def countNulls : Item := .call
  ⟨.fn "count(*)" true, fun rs => .int rs.length, [], some (.isNull (.col k))⟩

def noAgg : Aggs := ⟨"", []⟩

/-- Aggregates over any input. -/
def aggs : List Aggs :=
  [noAgg,
   ⟨"", [⟨"_.count", "", "count_star()", countRows⟩]⟩,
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
    [⟨"sum_xy(k, u)", "n", "", sumWhere⟩, ⟨"_.count", "c", "", countRows⟩]⟩]

/-- An expression over two calls, which only Trino takes. -/
def difference : Aggs := ⟨"", [⟨"k.sum - _.count", "", "", .bin subtract sumK countRows⟩]⟩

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
  ⟨c.input.cols, c.on, c.groupBy.map fun g => fun r => r g.col, c.aggs.items.map (·.item)⟩

def nameAs (name : String) : String := if name.isEmpty then "" else s!" as {name}"

def Case.query (c : Case) : String :=
  let on := c.on.map fun key =>
    s!"{colName key.col} in ({", ".intercalate (key.values.map lit)})"
  let groupBy := c.groupBy.map fun g => colName g.col ++ nameAs g.name
  let items := c.aggs.items.map fun a => a.wv ++ nameAs a.name
  c.aggs.defs ++ c.input.query ++ "\npivot on " ++ ", ".intercalate on ++
    (if groupBy.isEmpty then "" else "\ngroup by " ++ ", ".intercalate groupBy) ++
    (if items.isEmpty then "" else "\nagg " ++ ", ".intercalate items)

/-- The names of the select items, in the order of `pivotItems`. -/
def Case.names (c : Case) : List String :=
  let appendsName := c.aggs.items.length > 1 || c.aggs.items.any fun a => !a.name.isEmpty
  (combinations c.on).flatMap fun combination =>
    let values := "_".intercalate (combination.map fun x => text x.2)
    match c.aggs.items with
    | [] => [values]
    | items => items.map fun a =>
      let name := if a.name.isEmpty then a.unnamed else a.name
      if appendsName then s!"{values}_{name}" else values

/-- The select items: name and SQL. -/
def Case.columns (c : Case) : List (String × String) :=
  c.names.zip ((pivotItems c.pivot).map itemSql)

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
