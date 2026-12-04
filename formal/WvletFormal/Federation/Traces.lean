/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the federated split, exported as JSON so that a Scala test can replay them
against the runner's `FederationPushdown`.

Tables (column ids in parentheses), with the active connector `left`:

- `l(a, b)` (0, 1) and `r(c, d)` (2, 3): the `Pushdown` fixture's left and right rows, qualified
  with the connectors `left` and `right`;
- `m(f)` (5): an unqualified table, so on the active connector `left`;
- `t(e)` (4): `values` on the engine (the `Pushdown` fixture's third table);
- `s(g)` (6): a table of the source connector `slack`, read by the engine.

`joins` gives, for one conjunct over a join of `l` and `r`, the side it moves to (`side`) and the
rows of the query (`split_sound`: the same rows wherever it goes), under the `Pushdown` fixture's
ON conditions and conjuncts. Semi and anti joins output only `a` and `b`, so their cases take only
conjuncts over those. `plans` gives, for a whole statement, the plan after filter movement
(`pushed`), the root's label, the cut plan (`cut`), and its rows (`federate_sound`). Every
condition here is portable to every connector, as the v1 whitelist makes them; RIGHT and FULL joins
are not pushable, so they split parts of one connector.
-/
import WvletFormal.Federation.Cut
import WvletFormal.Pushdown.Traces

namespace Wvlet.Federation.Traces

open Wvlet.Algebra
open Wvlet.Rewrite (Value)
open Wvlet.Pushdown.Traces (mkRow jvalue leftRows rightRows thirdRows ons conjuncts kindName)

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

def colName : Col → String
  | 0 => "a"
  | 1 => "b"
  | 2 => "c"
  | 3 => "d"
  | 4 => "e"
  | 5 => "f"
  | _ => "g"

def termWv : Term → String
  | .col c => colName c
  | .lit v => jvalue v

/-- The condition in Wvlet syntax. -/
def condWv : Cond → String
  | .eq a b => s!"{termWv a} = {termWv b}"
  | .lt a b => s!"{termWv a} < {termWv b}"
  | .isNull a => s!"{termWv a} is null"
  | .not (.isNull a) => s!"{termWv a} is not null"
  | .inList a vs => s!"{termWv a} in ({", ".intercalate (vs.map jvalue)})"
  | .not p => s!"not ({condWv p})"
  | .and p q => s!"({condWv p}) and ({condWv q})"
  | .or p q => s!"({condWv p}) or ({condWv q})"

def sideName : Side → String
  | .left => "left"
  | .right => "right"
  | .above => "above"

private def int (n : Int) : Term := .lit (.int n)
private def a : Term := .col 0
private def b : Term := .col 1
private def c : Term := .col 2
private def d : Term := .col 3
private def e : Term := .col 4
private def f : Term := .col 5
private def g : Term := .col 6
private def v (n : Int) : Value := .int n

/-! ### Tables -/

def active : Site := "left"

/-- A table: its name, leaf, columns, and rows (values of its columns). -/
structure Table where
  name : String
  leaf : Leaf
  cols : List Col
  rows : List (List Value)

/-- The rows of a table as model rows: the values at the table's columns. -/
def Table.rel (t : Table) : Rel :=
  t.rows.map fun r => mkRow ((List.range (t.cols.head?.getD 0)).map (fun _ => .null) ++ r)

def tl : Table := ⟨"l", .connector "left", [0, 1], leftRows⟩
def tr : Table := ⟨"r", .connector "right", [2, 3], rightRows⟩
def tt : Table := ⟨"t", .engineLocal, [4], thirdRows⟩
def tm : Table := ⟨"m", .unqualified, [5], [[v 1], [v 2], [.null]]⟩
def tsl : Table := ⟨"s", .source "slack", [6], [[v 1], [v 4]]⟩

def tables : List Table := [tl, tr, tm, tt, tsl]

def leafName : Leaf → String
  | .connector _ => "connector"
  | .unqualified => "unqualified"
  | .source _ => "source"
  | .engineLocal => "engineLocal"

/-- A statement before planning: tables, filters, and joins. -/
inductive Q where
  | tbl (t : Table)
  | filter (ps : List Cond) (q : Q)
  | join (k : JoinKind) (on : Cond) (l r : Q)

def Q.cols : Q → List Col
  | .tbl t => t.cols
  | .filter _ q => q.cols
  | .join k _ l r => match k with
    | .semi | .anti => l.cols
    | _ => l.cols ++ r.cols

def Q.plan : Q → Plan
  | .tbl t => .scan t.leaf t.rel
  | .filter ps q => .filter ps q.plan
  | .join k on l r => .join k l.cols r.cols on l.plan r.plan

/-- The name of a leaf's table in this fixture. -/
def tableOf (leaf : Leaf) : String :=
  match tables.find? (fun t => t.leaf == leaf) with
  | some t => t.name
  | none => "?"

def jplan : Plan → String
  | .scan leaf _ => jobj [("scan", jstr (tableOf leaf))]
  | .filter ps c => jobj [("filter", jarr (ps.map fun p => jstr (condWv p))), ("input", jplan c)]
  | .join k _ _ on l r =>
    jobj [("join", jstr (kindName k)), ("on", jstr (condWv on)), ("left", jplan l),
      ("right", jplan r)]
  | .remote s f => jobj [("remote", jstr s), ("fragment", jplan f)]

def jlabel : Label → String
  | .site s => jstr s
  | .mixed => jstr "mixed"

/-- The fixture's sites: every condition is portable everywhere. -/
def sites : Sites := ⟨active, fun _ _ => true⟩

def jrows (cols : List Col) (rows : Rel) : String :=
  jarr (rows.map fun x => jarr (cols.map fun i => jvalue (x i)))

/-! ### One conjunct over a join -/

def joinKinds : List JoinKind := [.inner, .left, .semi, .anti]

def jjoin (k : JoinKind) (on p : Cond) : String :=
  let L := tl.cols
  let R := tr.cols
  let out := match k with
    | .semi | .anti => L
    | _ => L ++ R
  let ps := [p]
  let rows := filters (toSide k L R .above ps)
    (join k L on (filters (toSide k L R .left ps) tl.rel) (filters (toSide k L R .right ps) tr.rel))
  jobj [ ("kind", jstr (kindName k))
       , ("on", jstr (condWv on))
       , ("where", jstr (condWv p))
       , ("side", jstr (sideName (side k L R p)))
       , ("trueConstant", if p.reads.isEmpty && p.holds Row.null then "true" else "false")
       , ("rows", jrows out rows) ]

def joinCases : List String :=
  joinKinds.flatMap fun k => ons.flatMap fun on =>
    (conjuncts.filter fun p => match k with
      | .semi | .anti => Wvlet.Pushdown.readsOnly p tl.cols
      | _ => true).map fun p => jjoin k on p

/-! ### Whole statements -/

def plans : List (String × Q) :=
  [ ("one connector", .filter [.eq a (int 1)] (.tbl tl))
  , ("unqualified table on the active connector",
      .filter [.eq b (int 10)] (.join .inner (.eq a f) (.tbl tl) (.tbl tm)))
  , ("inner join across connectors",
      .filter [.not (.isNull b), .lt d (int 400), .or (.eq a (int 1)) (.isNull c)]
        (.join .inner (.eq a c) (.tbl tl) (.tbl tr)))
  , ("left join keeps conjuncts on the null-supplying side above",
      .filter [.lt (int 1) a, .isNull c, .or (.lt b d) (.isNull d)]
        (.join .left (.eq a c) (.tbl tl) (.tbl tr)))
  , ("semi join", .filter [.eq b (int 10)] (.join .semi (.eq a c) (.tbl tl) (.tbl tr)))
  , ("anti join", .filter [.not (.isNull b)] (.join .anti (.eq a c) (.tbl tl) (.tbl tr)))
  , ("nested joins",
      .filter [.eq b (int 10), .not (.isNull f), .eq d (int 100)]
        (.join .inner (.eq a c) (.join .inner (.eq a f) (.tbl tl) (.tbl tm)) (.tbl tr)))
  , ("stacked filters",
      .filter [.eq d (int 100)]
        (.filter [.lt a (int 3)] (.join .inner (.eq a c) (.tbl tl) (.tbl tr))))
  , ("full join splits one connector",
      .filter [.eq a (int 1)] (.join .full (.eq a f) (.tbl tl) (.tbl tm)))
  , ("right join", .filter [.eq d (int 100)] (.join .right (.eq a c) (.tbl tl) (.tbl tr)))
  , ("engine values", .filter [.eq e (int 1), .eq a (int 1)]
      (.join .inner (.eq a e) (.tbl tl) (.tbl tt)))
  , ("source connector", .join .inner (.eq c g) (.tbl tr) (.tbl tsl))
  ]

def jstatement (name : String) (q : Q) : String :=
  let t := q.plan
  let pushed := pushdown t
  jobj [ ("name", jstr name)
       , ("columns", jarr (q.cols.map fun i => jstr (colName i)))
       , ("plan", jplan t)
       , ("pushed", jplan pushed)
       , ("label", jlabel (sites.label pushed))
       , ("cut", jplan (sites.federate t))
       , ("rows", jrows q.cols (sites.federate t).eval) ]

def jtable (t : Table) : String :=
  let site := leafSite active t.leaf
  jobj [ ("name", jstr t.name)
       , ("leaf", jstr (leafName t.leaf))
       , ("site", jstr site)
       , ("columns", jarr (t.cols.map fun i => jstr (colName i)))
       , ("rows", jarr (t.rows.map fun r => jarr (r.map jvalue))) ]

def fixture : String :=
  jobj [ ("active", jstr active)
       , ("tables", "[\n  " ++ ",\n  ".intercalate (tables.map jtable) ++ "\n]")
       , ("joins", "[\n  " ++ ",\n  ".intercalate joinCases ++ "\n]")
       , ("plans", "[\n  " ++ ",\n  ".intercalate (plans.map fun (n, q) => jstatement n q) ++
           "\n]") ] ++ "\n"

end Wvlet.Federation.Traces
