/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the federated split, exported as JSON so that a Scala test can replay them
against the runner's `FederationPushdown`.

Tables (column ids in parentheses), with the active connector `left`:

- `l(a, b)` (0, 1) and `r(c, d)` (2, 3): the `Pushdown` fixture's left and right rows, qualified
  with the connectors `left` and `right`;
- `m(f)` (5): an unqualified table, so on the active connector `left`;
- `t(e)` (4): `values` in the query (the `Pushdown` fixture's third table);
- `n(h)` (7): a table of the engine;
- `s(g)` (6): a table of the source connector `slack`, read by the engine.

`joins` gives, for one conjunct over a join of `l` and `r`, the side it moves to (`side`) and the
rows of the query (`split_sound`: the same rows wherever it goes), under the `Pushdown` fixture's
ON conditions and conjuncts. Semi and anti joins output only `a` and `b`, so their cases take only
conjuncts over those. `plans` gives, for a whole statement, the plan after filter movement
(`pushed`), the root's label, the cut plan (`cut`), and its rows (`federate_sound`). Every
condition here is portable to every connector, as the v1 whitelist makes them; RIGHT and FULL joins
are not pushable, so they split parts of one connector.

`ships` gives, for a statement under small-side shipping (`Ship.lean`), the plan after filter
movement and shipping (`shipped`), its cut, and its rows (`federateShipping_sound`). Only the
connector `right` allows `shipRows`, only `left` has `acceptLocalRows`, and an input fits with at most `shipMaxRows` rows. `sizes`
lists the row count of every input the pass looked at, so that a replay can decide `fits` without
evaluating conditions.

`aggregations` gives, for an aggregation over a join of `l` and `r`, the input `eagerSide`
aggregates first and its partial grouping columns, the rows of the aggregation (`rows`), and the
rows of its eager plan (`eager`, `eager_left`/`eager_right` and `groups_left`/`groups_right`: the
same rows) when it pushes one. Rows are sorted by their text.
-/
import WvletFormal.Federation.Ship
import WvletFormal.Federation.Eager
import WvletFormal.Pushdown.Traces

namespace Wvlet.Federation.Traces

open Wvlet.Algebra
open Wvlet.Rewrite (Value)
open Wvlet.Pushdown.Traces (jstr jobj jarr colName condWv mkRow jvalue leftRows rightRows thirdRows ons
  conjuncts kindName)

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
private def h : Term := .col 7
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
def tt : Table := ⟨"t", .values, [4], thirdRows⟩
def tm : Table := ⟨"m", .unqualified, [5], [[v 1], [v 2], [.null]]⟩
def tsl : Table := ⟨"s", .source "slack", [6], [[v 1], [v 4]]⟩

def tn : Table := ⟨"n", .engineLocal, [7], [[v 1], [v 3]]⟩

def tables : List Table := [tl, tr, tm, tt, tsl, tn]

def leafName : Leaf → String
  | .connector _ => "connector"
  | .unqualified => "unqualified"
  | .source _ => "source"
  | .engineLocal => "engineLocal"
  | .values => "values"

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

/-- The name of a leaf's table in this fixture; every table has its own leaf. -/
def tableOf (leaf : Leaf) : String :=
  match tables.filter (fun t => t.leaf == leaf) with
  | [t] => t.name
  | _ => panic! "every table of the fixture needs its own leaf"

def jplan : Plan → String
  | .scan leaf _ => jobj [("scan", jstr (tableOf leaf))]
  | .filter ps c => jobj [("filter", jarr (ps.map fun p => jstr (condWv p))), ("input", jplan c)]
  | .join k _ _ on l r =>
    jobj [("join", jstr (kindName k)), ("on", jstr (condWv on)), ("left", jplan l),
      ("right", jplan r)]
  | .remote s f => jobj [("remote", jstr s), ("fragment", jplan f)]
  | .ship s c => jobj [("ship", jstr s), ("input", jplan c)]

def jlabel : Label → String
  | .site s => jstr s
  | .mixed => jstr "mixed"

/-- The fixture's sites: every condition is portable everywhere. -/
def sites : Sites := { active, portable := fun _ _ => true }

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

/-! ### Small-side shipping -/

def shipMaxRows : Nat := 3

def shipping : Shipping :=
  { shipRows := fun n => n == "right"
    acceptLocalRows := fun s => s == "left"
    fits := fun rows => rows.length ≤ shipMaxRows }

def shipPlans : List (String × Q) :=
  [ ("ships engine values into the part", .join .inner (.eq a e) (.tbl tl) (.tbl tt))
  , ("ships the null-supplying input of a LEFT join", .join .left (.eq a e) (.tbl tl) (.tbl tt))
  , ("keeps the preserved engine input of a LEFT join", .join .left (.eq e a) (.tbl tt) (.tbl tl))
  , ("ships the left input of an inner join", .join .inner (.eq e a) (.tbl tt) (.tbl tl))
  , ("keeps source rows without shipRows", .join .inner (.eq c g) (.tbl tr) (.tbl tsl))
  , ("keeps an input over the row limit", .join .inner (.eq a c) (.tbl tl) (.tbl tr))
  , ("ships a filtered input of a connector with shipRows",
      .filter [.lt d (int 400)] (.join .inner (.eq a c) (.tbl tl) (.tbl tr)))
  , ("ships an empty input", .filter [.eq e (int 7)] (.join .inner (.eq a e) (.tbl tl) (.tbl tt)))
  , ("ships below a join that stays on the engine",
      .join .inner (.eq a g) (.join .inner (.eq a e) (.tbl tl) (.tbl tt)) (.tbl tsl))
  , ("ships each small input of nested joins",
      .filter [.lt d (int 400)]
        (.join .inner (.eq a e) (.join .inner (.eq a c) (.tbl tl) (.tbl tr)) (.tbl tt)))
  , ("semi join ships its right input", .join .semi (.eq a e) (.tbl tl) (.tbl tt))
  , ("ships an engine table into a connector with acceptLocalRows",
      .join .inner (.eq a h) (.tbl tl) (.tbl tn))
  , ("keeps an engine table from a connector without acceptLocalRows",
      .join .inner (.eq c h) (.tbl tr) (.tbl tn))
  , ("ships values into a connector without acceptLocalRows",
      .join .inner (.eq c e) (.tbl tr) (.tbl tt))
  , ("keeps values joined with an engine table",
      .join .inner (.eq c e) (.tbl tr) (.join .inner (.eq e h) (.tbl tt) (.tbl tn)))
  ]

/-- The inputs of a plan's joins, including the inputs of shipments. -/
def inputs : Plan → List Plan
  | .scan .. => []
  | .filter _ c => inputs c
  | .join _ _ _ _ l r => l :: r :: inputs l ++ inputs r
  | .remote _ f => inputs f
  | .ship _ c => c :: inputs c

def jship (name : String) (q : Q) : String :=
  let t := q.plan
  let shipped := sites.ship shipping (pushdown t)
  jobj [ ("name", jstr name)
       , ("columns", jarr (q.cols.map fun i => jstr (colName i)))
       , ("plan", jplan t)
       , ("shipped", jplan shipped)
       , ("cut", jplan (sites.federateShipping shipping t))
       , ("sizes", jarr ((inputs shipped).map fun p =>
           jobj [("input", jplan p), ("rows", toString p.eval.length)]))
       , ("rows", jrows q.cols (sites.federateShipping shipping t).eval) ]

/-! ### Eager aggregation -/

open Wvlet.Federation.Eager

def optAdd : Option Int → Option Int → Option Int
  | none, b => b
  | some a, none => some a
  | some a, some b => some (a + b)

/-- SQL `sum`: NULLs are skipped, and a group of only NULLs sums to NULL. -/
def sumM : Monoid (Option Int) where
  one := none
  mul := optAdd
  assoc a b c := by cases a <;> cases b <;> cases c <;> simp [optAdd, Int.add_assoc]
  comm a b := by cases a <;> cases b <;> simp [optAdd, Int.add_comm]
  one_mul a := by cases a <;> rfl

def optMin (pick : Int → Int → Int) : Option Int → Option Int → Option Int
  | none, b => b
  | some a, none => some a
  | some a, some b => some (pick a b)

def minM : Monoid (Option Int) where
  one := none
  mul := optMin min
  assoc a b c := by cases a <;> cases b <;> cases c <;> simp [optMin] <;> omega
  comm a b := by cases a <;> cases b <;> simp [optMin] <;> omega
  one_mul a := by cases a <;> rfl

def maxM : Monoid (Option Int) where
  one := none
  mul := optMin max
  assoc a b c := by cases a <;> cases b <;> cases c <;> simp [optMin] <;> omega
  comm a b := by cases a <;> cases b <;> simp [optMin] <;> omega
  one_mul a := by cases a <;> rfl

/-- `count`: partial counts are summed. -/
def countM : Monoid Nat := ⟨0, (· + ·), Nat.add_assoc, Nat.add_comm, Nat.zero_add⟩

/-- `avg`: a sum and a count. -/
def avgM : Monoid (Option Int × Nat) where
  one := (none, 0)
  mul a b := (optAdd a.1 b.1, a.2 + b.2)
  assoc a b c := Prod.ext (sumM.assoc a.1 b.1 c.1) (Nat.add_assoc ..)
  comm a b := Prod.ext (sumM.comm a.1 b.1) (Nat.add_comm ..)
  one_mul a := Prod.ext (sumM.one_mul a.1) (Nat.zero_add _)

def intOf (v : Value) : Option Int :=
  match v with
  | .int n => some n
  | _ => none

def oneIfNotNull (v : Value) : Nat := if v = .null then 0 else 1

def jopt : Option Int → String
  | none => "null"
  | some n => toString n

/-- An aggregate of the fixture with its monoid, and how to print its value. -/
def aggOf : Fn → Option (Σ M : Type, Agg M × (M → String))
  | .sum c => some ⟨_, ⟨sumM, fun x => intOf (x c), [c], fun x y h => by rw [h c (by simp)]⟩, jopt⟩
  | .count c => some ⟨_, ⟨countM, fun x => oneIfNotNull (x c), [c], fun x y h => by rw [h c (by simp)]⟩,
      toString⟩
  | .countStar => some ⟨_, ⟨countM, fun _ => 1, [], fun _ _ _ => rfl⟩, toString⟩
  | .min c => some ⟨_, ⟨minM, fun x => intOf (x c), [c], fun x y h => by rw [h c (by simp)]⟩, jopt⟩
  | .max c => some ⟨_, ⟨maxM, fun x => intOf (x c), [c], fun x y h => by rw [h c (by simp)]⟩, jopt⟩
  | .avg c => some ⟨_, ⟨avgM, fun x => (intOf (x c), oneIfNotNull (x c)), [c],
      fun x y h => by rw [h c (by simp)]⟩,
      fun (s, n) => if n = 0 then "null" else jstr s!"{jopt s}/{n}"⟩
  | .countDistinct _ => none

def fnWv : Fn → String
  | .sum c => s!"{colName c}.sum"
  | .count c => s!"{colName c}.count"
  | .countStar => "_.count"
  | .min c => s!"{colName c}.min"
  | .max c => s!"{colName c}.max"
  | .avg c => s!"{colName c}.avg"
  | .countDistinct c => s!"{colName c}.count_distinct"

def inGroup (G : List Col) (g : List Value) (z : Row) : Bool := keyOf G z == g

/-- The value of an aggregate over the rows of a group. -/
def evalFn (fn : Fn) (rows : Rel) : String :=
  match fn, aggOf fn with
  | _, some ⟨_, agg, render⟩ => render (agg.monoid.prod (rows.map agg.value))
  | .countDistinct c, none =>
    toString ((rows.map (· c)).filter (· != .null)).eraseDups.length
  | _, none => "null"

def sortRows (rows : List String) : List String :=
  rows.mergeSort fun a b => decide (a < b) || a == b

/-- The rows of an aggregation: each group's key and aggregates. -/
def aggRows (G : List Col) (fns : List Fn) (rows : Rel) : List String :=
  let groups := if G = [] then [[]] else (rows.map (keyOf G)).eraseDups
  sortRows (groups.map fun g =>
    let grp := rows.filter (inGroup G g)
    jarr (g.map jvalue ++ fns.map fun fn => evalFn fn grp))

/-- The rows of the eager plan: the groups of its joined rows, and each aggregate folded over the
partial values of its group. -/
def eagerRows (s : Side) (L P G : List Col) (on : Cond) (fns : List Fn) (ls rs : Rel) :
    List String :=
  let joined : Rel := match s with
    | .left => (eagerLeft L on (fun _ => true)
        (partialAgg anyM (keyOf P) (fun _ => true) ls) rs).map Prod.fst
    | _ => (eagerRight L on (fun _ => true) ls
        (partialAgg anyM (keyOf P) (fun _ => true) rs)).map Prod.fst
  let groups := (joined.map (keyOf G)).eraseDups
  sortRows (groups.map fun g =>
    let grp := inGroup G g
    jarr (g.map jvalue ++ fns.map fun fn =>
      match aggOf fn with
      | some ⟨_, agg, render⟩ =>
        let vals := match s with
          | .left => (eagerLeft L on grp (partialAgg agg.monoid (keyOf P) agg.value ls) rs).map
              Prod.snd
          | _ => (eagerRight L on grp ls (partialAgg agg.monoid (keyOf P) agg.value rs)).map
              Prod.snd
        render (agg.monoid.prod vals)
      | none => "null"))

def aggregations : List (String × JoinKind × Cond × List Col × List Fn) :=
  [ ("aggregates of the left input by a right column", .inner, .eq a c, [3],
      [.sum 1, .count 1, .countStar, .min 1, .max 1, .avg 1])
  , ("group by the left join key", .inner, .eq a c, [0], [.sum 1, .countStar])
  , ("group by a left column", .inner, .eq a c, [1, 3], [.count 1, .max 1])
  , ("aggregates of the right input", .inner, .eq a c, [1], [.sum 3, .max 3, .avg 3])
  , ("a condition on an ungrouped column", .inner, .and (.eq a c) (.lt b d), [3], [.sum 1])
  , ("a condition on a grouped column", .inner, .and (.eq a c) (.lt b d), [1, 3], [.sum 1])
  , ("aggregates of both inputs", .inner, .eq a c, [0], [.sum 1, .sum 3])
  , ("count distinct", .inner, .eq a c, [3], [.countDistinct 1])
  , ("only count(*)", .inner, .eq a c, [3], [.countStar])
  , ("left join", .left, .eq a c, [3], [.sum 1])
  , ("no group by", .inner, .eq a c, [], [.sum 1])
  , ("no key of the aggregated input", .inner, .not (.isNull c), [3], [.sum 1])
  ]

def jaggregation (name : String) (k : JoinKind) (on : Cond) (G : List Col) (fns : List Fn) :
    String :=
  let L := tl.cols
  let R := tr.cols
  let decision := eagerSide k L R on G fns
  jobj [ ("name", jstr name)
       , ("kind", jstr (kindName k))
       , ("on", jstr (condWv on))
       , ("groupBy", jarr (G.map fun c => jstr (colName c)))
       , ("aggregates", jarr (fns.map fun fn => jstr (fnWv fn)))
       , ("side", jstr (match decision with
           | some (s, _) => sideName s
           | none => "none"))
       , ("keys", jarr ((decision.map (·.2)).getD [] |>.map fun c => jstr (colName c)))
       , ("rows", jarr (aggRows G fns ((join k L on tl.rel tr.rel))))
       , ("eager", match decision with
           | some (s, P) => jarr (eagerRows s L P G on fns tl.rel tr.rel)
           | none => "null") ]

def jtable (t : Table) : String :=
  let site := leafSite active t.leaf
  jobj [ ("name", jstr t.name)
       , ("leaf", jstr (leafName t.leaf))
       , ("connector", match t.leaf with
           | .connector name | .source name => jstr name
           | _ => "null")
       , ("site", jstr site)
       , ("columns", jarr (t.cols.map fun i => jstr (colName i)))
       , ("rows", jarr (t.rows.map fun r => jarr (r.map jvalue))) ]

def fixture : String :=
  jobj [ ("active", jstr active)
       , ("tables", "[\n  " ++ ",\n  ".intercalate (tables.map jtable) ++ "\n]")
       , ("joins", "[\n  " ++ ",\n  ".intercalate joinCases ++ "\n]")
       , ("plans", "[\n  " ++ ",\n  ".intercalate (plans.map fun (n, q) => jstatement n q) ++
           "\n]")
       , ("shipMaxRows", toString shipMaxRows)
       , ("shipRows", jarr [jstr "right"])
       , ("acceptLocalRows", jarr [jstr "left"])
       , ("ships", "[\n  " ++ ",\n  ".intercalate (shipPlans.map fun (n, q) => jship n q) ++
           "\n]")
       , ("aggregations", "[\n  " ++ ",\n  ".intercalate
           (aggregations.map fun (n, k, on, G, fns) => jaggregation n k on G fns) ++ "\n]") ] ++
    "\n"

end Wvlet.Federation.Traces
