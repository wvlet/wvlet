/-
Licensed under the Apache License, Version 2.0.

A model of how `SqlGenerator` folds a pipeline of relational operators into SQL SELECT blocks.

Rows are an abstract type `R`; predicates, projections, sort keys, and aggregations are opaque
functions. A pipeline runs its operators one after another over a list of rows. A SELECT block
evaluates its clauses in SQL order: WHERE, GROUP BY (with its aggregation), HAVING, SELECT,
DISTINCT, ORDER BY, OFFSET, LIMIT. ORDER BY sees the projected row, as SQL resolves output names
first.

`fold` mirrors `SqlGenerator.relation`: it walks the pipeline from the last operator to the first,
merges an operator into the current block when `accepts` allows it, and otherwise opens a nested
block that becomes the current block's FROM source. The decision reads only the block's `Shape`
(which clauses it holds) and the operator's `Kind`, which is what the Scala code can observe.

A select list or a sort key with window functions is an opaque function of the whole list of rows:
it computes each row's value from the rows that reach it, so only operators that leave those rows
alone commute with it.

Alias scope is the one property the decision cannot see in the functions themselves: a filter or
sort key may name a column that a projection computes or renames. The `safe` flag on a filter or
sort says it names no such column of the projection it would cross; the generator derives it
from column names. `Scoped` states that every flag the fold relies on is truthful.
-/

namespace Wvlet.SqlFold

/-- Keep the first occurrence of each row; `seen` holds the rows already emitted. -/
def dedupFrom {R : Type} [DecidableEq R] (seen : List R) : List R → List R
  | [] => []
  | x :: xs => if x ∈ seen then dedupFrom seen xs else x :: dedupFrom (x :: seen) xs

/-- Duplicate elimination (`dedup`, `select distinct`), keeping first occurrences. -/
def dedup {R : Type} [DecidableEq R] (xs : List R) : List R := dedupFrom [] xs

/-- Insert into a list sorted by `k`, before the first row whose key is not smaller. -/
def insertBy {R : Type} (k : R → Nat) (x : R) : List R → List R
  | [] => [x]
  | y :: ys => if k x ≤ k y then x :: y :: ys else y :: insertBy k x ys

/-- Sort by a key (insertion sort). -/
def sortBy {R : Type} (k : R → Nat) : List R → List R
  | [] => []
  | x :: xs => insertBy k x (sortBy k xs)

/-- A pipeline operator. -/
inductive Op (R : Type) where
  /-- `where p`; `safe`: `p` names no column the nearest earlier projection computes or renames. -/
  | filter (p : R → Bool) (safe : Bool)
  /-- A filter directly over a bare `group by` (rendered as HAVING). -/
  | having (p : R → Bool)
  /-- `select` and the other column-level operators. -/
  | project (f : R → R)
  /-- `select distinct`. -/
  | distinct (f : R → R)
  /-- `dedup`: duplicate elimination over whole rows. -/
  | dedup
  /-- A bare `group by` without its own select list. -/
  | group (g : List R → List R)
  /-- An aggregation together with its select list: `group by … agg`, a global `agg`, `count`. -/
  | agg (g : List R → List R)
  /-- `order by`; `safe`: the key names no column the nearest later projection computes or
  renames. -/
  | sort (k : R → Nat) (safe : Bool)
  /-- `order by` an expression over the columns, such as `k + 1`: SQL reads a bare name in ORDER BY
  from the output of the select list, but the names inside an expression from its input. `safe`: as
  for `sortWindow`. -/
  | sortExpr (k : R → Nat) (safe : Bool)
  /-- `select` with window functions: each row's values depend on all the rows. `partitioned`: the
  filters of the block read only columns that every window partitions by, so they keep or drop
  whole partitions. -/
  | window (w : List R → List R) (partitioned : Bool)
  /-- `select distinct` with window functions. -/
  | distinctWindow (w : List R → List R) (partitioned : Bool)
  /-- `order by` a key with window functions, which reorders the rows by values computed from all
  of them; `safe`: the key names no column the nearest later projection computes or renames, nor
  one the projection before it computes, which SQL would read from that projection's input. -/
  | sortWindow (o : List R → List R) (safe : Bool)
  | limit (n : Nat)
  | offset (n : Nat)

/-- What the folding decision observes of an operator. -/
inductive Kind where
  | filter (safe : Bool)
  | having
  | project
  | distinct
  | dedup
  | group
  | agg
  | sort (safe : Bool)
  | sortExpr (safe : Bool)
  | window (partitioned : Bool)
  | distinctWindow (partitioned : Bool)
  | sortWindow (safe : Bool)
  | limit
  | offset
  deriving DecidableEq, Repr

def Op.kind {R : Type} : Op R → Kind
  | .filter _ s => .filter s
  | .having _ => .having
  | .project _ => .project
  | .distinct _ => .distinct
  | .dedup => .dedup
  | .group _ => .group
  | .agg _ => .agg
  | .sort _ s => .sort s
  | .sortExpr _ s => .sortExpr s
  | .window _ p => .window p
  | .distinctWindow _ p => .distinctWindow p
  | .sortWindow _ s => .sortWindow s
  | .limit _ => .limit
  | .offset _ => .offset

/-- Run one operator. -/
def Op.step {R : Type} [DecidableEq R] : Op R → List R → List R
  | .filter p _, xs => xs.filter p
  | .having p, xs => xs.filter p
  | .project f, xs => xs.map f
  | .distinct f, xs => SqlFold.dedup (xs.map f)
  | .dedup, xs => SqlFold.dedup xs
  | .group g, xs => g xs
  | .agg g, xs => g xs
  | .sort k _, xs => sortBy k xs
  | .sortExpr k _, xs => sortBy k xs
  | .window w _, xs => w xs
  | .distinctWindow w _, xs => SqlFold.dedup (w xs)
  | .sortWindow o _, xs => o xs
  | .limit n, xs => xs.take n
  | .offset n, xs => xs.drop n

/-- Run a pipeline, first operator first. -/
def run {R : Type} [DecidableEq R] (ops : List (Op R)) (xs : List R) : List R :=
  ops.foldl (fun acc op => op.step acc) xs

/-- The clauses of one SELECT block. -/
structure Block (R : Type) where
  /-- WHERE conjuncts with their scope flags. -/
  wh : List ((R → Bool) × Bool) := []
  grp : Option (List R → List R) := none
  /-- The grouping carries its own select list (`agg`), so the SELECT slot is taken. -/
  aggSel : Bool := false
  hav : List (R → Bool) := []
  sel : Option (R → R) := none
  dist : Bool := false
  ord : Option (R → Nat) := none
  off : Option Nat := none
  lim : Option Nat := none
  /-- A select list with window functions. -/
  win : Option (List R → List R) := none
  /-- An ORDER BY whose keys are expressions or have window functions, and its `safe` flag. SQL
  computes them over the rows before SELECT, so their names read the input of the select list. -/
  ordIn : Option ((List R → List R) × Bool) := none

/-- Which clauses a block holds, as `SQLBlock` exposes them. -/
structure Shape where
  where_ : Bool := false
  /-- Every WHERE conjunct is scope-safe. -/
  whereSafe : Bool := true
  group : Bool := false
  having : Bool := false
  select : Bool := false
  distinct : Bool := false
  orderBy : Bool := false
  offset : Bool := false
  limit : Bool := false
  /-- The select list has window functions. -/
  window : Bool := false
  /-- SQL reads a sort key from the input of the select list: an expression, or a window. -/
  inputOrder : Bool := false
  /-- Those sort keys name no column that a projection joining the block computes. -/
  inputOrderSafe : Bool := true
  deriving DecidableEq, Repr

def allWhere {R : Type} : List ((R → Bool) × Bool) → R → Bool
  | [], _ => true
  | q :: qs, r => q.1 r && allWhere qs r

def allSafe {R : Type} : List ((R → Bool) × Bool) → Bool
  | [] => true
  | q :: qs => q.2 && allSafe qs

def allHaving {R : Type} : List (R → Bool) → R → Bool
  | [], _ => true
  | p :: ps, r => p r && allHaving ps r

def Block.shape {R : Type} (b : Block R) : Shape where
  where_ := !b.wh.isEmpty
  whereSafe := allSafe b.wh
  group := b.grp.isSome
  having := !b.hav.isEmpty
  select := b.sel.isSome || b.aggSel || b.win.isSome
  distinct := b.dist
  orderBy := b.ord.isSome || b.ordIn.isSome
  offset := b.off.isSome
  limit := b.lim.isSome
  window := b.win.isSome
  inputOrder := b.ordIn.isSome
  inputOrderSafe := match b.ordIn with
    | some (_, safe) => safe
    | none => true

/-- The clauses after SELECT: DISTINCT, ORDER BY, OFFSET, LIMIT. -/
def Block.finish {R : Type} [DecidableEq R] (b : Block R) (zs : List R) : List R :=
  let z1 := if b.dist then dedup zs else zs
  let z2 := match b.ord with
    | none => z1
    | some k => sortBy k z1
  let z3 := match b.off with
    | none => z2
    | some n => z2.drop n
  match b.lim with
  | none => z3
  | some n => z3.take n

/-- The clauses up to SELECT: WHERE, GROUP BY, HAVING, SELECT. The window functions of the sort
keys reorder the rows before SELECT computes its columns, as SQL reads their names there. -/
def Block.select {R : Type} (b : Block R) (xs : List R) : List R :=
  let x1 := xs.filter (allWhere b.wh)
  let x2 := match b.grp with
    | none => x1
    | some g => g x1
  let x3 := x2.filter (allHaving b.hav)
  let x4 := match b.win with
    | none => x3
    | some w => w x3
  let x5 := match b.ordIn with
    | none => x4
    | some (o, _) => o x4
  match b.sel with
  | none => x5
  | some f => x5.map f

/-- Evaluate one SELECT block over its FROM source. -/
def Block.eval {R : Type} [DecidableEq R] (b : Block R) (xs : List R) : List R :=
  b.finish (b.select xs)

/-- Evaluate nested blocks, outermost first; the last block reads the source. -/
def evalBlocks {R : Type} [DecidableEq R] (bs : List (Block R)) (xs : List R) : List R :=
  bs.foldr (fun b acc => b.eval acc) xs

/-- Put an operator's clause into a block. -/
def Block.add {R : Type} (b : Block R) : Op R → Block R
  | .filter p s => { b with wh := (p, s) :: b.wh }
  | .having p => { b with hav := p :: b.hav }
  | .project f => { b with sel := some f }
  | .distinct f => { b with sel := some f, dist := true }
  | .dedup => { b with dist := true }
  | .group g => { b with grp := some g }
  | .agg g => { b with grp := some g, aggSel := true }
  | .sort k _ => { b with ord := some k }
  | .sortExpr k s => { b with ordIn := some (sortBy k, s) }
  | .window w _ => { b with win := some w }
  | .distinctWindow w _ => { b with win := some w, dist := true }
  | .sortWindow o s => { b with ordIn := some (o, s) }
  | .limit n => { b with lim := some n }
  | .offset n => { b with off := some n }

def Shape.add (s : Shape) : Kind → Shape
  | .filter safe => { s with where_ := true, whereSafe := safe && s.whereSafe }
  | .having => { s with having := true }
  | .project => { s with select := true }
  | .distinct => { s with select := true, distinct := true }
  | .dedup => { s with distinct := true }
  | .group => { s with group := true }
  | .agg => { s with group := true, select := true }
  | .sort _ => { s with orderBy := true }
  | .sortExpr safe => { s with orderBy := true, inputOrder := true, inputOrderSafe := safe }
  | .window _ => { s with select := true, window := true }
  | .distinctWindow _ => { s with select := true, window := true, distinct := true }
  | .sortWindow safe => { s with orderBy := true, inputOrder := true, inputOrderSafe := safe }
  | .limit => { s with limit := true }
  | .offset => { s with offset := true }

/--
May an operator join a block whose clauses all come from operators applied after it?

It may when none of those later clauses sits in an earlier SQL slot, unless the two commute:
filters commute with projections of scope-safe predicates, with sorting, and with duplicate
elimination; LIMIT and OFFSET commute with a projection; OFFSET runs before LIMIT in SQL. Window
functions read every row that reaches them, so filters, LIMIT, and OFFSET don't commute with a
select list that has them (except filters on their partition columns), nor do filters and
duplicate elimination with such a sort key. SQL reads the names of such a key, and of any other
expression in ORDER BY, from the input of the select list, so neither a projection nor a grouping
that computes one of them can join. The rows of `group` and `agg` don't show that: their select list
and their grouping are one function here, so the refusal is stricter than soundness needs. `having`
refuses with the `group` below it, which must join the same block.
-/
def accepts (s : Shape) : Kind → Bool
  | .filter _ => true
  | .having => !s.where_ && !s.group && (!s.inputOrder || s.inputOrderSafe)
  | .group => !s.where_ && !s.group && (!s.inputOrder || s.inputOrderSafe)
  | .agg => !s.where_ && !s.group && !s.select && (!s.inputOrder || s.inputOrderSafe)
  | .project =>
    !s.select && !s.group && !s.having && (!s.where_ || s.whereSafe) &&
      (!s.inputOrder || s.inputOrderSafe)
  | .distinct =>
    !s.select && !s.distinct && !s.group && !s.having && !s.inputOrder &&
      (!s.where_ || s.whereSafe)
  | .dedup => !s.select && !s.distinct && !s.group && !s.having && !s.inputOrder
  | .window partitioned =>
    !s.select && !s.group && !s.having && (!s.where_ || (s.whereSafe && partitioned)) &&
      (!s.inputOrder || s.inputOrderSafe)
  | .distinctWindow partitioned =>
    !s.select && !s.distinct && !s.group && !s.having && !s.inputOrder &&
      (!s.where_ || (s.whereSafe && partitioned))
  | .sortWindow safe =>
    !s.orderBy && !s.group && !s.distinct && !s.having && !s.where_ && (!s.select || safe)
  | .sort safe | .sortExpr safe => !s.orderBy && !s.group && !s.distinct && (!s.select || safe)
  | .limit =>
    !s.where_ && !s.group && !s.having && !s.distinct && !s.orderBy && !s.offset && !s.limit &&
      !s.window
  | .offset =>
    !s.where_ && !s.group && !s.having && !s.distinct && !s.orderBy && !s.offset && !s.window

/--
Fold operators, given last operator first, into nested blocks, outermost first. A refused
operator opens a fresh block, which becomes the FROM source of the current one.
-/
def fold {R : Type} (b : Block R) : List (Op R) → List (Block R)
  | [] => [b]
  | op :: rest =>
    if accepts b.shape op.kind then fold (b.add op) rest
    else b :: fold (({} : Block R).add op) rest

/-- The same fold over shapes and kinds, which the conformance traces export. -/
def foldShapes (s : Shape) : List Kind → List Shape
  | [] => [s]
  | k :: rest =>
    if accepts s k then foldShapes (s.add k) rest
    else s :: foldShapes (({} : Shape).add k) rest

/-- The scope flags a merge relies on are truthful. -/
def Block.scopeOk {R : Type} (b : Block R) : Op R → Prop
  | .project f =>
    (∀ q ∈ b.wh, q.2 = true → ∀ r, q.1 (f r) = q.1 r) ∧
      (∀ o, b.ordIn = some (o, true) → ∀ l, o (l.map f) = (o l).map f)
  | .distinct f =>
    ∀ q ∈ b.wh, q.2 = true → ∀ r, q.1 (f r) = q.1 r
  | .window w true | .distinctWindow w true =>
    ∀ q ∈ b.wh, q.2 = true → ∀ l, (w l).filter q.1 = w (l.filter q.1)
  | .sort k true =>
    (∀ f, b.sel = some f → ∀ r, k (f r) = k r) ∧
      (∀ w, b.win = some w → ∀ l, sortBy k (w l) = w (sortBy k l))
  | .sortExpr k true => ∀ w, b.win = some w → ∀ l, sortBy k (w l) = w (sortBy k l)
  | .sortWindow o true =>
    (∀ f, b.sel = some f → ∀ l, o (l.map f) = (o l).map f) ∧
      (∀ w, b.win = some w → ∀ l, o (w l) = w (o l))
  | _ => True

/-- Every merge that `fold` makes relies only on truthful scope flags. -/
def Scoped {R : Type} : Block R → List (Op R) → Prop
  | _, [] => True
  | b, op :: rest =>
    if accepts b.shape op.kind then b.scopeOk op ∧ Scoped (b.add op) rest
    else Scoped (({} : Block R).add op) rest

end Wvlet.SqlFold
