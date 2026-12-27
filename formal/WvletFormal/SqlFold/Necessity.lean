/-
Licensed under the Apache License, Version 2.0.

Which refusals of `accepts` are necessary. Each theorem below takes a block holding one later
clause, shows that `accepts` refuses the earlier operator, and gives rows where merging it anyway
would change the result. Rows are natural numbers.

Refusals without a counterexample here are not about rows. Each one keeps the SQL well formed:
- One clause per slot: `limit | limit`, `offset | offset`, `order by | order by`,
  `group by | group by`, two projections, an aggregation under a projection.
- SQL validity: ORDER BY under GROUP BY or SELECT DISTINCT may name a column the block no longer
  outputs.
- HAVING only comes right before its GROUP BY, so it is refused exactly when that GROUP BY would
  be, and refusals that look at a pending HAVING are never reached with another operator.
-/
import WvletFormal.SqlFold.Model

namespace Wvlet.SqlFold.Necessity

open Wvlet.SqlFold

/-- `accepts` refuses `op` under `b`, and merging it would change the rows of `xs`. -/
abbrev Necessary (b : Block Nat) (op : Op Nat) (xs : List Nat) : Prop :=
  accepts b.shape op.kind = false ∧ (b.add op).eval xs ≠ b.eval (op.step xs)

def atLeastOne : Nat → Bool := fun r => decide (1 ≤ r)
/-- An aggregation that counts its input rows. -/
def countRows : List Nat → List Nat := fun l => [l.length]
/-- An aggregation whose result depends on row order. -/
def firstRow : List Nat → List Nat := fun l => l.take 1

/-! ### LIMIT must not cross a later clause in an earlier slot -/

/-- `limit 1 | where r ≥ 1` keeps no row of `[0, 1]`; WHERE before LIMIT keeps `[1]`. -/
theorem limit_where : Necessary { wh := [(atLeastOne, true)] } (.limit 1) [0, 1] := by decide
theorem limit_group : Necessary { grp := some countRows } (.limit 1) [0, 1] := by decide
theorem limit_having : Necessary { hav := [atLeastOne] } (.limit 1) [0, 1] := by decide
theorem limit_distinct : Necessary { dist := true } (.limit 2) [0, 0, 1] := by decide
theorem limit_orderBy : Necessary { ord := some id } (.limit 1) [1, 0] := by decide
/-- `limit 1 | offset 1` is empty, while SQL `LIMIT 1 OFFSET 1` skips first. -/
theorem limit_offset : Necessary { off := some 1 } (.limit 1) [0, 1, 2] := by decide

/-! ### OFFSET likewise; a later LIMIT is fine since SQL applies OFFSET first -/

theorem offset_where : Necessary { wh := [(atLeastOne, true)] } (.offset 1) [0, 1] := by decide
theorem offset_group : Necessary { grp := some countRows } (.offset 1) [0, 1] := by decide
theorem offset_having : Necessary { hav := [atLeastOne] } (.offset 1) [0, 1] := by decide
theorem offset_distinct : Necessary { dist := true } (.offset 1) [0, 0, 1] := by decide
theorem offset_orderBy : Necessary { ord := some id } (.offset 1) [1, 0] := by decide

/-! ### ORDER BY -/

theorem sort_group : Necessary { grp := some firstRow } (.sort id true) [1, 0] := by decide
/-- A key that the later projection overwrites (`order by b | select a as b`). -/
theorem sort_unsafeSelect :
    Necessary { sel := some (fun r => 1 - r) } (.sort id false) [0, 1] := by decide

/-! ### Projections must not cross a later filter they rename, nor a later grouping -/

/-- `select a as b | where b ≥ 1`: WHERE would read the input column. -/
theorem project_unsafeWhere :
    Necessary { wh := [(atLeastOne, false)] } (.project (· + 1)) [0] := by decide
theorem project_group : Necessary { grp := some countRows } (.project (· + 1)) [5] := by
  decide
theorem project_having : Necessary { hav := [atLeastOne] } (.project (· + 1)) [0] := by decide

theorem distinct_unsafeWhere :
    Necessary { wh := [(atLeastOne, false)] } (.distinct (· + 1)) [0] := by decide
theorem distinct_group : Necessary { grp := some countRows } (.distinct (· + 1)) [5] := by
  decide

/-! ### Duplicate elimination -/

/-- `dedup | select a`: the later projection must not become `select distinct a`. -/
theorem dedup_select : Necessary { sel := some (fun _ => 0) } .dedup [0, 1] := by decide
theorem dedup_group : Necessary { grp := some countRows } .dedup [0, 0] := by decide

/-! ### Grouping and aggregation must not cross a later filter (it becomes HAVING or nests) -/

theorem group_where : Necessary { wh := [(atLeastOne, true)] } (.group countRows) [0] := by
  decide
theorem agg_where : Necessary { wh := [(atLeastOne, true)] } (.agg countRows) [0] := by decide

/-! ### Window functions read every row that reaches them -/

/-- A window that outputs the number of rows, e.g. `count(*) over ()`. -/
def rowCount : List Nat → List Nat := fun l => l.map fun _ => l.length
/-- A sort key with a window: reverses the rows when there is more than one. -/
def reverseMany : List Nat → List Nat := fun l => if l.length ≤ 2 then l else l.reverse

/-- `select count(*) over () as c | where r ≥ 1`, whatever column the filter reads. -/
theorem window_where : Necessary { wh := [(atLeastOne, true)] } (.window rowCount false)
    [0, 1] := by decide
theorem window_group : Necessary { grp := some countRows } (.window List.tail true)
    [0, 1] := by decide
theorem distinctWindow_where :
    Necessary { wh := [(atLeastOne, true)] } (.distinctWindow rowCount false) [0, 1] := by decide
/-- `limit 1 | select count(*) over ()` outputs 1. -/
theorem limit_window : Necessary { win := some rowCount } (.limit 1) [0, 1] := by decide
theorem offset_window : Necessary { win := some rowCount } (.offset 1) [0, 1] := by decide
/-- `order by r | select row_number() over ()`: the window depends on the rows' order. -/
theorem sort_unsafeWindow :
    Necessary { win := some fun l => l.mapIdx fun i r => r + 2 * i } (.sort id false) [1, 0] := by
  decide
theorem sortWindow_where :
    Necessary { wh := [(atLeastOne, true)] } (.sortWindow reverseMany true) [0, 1, 2] := by decide
/-- `dedup | order by <window>`: SQL computes the window before DISTINCT. -/
theorem dedup_inputOrder :
    Necessary { ordIn := some (reverseMany, true) } .dedup [0, 0, 1] := by decide
theorem distinct_inputOrder :
    Necessary { ordIn := some (reverseMany, true) } (.distinct id) [0, 0, 1] := by decide
theorem distinctWindow_inputOrder :
    Necessary { ordIn := some (reverseMany, true) } (.distinctWindow id true) [0, 0, 1] := by decide
/-- `select 10 - a as a | order by a + 0`: SQL would sort by the input's `a`. -/
theorem project_unsafeSortExpr :
    Necessary (({} : Block Nat).add (.sortExpr id false)) (.project fun r => 10 - r) [0, 1] := by
  decide
/-- `select distinct` likewise, also when the block holds nothing else. -/
theorem distinct_sortExpr :
    Necessary (({} : Block Nat).add (.sortExpr id false)) (.distinct fun r => 10 - r) [0, 1] := by
  decide
/-- `select 10 - a as a | order by <window over a>`: SQL would compute the window over the
input's `a`, so the rows come out in the opposite order. -/
theorem project_unsafeInputOrder :
    Necessary { ordIn := some (sortBy id, false) } (.project fun r => 10 - r) [0, 1] := by
  decide

end Wvlet.SqlFold.Necessity
