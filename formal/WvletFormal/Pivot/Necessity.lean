/-
Licensed under the Apache License, Version 2.0.

What the rewrite needs: small inputs `t(id, s, k)` where a simpler form returns other rows than the
pivot. Two of them are bugs this model found: the FILTER clause of an inlined function
(`mask_counts_other_rows`, in `TrinoRewritePivot`), and a NULL among the listed values
(`equality_misses_null`, in the Wvlet engine's `Planner.pivot`).
-/
import WvletFormal.Pivot.Rule

namespace Wvlet.Pivot.Necessity

open Wvlet.Rewrite (Value Tri)
open Wvlet.Algebra

private def id : Col := 0
private def s : Col := 1
private def k : Col := 2

private def row (i : Int) (v : Value) (n : Value) : Row :=
  fun c => if c = id then .int i else if c = s then v else if c = k then n else .null

/-- `pivot on s in (<vs>) group by id`. -/
private def counts (vs : List Value) : Pivot := ⟨[id, s, k], [⟨s, vs⟩], [fun r => r id], []⟩

private def isA : Cond := .eq (.col s) (.lit (.str "a"))

/-- Keeping only the listed values with a WHERE loses the groups that have none of them: the
condition belongs in each aggregate. -/
theorem where_drops_groups :
    pivot (counts [.str "a"]) [row 1 (.str "a") .null, row 2 (.str "c") .null] =
        [[.int 1, .int 1], [.int 2, .int 0]] ∧
      rewrite (counts [.str "a"]) (filter isA [row 1 (.str "a") .null, row 2 (.str "c") .null]) =
        [[.int 1, .int 1]] := by
  decide

/-- `s = null` as SQL reads it is never TRUE, so the column of a listed NULL would count no row.
The rule relies on Wvlet's `s = null`, which is `s is null` (`eqLit`). -/
theorem equality_misses_null :
    pivot (counts [.null]) [row 1 .null .null] = [[.int 1, .int 1]] ∧
      filter (.eq (.col s) (.lit .null)) [row 1 .null .null] = [] := by
  constructor
  · decide
  · rfl

/-- `count(*) filter (where k is null)` with its column masked, `if(s = 'a', k, null) is null`,
counts the rows of the other values too: they read NULL. Its FILTER must become
`(k is null) and s = 'a'`. -/
theorem mask_counts_other_rows :
    let rs : Rel := [row 1 (.str "a") (.int 5), row 1 (.str "b") (.int 6)]
    (rs.countP fun r => Fusion.mask isA k r = .null) = 1 ∧
      (filter (.and (.isNull (.col k)) isA) rs).length = 0 := by
  decide

end Wvlet.Pivot.Necessity
