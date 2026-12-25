/-
Licensed under the Apache License, Version 2.0.

Aggregate fusion (the engine's `FuseAggregates`, `fuse_aggregates`, and the masks of
`wvlet model extract`): aggregates of the same rows under different filters `W i` are computed in
one pass over the rows of a wider filter `U` (the `or` of the `W i`), each aggregate reading its
argument through a mask that is NULL outside its own filter:

  `f(x) over (where W)`  ⇒  `f(if W then x else null) over (where U)`, when W implies U

`if W then x else null` gives x only where W is TRUE, so a row where W is FALSE or unknown reads
NULL, as the original filter dropped it. An aggregate that skips NULLs (`SkipsNull`: count, sum,
min, max, avg, and their distinct forms, which read only the non-NULL values) therefore sees the
same values (`masked_eq`). `count(*)` counts rows, not values: it becomes `count_if(W)`
(`countStar_eq`), and `count_if(c)` becomes `count_if(c and W)` (`countIf_eq`). An aggregate
that keeps NULLs, such as `array_agg`, would see the masked-out rows as NULLs (`arrayAgg_differs`),
so the `if` form refuses it. The engine reads the rows through a FILTER clause instead,
`f(args) filter (where W)` over the rows of U, which are the rows of W in the same order
(`filterRows_eq`): any aggregate keeps its value, of any arguments (`filterClause_rows`), and a
call's own FILTER `c` becomes `c and W` (`filterClause_and`).

A global aggregation (no grouping, no HAVING) returns exactly one row, so a cross join of such
rows is one row too (`cross_one_row`): fusing the inputs of a cross join into one aggregation keeps
the row count.

The engine also checks that the fused inputs read the same tables with the same join conditions,
which the masks don't need: they are a cost condition, not a correctness one.
-/
import WvletFormal.Algebra.Bag

namespace Wvlet.Fusion

open Wvlet.Rewrite (Value Tri)
open Wvlet.Algebra

/-- The non-NULL values of a list. -/
def nonNull (vs : List Value) : List Value := vs.filter fun v => v != .null

/-- An aggregate over a column's values that reads only the non-NULL ones. -/
def SkipsNull {α : Type} (f : List Value → α) : Prop := ∀ vs, f vs = f (nonNull vs)

/-- The mask of `x` by `W`: `if W then x else null`. -/
def mask (w : Cond) (x : Col) (r : Row) : Value := if w.holds r then r x else .null

/-- `W` implies `U` on every row. -/
def Implies (w u : Cond) : Prop := ∀ r, w.holds r = true → u.holds r = true

theorem nonNull_masked (w u : Cond) (x : Col) (h : Implies w u) (rs : Rel) :
    nonNull ((filter u rs).map (mask w x)) = nonNull ((filter w rs).map (· x)) := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
    simp only [filter] at ih ⊢
    by_cases hw : w.holds r = true
    · have hu := h r hw
      simp [List.filter_cons, hu, hw, mask, nonNull] at ih ⊢
      rw [ih]
    · have hw' : w.holds r = false := by simpa using hw
      by_cases hu : u.holds r = true
      · simp [hu, hw', mask, nonNull] at ih ⊢
        exact ih
      · have hu' : u.holds r = false := by simpa using hu
        simp [hu', hw'] at ih ⊢
        exact ih

/-- The masked aggregate over the wider filter is the aggregate over the original filter. -/
theorem masked_eq {α : Type} (f : List Value → α) (hf : SkipsNull f) (w u : Cond) (x : Col)
    (h : Implies w u) (rs : Rel) :
    f ((filter u rs).map (mask w x)) = f ((filter w rs).map (· x)) := by
  rw [hf, nonNull_masked w u x h rs, ← hf]

/-- The rows of `where U` where W holds are the rows of `where W`, in the same order. -/
theorem filterRows_eq (w u : Cond) (h : Implies w u) (rs : Rel) :
    (filter u rs).filter w.holds = filter w rs := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
    simp only [filter] at ih ⊢
    by_cases hw : w.holds r = true
    · simp [h r hw, hw, ih]
    · have hw' : w.holds r = false := by simpa using hw
      by_cases hu : u.holds r = true
      · simp [hu, hw', ih]
      · have hu' : u.holds r = false := by simpa using hu
        simp [hu', hw', ih]

/-- `f(args) filter (where W)` over the rows of `where U` is f over the rows of `where W`, for any
aggregate f of the rows: NULL-skipping or not, of any arguments, sensitive to order or not. -/
theorem filterClause_rows {α : Type} (f : Rel → α) (w u : Cond) (h : Implies w u) (rs : Rel) :
    f ((filter u rs).filter w.holds) = f (filter w rs) := by
  rw [filterRows_eq w u h rs]

/-- The one-column form of `filterClause_rows`: `f(x) filter (where W)`. -/
theorem filterClause_eq {α : Type} (f : List Value → α) (w u : Cond) (x : Col) (h : Implies w u)
    (rs : Rel) :
    f (((filter u rs).filter w.holds).map (· x)) = f ((filter w rs).map (· x)) := by
  rw [filterRows_eq w u h rs]

/-- A call with its own FILTER `c` reads the rows where both `c` and W hold: its filter becomes
`c and W`. -/
theorem filterClause_and {α : Type} (f : Rel → α) (c : Row → Bool) (w u : Cond) (h : Implies w u)
    (rs : Rel) :
    f ((filter u rs).filter fun r => c r && w.holds r) = f ((filter w rs).filter c) := by
  rw [← filterRows_eq w u h rs, List.filter_filter]

/-- `count(*)` over `where W` is `count_if(W)` over `where U`. -/
theorem countStar_eq (w u : Cond) (h : Implies w u) (rs : Rel) :
    (filter w rs).length = (filter u rs).countP w.holds := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
    simp only [filter] at ih ⊢
    by_cases hw : w.holds r = true
    · simp [h r hw, hw, ih]
    · have hw' : w.holds r = false := by simpa using hw
      by_cases hu : u.holds r = true
      · simp [hu, hw', ih]
      · have hu' : u.holds r = false := by simpa using hu
        simp [hu', hw', ih]

/-- `count_if(c)` over `where W` is `count_if(c and W)` over `where U`. -/
theorem countIf_eq (c w u : Cond) (h : Implies w u) (rs : Rel) :
    (filter w rs).countP c.holds = (filter u rs).countP (Cond.and c w).holds := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
    simp only [filter] at ih ⊢
    by_cases hw : w.holds r = true
    · simp [h r hw, hw, List.countP_cons, Cond.holds_and, ih]
    · have hw' : w.holds r = false := by simpa using hw
      by_cases hu : u.holds r = true
      · simp [hu, hw', Cond.holds_and, ih]
      · have hu' : u.holds r = false := by simpa using hu
        simp [hu', hw', ih]

/-- Each filter implies their `or`. -/
theorem implies_or_left (w v : Cond) : Implies w (.or w v) := by
  intro r h
  simp only [Cond.holds, Cond.eval, beq_iff_eq] at h ⊢
  rw [h]; cases v.eval r <;> rfl

theorem implies_or_right (w v : Cond) : Implies v (.or w v) := by
  intro r h
  simp only [Cond.holds, Cond.eval, beq_iff_eq] at h ⊢
  rw [h]; cases w.eval r <;> rfl

/-! ### The aggregates -/

def ints (vs : List Value) : List Int := vs.filterMap fun | .int n => some n | _ => none

def countA (vs : List Value) : Nat := (nonNull vs).length
def sumA (vs : List Value) : Option Int :=
  match ints (nonNull vs) with
  | [] => none
  | n :: ns => some (ns.foldl (· + ·) n)
def minA (vs : List Value) : Option Int :=
  match ints (nonNull vs) with
  | [] => none
  | n :: ns => some (ns.foldl min n)
def maxA (vs : List Value) : Option Int :=
  match ints (nonNull vs) with
  | [] => none
  | n :: ns => some (ns.foldl max n)
/-- avg as the exact fraction (sum, count), NULL over no values. -/
def avgA (vs : List Value) : Option (Int × Nat) := (sumA vs).map fun s => (s, countA vs)
def countDistinctA (vs : List Value) : Nat := (nonNull vs).eraseDups.length
/-- `array_agg` keeps every value, NULLs included. -/
def arrayAggA (vs : List Value) : List Value := vs

theorem nonNull_idem (vs : List Value) : nonNull (nonNull vs) = nonNull vs := by
  simp [nonNull, List.filter_filter]

theorem count_skips : SkipsNull countA := by intro vs; simp [countA, nonNull_idem]
theorem sum_skips : SkipsNull sumA := by intro vs; simp [sumA, nonNull_idem]
theorem min_skips : SkipsNull minA := by intro vs; simp [minA, nonNull_idem]
theorem max_skips : SkipsNull maxA := by intro vs; simp [maxA, nonNull_idem]
theorem avg_skips : SkipsNull avgA := by
  intro vs; simp only [avgA]; rw [sum_skips vs, count_skips vs]
theorem countDistinct_skips : SkipsNull countDistinctA := by
  intro vs; simp [countDistinctA, nonNull_idem]

/-- `array_agg` sees the masked-out row: one row, filtered out by `W` = FALSE. -/
theorem arrayAgg_differs :
    let w : Cond := .eq (.col 0) (.lit (.int 1))
    let u : Cond := .or w (.eq (.col 0) (.lit (.int 2)))
    let rs : Rel := [fun _ => .int 2]
    arrayAggA ((filter u rs).map (mask w 0)) ≠ arrayAggA ((filter w rs).map (· 0)) := by
  decide

/-! ### Cross joins of one-row aggregates -/

/-- The condition of a cross join: TRUE on every row. -/
def always : Cond := .isNull (.lit .null)

/-- A cross join of two one-row relations is one row. -/
theorem cross_one_row (L : List Col) (a b : Row) :
    innerJoin L always [a] [b] = [Row.merge L a b] := by
  simp [innerJoin, matchesOf, always, Cond.holds, Cond.eval, Term.eval]

/-! ### An extra inner join on a unique key

Two aggregates over the same join, one with an extra inner join to a table T (TPC-DS q61's
`promotion`), fuse over the shared join left-joined to T, with every condition that reads T in
the ON clause. The side with the extra join masks its aggregates by `k is not null`, k a key
column of T that the ON clause compares by `=`: a padded row has NULL there, a matched row the
non-NULL key, so the matched rows are the inner join's rows (`leftJoin_matched`). The other side
must see its rows unchanged: when the ON clause compares a unique key of T (`UniqueKey`), a row
has at most one match (`matches_le_one`), and the left join keeps each left row once, with its
own columns (`leftJoin_restrict`). Without a unique key a row with two matches would be counted
twice by the other side. -/

/-- The mask of the side with the extra join: `k is not null`. -/
def matched (k : Col) : Cond := .not (.isNull (.col k))

theorem matched_holds (k : Col) (r : Row) : (matched k).holds r = (r k != .null) := by
  by_cases h : r k = .null <;> simp [matched, Cond.holds, Cond.eval, Term.eval, h, Tri.not]

/-- The left join's rows where T matched are the inner join's rows, when every match has a
non-NULL value in T's column k. -/
theorem leftJoin_matched (L : List Col) (on : Cond) (k : Col) (hk : k ∉ L) (ls rs : Rel)
    (hon : ∀ x y, on.holds (Row.merge L x y) = true → y k ≠ .null) :
    filter (matched k) (leftJoin L on ls rs) = innerJoin L on ls rs := by
  induction ls with
  | nil => rfl
  | cons x ls ih =>
    simp only [filter, leftJoin, innerJoin, List.flatMap_cons, List.filter_append] at ih ⊢
    rw [ih]
    congr 1
    have hm : (matchesOf L on x rs).filter (matched k).holds = matchesOf L on x rs := by
      simp only [matchesOf, List.filter_map]
      congr 1
      apply List.filter_eq_self.mpr
      intro y hy
      have hy' := (List.mem_filter.mp hy).2
      simp [Function.comp, matched_holds, Row.merge, hk, hon x y hy']
    by_cases he : (matchesOf L on x rs).isEmpty
    · have h0 : matchesOf L on x rs = [] := List.isEmpty_iff.mp he
      simp [h0, matched_holds, Row.merge, Row.null, hk]
    · simp [he, hm]

/-- No two rows of `rs` share a non-NULL value of column k. -/
def UniqueKey (k : Col) (rs : Rel) : Prop := rs.Pairwise fun y z => y k ≠ .null → y k ≠ z k

/-- A left row matches at most one row of T when the ON clause compares T's unique key k with the
left row's column j by `=` (which is TRUE only for non-NULL values). -/
theorem matches_le_one (L : List Col) (on : Cond) (j k : Col) (rs : Rel) (hu : UniqueKey k rs)
    (hon : ∀ x y, on.holds (Row.merge L x y) = true → y k ≠ .null ∧ y k = x j) (x : Row) :
    (matchesOf L on x rs).length ≤ 1 := by
  simp only [matchesOf, List.length_map]
  induction rs with
  | nil => simp
  | cons y rs ih =>
    rcases List.pairwise_cons.mp hu with ⟨hy, hrs⟩
    by_cases hp : on.holds (Row.merge L x y) = true
    · have hnil : rs.filter (fun z => on.holds (Row.merge L x z)) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro z hz hz'
        have ⟨hyn, hyk⟩ := hon x y hp
        have ⟨_, hzk⟩ := hon x z (by simpa using hz')
        exact hy z hz hyn (by rw [hyk, hzk])
      simp [hp, hnil]
    · simp [hp]
      exact ih hrs

/-- The columns of L, the others NULL: the row a query over the left input reads. -/
def restrict (L : List Col) (r : Row) : Row := fun c => if c ∈ L then r c else .null

theorem restrict_merge (L : List Col) (x y : Row) :
    restrict L (Row.merge L x y) = restrict L x := by
  funext c
  by_cases h : c ∈ L <;> simp [restrict, Row.merge, h]

private theorem padded_restrict (L : List Col) (x : Row) (m : Rel)
    (hm : ∀ r ∈ m, restrict L r = restrict L x) (hl : m.length ≤ 1) :
    (if m.isEmpty then [Row.merge L x Row.null] else m).map (restrict L) = [restrict L x] := by
  match m, hm, hl with
  | [], _, _ => simp [restrict_merge]
  | [r], hm, _ => simp [hm r (List.mem_singleton_self r)]
  | _ :: _ :: _, _, hl => simp at hl

/-- With at most one match per left row, the left join keeps each left row once, in order, with
its own columns: a query over the left input reads the same rows. -/
theorem leftJoin_restrict (L : List Col) (on : Cond) (ls rs : Rel)
    (h : ∀ x ∈ ls, (matchesOf L on x rs).length ≤ 1) :
    (leftJoin L on ls rs).map (restrict L) = ls.map (restrict L) := by
  induction ls with
  | nil => rfl
  | cons x ls ih =>
    have ih' := ih (fun y hy => h y (List.mem_cons_of_mem _ hy))
    simp only [leftJoin, List.flatMap_cons, List.map_append, List.map_cons] at ih' ⊢
    rw [ih']
    have hx := h x (List.mem_cons_self ..)
    have hr : ∀ r ∈ matchesOf L on x rs, restrict L r = restrict L x := by
      intro r hr
      simp only [matchesOf, List.mem_map] at hr
      obtain ⟨y, _, rfl⟩ := hr
      exact restrict_merge L x y
    rw [padded_restrict L x _ hr hx]
    rfl

/-- An aggregate of the side with the extra join, with its FILTER `k is not null` over the left
join, is the aggregate over the inner join. -/
theorem extraJoin_filterClause {α : Type} (f : Rel → α) (L : List Col) (on : Cond) (k : Col)
    (hk : k ∉ L) (ls rs : Rel)
    (hon : ∀ x y, on.holds (Row.merge L x y) = true → y k ≠ .null) :
    f (filter (matched k) (leftJoin L on ls rs)) = f (innerJoin L on ls rs) := by
  rw [leftJoin_matched L on k hk ls rs hon]

end Wvlet.Fusion
