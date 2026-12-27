/-
Licensed under the Apache License, Version 2.0.

Eager partial aggregation below a cross-connector inner join (`FederationAggregation` in the runner,
toggle `federation_partial_agg`), and the proof that it keeps every group's aggregates.

An aggregation over an inner join of `ls` (columns `L`) and `rs` groups the joined rows by columns
`G` and folds a decomposable aggregate over each group. When every aggregate reads only one input's
columns, that input can be aggregated first, inside its remote part, grouped by the columns `P` of
that input that the join condition and the grouping read (`eagerSide`). Each partial row stands for
the input rows of its key: it joins exactly the rows each of them joined, since the condition reads
only `P` of that input, and lands in the same group. So a group folds every original value once per
match (`prod_join_left`), and the partial fold of a key, once per match of its representative
(`regroup`): the same product in a commutative monoid.

An aggregate is a commutative monoid with a value per row (`Agg`): `sum` and `count` add, `min` and
`max` keep the least or greatest, and `avg` keeps a sum and a count (`Aggs`). The final aggregation
of the partial values is the same monoid: partial counts are summed, not counted. `count(distinct)`
does not decompose, an aggregate reading both inputs has no single side, and an outer join pads
rows that no partial row stands for, so `eagerSide` pushes none of them. A condition reading a
column of the pushed input that isn't an equality key or a grouping key stops the push too: the
partial would group by it, which the runner does not do.

`eager_left` and `eager_right` state that every group's aggregate is kept, NULLs included, and
`groups_left` and `groups_right` that the eager plan has rows in exactly the original groups.
-/
import WvletFormal.Federation.Split

namespace Wvlet.Federation.Eager

open Wvlet.Algebra
open Wvlet.Rewrite (Value)

/-- A commutative monoid: the state of a decomposable aggregate. -/
structure Monoid (M : Type) where
  one : M
  mul : M → M → M
  assoc : ∀ a b c, mul (mul a b) c = mul a (mul b c)
  comm : ∀ a b, mul a b = mul b a
  one_mul : ∀ a, mul one a = a

namespace Monoid

variable {M : Type} (A : Monoid M)

def prod (xs : List M) : M := xs.foldr A.mul A.one

/-- `a` folded `n` times. -/
def pow : Nat → M → M
  | 0, _ => A.one
  | n + 1, a => A.mul a (pow n a)

theorem mul_one (a : M) : A.mul a A.one = a := by rw [A.comm, A.one_mul]

theorem left_comm (a b c : M) : A.mul a (A.mul b c) = A.mul b (A.mul a c) := by
  rw [← A.assoc, A.comm a b, A.assoc]

theorem prod_nil : A.prod [] = A.one := rfl

theorem prod_cons (a : M) (xs : List M) : A.prod (a :: xs) = A.mul a (A.prod xs) := rfl

theorem prod_append (xs ys : List M) : A.prod (xs ++ ys) = A.mul (A.prod xs) (A.prod ys) := by
  induction xs with
  | nil => exact (A.one_mul _).symm
  | cons x xs ih =>
    show A.mul x (A.prod (xs ++ ys)) = A.mul (A.mul x (A.prod xs)) (A.prod ys)
    rw [ih, A.assoc]

theorem pow_zero (a : M) : A.pow 0 a = A.one := rfl

theorem pow_succ (n : Nat) (a : M) : A.pow (n + 1) a = A.mul a (A.pow n a) := rfl

theorem pow_one (a : M) : A.pow 1 a = a := A.mul_one a

theorem pow_mul (n : Nat) (a b : M) : A.pow n (A.mul a b) = A.mul (A.pow n a) (A.pow n b) := by
  induction n with
  | zero => exact (A.one_mul _).symm
  | succ n ih =>
    rw [pow_succ, pow_succ, pow_succ, ih, A.assoc, A.left_comm b, ← A.assoc]

/-- The fold of a filtered list: the values of the kept elements. -/
theorem prod_filter {α : Type} (p : α → Bool) (g : α → M) (xs : List α) :
    A.prod ((xs.filter p).map g) = A.prod (xs.map fun x => A.pow (if p x then 1 else 0) (g x)) := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    by_cases h : p x = true
    · simp only [List.filter_cons, h, ite_true, List.map_cons, prod_cons, ih, pow_one]
    · simp [h, prod_cons, pow_zero, A.one_mul, ih]

/-- The fold of a list of one repeated value. -/
theorem prod_const {α : Type} (m : M) (xs : List α) : A.prod (xs.map fun _ => m) = A.pow xs.length m := by
  induction xs with
  | nil => rfl
  | cons x xs ih => simp only [List.map_cons, prod_cons, ih, List.length_cons, pow_succ]

theorem prod_flatMap {α β : Type} (h : α → List β) (g : β → M) (xs : List α) :
    A.prod ((xs.flatMap h).map g) = A.prod (xs.map fun x => A.prod ((h x).map g)) := by
  induction xs with
  | nil => rfl
  | cons x xs ih => simp only [List.flatMap_cons, List.map_append, prod_append, ih, List.map_cons, prod_cons]

end Monoid

/-- A decomposable aggregate: a commutative monoid and the value of each row. It reads the columns
`reads`. -/
structure Agg (M : Type) where
  monoid : Monoid M
  value : Row → M
  reads : List Col
  congr : ∀ x y : Row, (∀ c ∈ reads, x c = y c) → value x = value y

/-! ### Partial aggregation -/

section Partial

variable {M : Type} (A : Monoid M) (key : Row → List Value)

/-- Fold value `v` of row `x` into the partial row of its key, or add a partial row for it. The
first row of a key represents it. -/
def insertRow (x : Row) (v : M) : List (Row × M) → List (Row × M)
  | [] => [(x, v)]
  | (r, m) :: es => if key r = key x then (r, A.mul v m) :: es else (r, m) :: insertRow x v es

/-- The partial aggregation of `rs` by `key`: a representative row and the folded value of each
key. -/
def partialAgg (f : Row → M) (rs : Rel) : List (Row × M) :=
  rs.foldr (fun y acc => insertRow A key y (f y) acc) []

theorem insert_prod (w : Row → Nat) (hw : ∀ x y, key x = key y → w x = w y) (x : Row) (v : M) :
    ∀ es : List (Row × M),
      A.prod ((insertRow A key x v es).map fun e => A.pow (w e.1) e.2) =
        A.mul (A.pow (w x) v) (A.prod (es.map fun e => A.pow (w e.1) e.2))
  | [] => by simp [insertRow, Monoid.prod_cons, Monoid.prod_nil, Monoid.mul_one]
  | (r, m) :: es => by
    by_cases h : key r = key x
    · simp only [insertRow, h, ite_true, List.map_cons, Monoid.prod_cons]
      rw [hw r x h, Monoid.pow_mul, A.assoc]
    · simp only [insertRow, h, List.map_cons, Monoid.prod_cons]
      simp only [ite_false]
      rw [List.map_cons, Monoid.prod_cons, insert_prod w hw x v es, Monoid.left_comm]

/-- Folding each row's value as many times as its key says equals folding each partial value as
many times: the regrouping behind eager aggregation. -/
theorem regroup (f : Row → M) (w : Row → Nat) (hw : ∀ x y, key x = key y → w x = w y) :
    ∀ rs : Rel,
      A.prod (rs.map fun y => A.pow (w y) (f y)) =
        A.prod ((partialAgg A key f rs).map fun e => A.pow (w e.1) e.2)
  | [] => rfl
  | y :: ys => by
    rw [List.map_cons, Monoid.prod_cons, regroup f w hw ys]
    show _ = A.prod ((insertRow A key y (f y) (partialAgg A key f ys)).map _)
    rw [insert_prod A key w hw]

/-- The representatives of `insertRow` do not depend on the values. -/
def insertKey (x : Row) : List Row → List Row
  | [] => [x]
  | r :: rs => if key r = key x then r :: rs else r :: insertKey x rs

/-- The representative of each key of `rs`. -/
def reps (rs : Rel) : List Row := rs.foldr (fun y acc => insertKey key y acc) []

theorem insertRow_fst (x : Row) (v : M) :
    ∀ es : List (Row × M), (insertRow A key x v es).map Prod.fst = insertKey key x (es.map Prod.fst)
  | [] => rfl
  | (r, m) :: es => by
    by_cases h : key r = key x
    · simp [insertRow, insertKey, h]
    · simp [insertRow, insertKey, h, insertRow_fst x v es]

theorem partialAgg_fst (f : Row → M) :
    ∀ rs : Rel, (partialAgg A key f rs).map Prod.fst = reps key rs
  | [] => rfl
  | y :: ys => by
    show (insertRow A key y (f y) (partialAgg A key f ys)).map Prod.fst = insertKey key y (reps key ys)
    rw [insertRow_fst, partialAgg_fst f ys]

end Partial

/-- The values of `P`. -/
def keyOf (P : List Col) (x : Row) : List Value := P.map x

theorem keyOf_eq {P : List Col} {x y : Row} (h : keyOf P x = keyOf P y) : ∀ c ∈ P, x c = y c := by
  intro c hc
  induction P with
  | nil => simp at hc
  | cons p ps ih =>
    simp only [keyOf, List.map_cons, List.cons.injEq] at h
    rcases List.mem_cons.mp hc with rfl | hc
    · exact h.1
    · exact ih h.2 hc

/-! ### Eager aggregation of the left input -/

section Left

variable {M : Type} (A : Monoid M)

/-- How many rows of `rs` row `x` joins in the group `grp`. -/
def cntLeft (L : List Col) (on : Cond) (grp : Row → Bool) (rs : Rel) (x : Row) : Nat :=
  (rs.filter fun y => on.holds (Row.merge L x y) && grp (Row.merge L x y)).length

/-- The eager plan's rows in group `grp`: each partial row joined with `rs`, carrying its partial
value. -/
def eagerLeft (L : List Col) (on : Cond) (grp : Row → Bool) (es : List (Row × M)) (rs : Rel) :
    List (Row × M) :=
  es.flatMap fun e => ((matchesOf L on e.1 rs).filter grp).map fun z => (z, e.2)

theorem prod_matches (f : Row → M) (L : List Col) (on : Cond) (grp : Row → Bool) (x : Row)
    (hf : ∀ y, f (Row.merge L x y) = f x) :
    ∀ rs : Rel,
      A.prod (((matchesOf L on x rs).filter grp).map f) = A.pow (cntLeft L on grp rs x) (f x)
  | [] => rfl
  | y :: ys => by
    have ih := prod_matches f L on grp x hf ys
    simp only [matchesOf, cntLeft] at ih ⊢
    by_cases hc : on.holds (Row.merge L x y) = true <;>
      by_cases hg : grp (Row.merge L x y) = true <;>
      simp [hc, hg, ih, hf, Monoid.prod_cons, Monoid.pow_succ]

theorem prod_join_left (f : Row → M) (L : List Col) (on : Cond) (grp : Row → Bool)
    (hf : ∀ x y, f (Row.merge L x y) = f x) (rs : Rel) :
    ∀ ls : Rel,
      A.prod (((innerJoin L on ls rs).filter grp).map f) =
        A.prod (ls.map fun x => A.pow (cntLeft L on grp rs x) (f x))
  | [] => rfl
  | x :: xs => by
    have ih := prod_join_left f L on grp hf rs xs
    simp only [innerJoin, List.flatMap_cons, List.filter_append, List.map_append,
      Monoid.prod_append, List.map_cons, Monoid.prod_cons] at ih ⊢
    rw [ih, prod_matches A f L on grp x (hf x)]

theorem cntLeft_congr (L P G : List Col) (on : Cond) (grp : Row → Bool)
    (hon : ∀ c ∈ on.reads, c ∈ L → c ∈ P) (hG : ∀ c ∈ G, c ∈ L → c ∈ P)
    (hgrp : ∀ x y : Row, (∀ c ∈ G, x c = y c) → grp x = grp y) (rs : Rel) :
    ∀ x x' : Row, keyOf P x = keyOf P x' → cntLeft L on grp rs x = cntLeft L on grp rs x' := by
  intro x x' h
  have hk := keyOf_eq h
  have agree : ∀ (S : List Col), (∀ c ∈ S, c ∈ L → c ∈ P) → ∀ y : Row,
      ∀ c ∈ S, Row.merge L x y c = Row.merge L x' y c := by
    intro S hS y c hc
    by_cases hl : c ∈ L
    · rw [merge_left x y hl, merge_left x' y hl]; exact hk c (hS c hc hl)
    · rw [merge_right x y hl, merge_right x' y hl]
  unfold cntLeft
  congr 1
  apply List.filter_congr
  intro y _
  rw [Cond.holds_congr on (agree _ hon y), hgrp _ _ (agree G hG y)]

/-- Eager aggregation of the left input keeps the aggregate of every group: a group of the join's
rows (`grp`, reading only `G`) folds the aggregate's values (`f`, reading only left columns) to the
same value as the eager plan folds the partial values, the left input aggregated by the left columns
`P` that the condition and `G` read. -/
theorem eager_left (L P G : List Col) (on : Cond) (grp : Row → Bool) (agg : Agg M)
    (hreads : ∀ c ∈ agg.reads, c ∈ L)
    (hon : ∀ c ∈ on.reads, c ∈ L → c ∈ P) (hG : ∀ c ∈ G, c ∈ L → c ∈ P)
    (hgrp : ∀ x y : Row, (∀ c ∈ G, x c = y c) → grp x = grp y) (ls rs : Rel) :
    agg.monoid.prod (((innerJoin L on ls rs).filter grp).map agg.value) =
      agg.monoid.prod
        ((eagerLeft L on grp (partialAgg agg.monoid (keyOf P) agg.value ls) rs).map Prod.snd) := by
  have hf : ∀ x y, agg.value (Row.merge L x y) = agg.value x := fun x y =>
    agg.congr _ _ fun c hc => merge_left x y (hreads c hc)
  rw [prod_join_left agg.monoid agg.value L on grp hf rs ls,
    regroup agg.monoid (keyOf P) agg.value (cntLeft L on grp rs)
      (cntLeft_congr L P G on grp hon hG hgrp rs) ls]
  unfold eagerLeft
  rw [Monoid.prod_flatMap]
  congr 1
  apply List.map_congr_left
  intro e _
  rw [List.map_map]
  show _ = agg.monoid.prod (((matchesOf L on e.1 rs).filter grp).map fun _ => e.2)
  rw [Monoid.prod_const]
  have := prod_matches agg.monoid (fun _ => e.2) L on grp e.1 (fun _ => rfl) rs
  rw [Monoid.prod_const] at this
  rw [this]

end Left

/-! ### Eager aggregation of the right input -/

section Right

variable {M : Type} (A : Monoid M)

/-- Whether left row `x` joins right row `y` in the group `grp`. -/
def joinsRight (L : List Col) (on : Cond) (grp : Row → Bool) (x y : Row) : Bool :=
  on.holds (Row.merge L x y) && grp (Row.merge L x y)

/-- The eager plan's rows in group `grp`: each left row joined with the partial rows. -/
def eagerRight (L : List Col) (on : Cond) (grp : Row → Bool) (ls : Rel) (es : List (Row × M)) :
    List (Row × M) :=
  ls.flatMap fun x =>
    (es.filter fun e => joinsRight L on grp x e.1).map fun e => (Row.merge L x e.1, e.2)

theorem prod_row_right (f : Row → M) (L : List Col) (on : Cond) (grp : Row → Bool) (x : Row)
    (hf : ∀ y, f (Row.merge L x y) = f y) (rs : Rel) :
    A.prod (((matchesOf L on x rs).filter grp).map f) =
      A.prod (rs.map fun y => A.pow (if joinsRight L on grp x y then 1 else 0) (f y)) := by
  rw [← Monoid.prod_filter]
  unfold matchesOf joinsRight
  rw [List.filter_map, List.map_map, List.filter_filter]
  have hp : (fun a => (grp ∘ Row.merge L x) a && on.holds (Row.merge L x a)) =
      fun y => on.holds (Row.merge L x y) && grp (Row.merge L x y) := by
    funext y; simp [Bool.and_comm]
  rw [hp]
  congr 1
  apply List.map_congr_left
  intro y _
  exact hf y

theorem joinsRight_congr (L P G : List Col) (on : Cond) (grp : Row → Bool)
    (hon : ∀ c ∈ on.reads, c ∉ L → c ∈ P) (hG : ∀ c ∈ G, c ∉ L → c ∈ P)
    (hgrp : ∀ x y : Row, (∀ c ∈ G, x c = y c) → grp x = grp y) (x : Row) :
    ∀ y y' : Row, keyOf P y = keyOf P y' →
      (if joinsRight L on grp x y then 1 else 0) = (if joinsRight L on grp x y' then 1 else 0) := by
  intro y y' h
  have hk := keyOf_eq h
  have agree : ∀ (S : List Col), (∀ c ∈ S, c ∉ L → c ∈ P) →
      ∀ c ∈ S, Row.merge L x y c = Row.merge L x y' c := by
    intro S hS c hc
    by_cases hl : c ∈ L
    · rw [merge_left x y hl, merge_left x y' hl]
    · rw [merge_right x y hl, merge_right x y' hl]; exact hk c (hS c hc hl)
  unfold joinsRight
  rw [Cond.holds_congr on (agree _ hon), hgrp _ _ (agree G hG)]

/-- Eager aggregation of the right input keeps the aggregate of every group. -/
theorem eager_right (L P G : List Col) (on : Cond) (grp : Row → Bool) (agg : Agg M)
    (hreads : ∀ c ∈ agg.reads, c ∉ L)
    (hon : ∀ c ∈ on.reads, c ∉ L → c ∈ P) (hG : ∀ c ∈ G, c ∉ L → c ∈ P)
    (hgrp : ∀ x y : Row, (∀ c ∈ G, x c = y c) → grp x = grp y) (ls rs : Rel) :
    agg.monoid.prod (((innerJoin L on ls rs).filter grp).map agg.value) =
      agg.monoid.prod
        ((eagerRight L on grp ls (partialAgg agg.monoid (keyOf P) agg.value rs)).map Prod.snd) := by
  have hf : ∀ x y, agg.value (Row.merge L x y) = agg.value y := fun x y =>
    agg.congr _ _ fun c hc => merge_right x y (hreads c hc)
  unfold innerJoin eagerRight
  rw [List.filter_flatMap, Monoid.prod_flatMap, Monoid.prod_flatMap]
  congr 1
  apply List.map_congr_left
  intro x _
  rw [prod_row_right agg.monoid agg.value L on grp x (hf x),
    regroup agg.monoid (keyOf P) agg.value _ (joinsRight_congr L P G on grp hon hG hgrp x),
    List.map_map, Monoid.prod_filter]
  rfl

end Right

/-! ### Groups -/

theorem isEmpty_append {α : Type} (a b : List α) : (a ++ b).isEmpty = (a.isEmpty && b.isEmpty) := by
  cases a <;> cases b <;> rfl

theorem isEmpty_map {α β : Type} (f : α → β) (a : List α) : (a.map f).isEmpty = a.isEmpty := by
  cases a <;> rfl

/-- `or` over booleans: whether a group has a row. -/
def anyM : Monoid Bool where
  one := false
  mul a b := a || b
  assoc a b c := Bool.or_assoc a b c
  comm a b := Bool.or_comm a b
  one_mul a := Bool.false_or a

theorem anyM_prod_true {α : Type} (xs : List α) : anyM.prod (xs.map fun _ => true) = !xs.isEmpty := by
  cases xs <;> rfl

/-- The row-presence aggregate: `true` for every row. -/
def present : Agg Bool := ⟨anyM, fun _ => true, [], fun _ _ _ => rfl⟩

theorem partial_all_true (key : Row → List Value) :
    ∀ (rs : Rel), ∀ e ∈ partialAgg anyM key (fun _ => true) rs, e.2 = true := by
  intro rs
  induction rs with
  | nil => intro e he; simp [partialAgg] at he
  | cons y ys ih =>
    show ∀ e ∈ insertRow anyM key y true (partialAgg anyM key (fun _ => true) ys), e.2 = true
    generalize partialAgg anyM key (fun _ => true) ys = es at ih
    induction es with
    | nil => intro e he; simp [insertRow] at he; rw [he]
    | cons e' es ihe =>
      intro e he
      obtain ⟨r, m⟩ := e'
      by_cases h : key r = key y
      · simp only [insertRow, h, ite_true, List.mem_cons] at he
        rcases he with rfl | he
        · rfl
        · exact ih e (List.mem_cons_of_mem _ he)
      · simp only [insertRow, h] at he
        simp only [ite_false, List.mem_cons] at he
        rcases he with rfl | he
        · exact ih _ (List.mem_cons_self ..)
        · exact ihe (fun e hm => ih e (List.mem_cons_of_mem _ hm)) e he

theorem anyM_prod_snd_true (xs : List (Row × Bool)) (h : ∀ e ∈ xs, e.2 = true) :
    anyM.prod (xs.map Prod.snd) = !xs.isEmpty := by
  have : xs.map Prod.snd = xs.map fun _ => true := List.map_congr_left h
  rw [this, anyM_prod_true]

theorem eagerLeft_fst {M N : Type} (L : List Col) (on : Cond) (grp : Row → Bool)
    (es : List (Row × M)) (fs : List (Row × N)) (h : es.map Prod.fst = fs.map Prod.fst) (rs : Rel) :
    (eagerLeft L on grp es rs).isEmpty = (eagerLeft L on grp fs rs).isEmpty := by
  induction es generalizing fs with
  | nil => cases fs with
    | nil => rfl
    | cons _ _ => simp at h
  | cons e es ih => cases fs with
    | nil => simp at h
    | cons f fs =>
      simp only [List.map_cons, List.cons.injEq] at h
      simp only [eagerLeft, List.flatMap_cons, isEmpty_append, isEmpty_map] at ih ⊢
      rw [h.1, ih fs h.2]

/-- The eager plan of the left input has rows in exactly the groups the join has rows in. -/
theorem groups_left {M : Type} (L P G : List Col) (on : Cond) (grp : Row → Bool) (agg : Agg M)
    (hon : ∀ c ∈ on.reads, c ∈ L → c ∈ P) (hG : ∀ c ∈ G, c ∈ L → c ∈ P)
    (hgrp : ∀ x y : Row, (∀ c ∈ G, x c = y c) → grp x = grp y) (ls rs : Rel) :
    ((innerJoin L on ls rs).filter grp).isEmpty =
      (eagerLeft L on grp (partialAgg agg.monoid (keyOf P) agg.value ls) rs).isEmpty := by
  have h := eager_left L P G on grp present (by simp [present]) hon hG hgrp ls rs
  simp only [present] at h
  rw [anyM_prod_true, anyM_prod_snd_true] at h
  · rw [eagerLeft_fst L on grp _ (partialAgg anyM (keyOf P) (fun _ => true) ls)
      (by rw [partialAgg_fst, partialAgg_fst]) rs]
    simpa using h
  · intro e he
    unfold eagerLeft at he
    obtain ⟨e', he', hm⟩ := List.mem_flatMap.mp he
    obtain ⟨_, _, rfl⟩ := List.mem_map.mp hm
    exact partial_all_true (keyOf P) ls e' he'

theorem eagerRight_fst {M N : Type} (L : List Col) (on : Cond) (grp : Row → Bool) (ls : Rel)
    (es : List (Row × M)) (fs : List (Row × N)) (h : es.map Prod.fst = fs.map Prod.fst) :
    (eagerRight L on grp ls es).isEmpty = (eagerRight L on grp ls fs).isEmpty := by
  unfold eagerRight
  induction ls with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.flatMap_cons, isEmpty_append, isEmpty_map] at ih ⊢
    rw [ih]
    congr 1
    clear ih
    induction es generalizing fs with
    | nil => cases fs with
      | nil => rfl
      | cons _ _ => simp at h
    | cons e es ihe => cases fs with
      | nil => simp at h
      | cons f fs =>
        simp only [List.map_cons, List.cons.injEq] at h
        simp only [List.filter_cons, h.1]
        split <;> simp [ihe fs h.2]

/-- The eager plan of the right input has rows in exactly the groups the join has rows in. -/
theorem groups_right {M : Type} (L P G : List Col) (on : Cond) (grp : Row → Bool) (agg : Agg M)
    (hon : ∀ c ∈ on.reads, c ∉ L → c ∈ P) (hG : ∀ c ∈ G, c ∉ L → c ∈ P)
    (hgrp : ∀ x y : Row, (∀ c ∈ G, x c = y c) → grp x = grp y) (ls rs : Rel) :
    ((innerJoin L on ls rs).filter grp).isEmpty =
      (eagerRight L on grp ls (partialAgg agg.monoid (keyOf P) agg.value rs)).isEmpty := by
  have h := eager_right L P G on grp present (by simp [present]) hon hG hgrp ls rs
  simp only [present] at h
  rw [anyM_prod_true, anyM_prod_snd_true] at h
  · rw [eagerRight_fst L on grp ls _ (partialAgg anyM (keyOf P) (fun _ => true) rs)
      (by rw [partialAgg_fst, partialAgg_fst])]
    simpa using h
  · intro e he
    unfold eagerRight at he
    obtain ⟨x, _, hm⟩ := List.mem_flatMap.mp he
    obtain ⟨e', he', rfl⟩ := List.mem_map.mp hm
    exact partial_all_true (keyOf P) rs e' (List.mem_filter.mp he').1

end Wvlet.Federation.Eager

/-! ### Which input to aggregate first -/

namespace Wvlet.Federation.Eager

open Wvlet.Algebra

/-- An aggregate of a select item over one column, or `count(*)`. -/
inductive Fn where
  | sum (c : Col)
  | count (c : Col)
  | countStar
  | min (c : Col)
  | max (c : Col)
  | avg (c : Col)
  | countDistinct (c : Col)
  deriving DecidableEq, Repr

def Fn.reads : Fn → List Col
  | .sum c | .count c | .min c | .max c | .avg c | .countDistinct c => [c]
  | .countStar => []

/-- Whether the aggregate of a group is a fold of its partial aggregates. -/
def Fn.decomposes : Fn → Bool
  | .countDistinct _ => false
  | _ => true

/-- The columns that equality conjuncts of a condition compare: the join keys. -/
def eqKeys : Cond → List Col
  | .eq (.col x) (.col y) => [x, y]
  | .and p q => eqKeys p ++ eqKeys q
  | _ => []

/-- The partial grouping columns of the input with columns `S`: its join keys and grouping keys. -/
def keysOf (S : List Col) (on : Cond) (G : List Col) : List Col :=
  ((eqKeys on ++ G).filter (· ∈ S)).eraseDups

/-- The input to aggregate first, and its partial grouping columns: the input whose columns every
aggregate reads, for an inner join with grouping keys whose aggregates all decompose, when the
condition reads no other column of that input. None otherwise: `count(distinct)`, aggregates over
both inputs or only `count(*)`, outer joins, and no `group by` or no key of that input: an
aggregate without keys has one row even over no rows, which no partial row of `partialAgg` stands
for. -/
def eagerSide (k : JoinKind) (L R : List Col) (on : Cond) (G : List Col) (fns : List Fn) :
    Option (Side × List Col) :=
  let cols := fns.flatMap Fn.reads
  let PL := keysOf L on G
  let PR := keysOf R on G
  if k ≠ .inner ∨ G = [] ∨ fns.any (!·.decomposes) ∨ cols = [] then none
  else if cols.all (· ∈ L) ∧ on.reads.all (fun c => c ∉ L ∨ c ∈ PL) ∧
      G.all (fun c => c ∉ L ∨ c ∈ PL) ∧ PL ≠ [] then
    some (.left, PL)
  else if cols.all (fun c => c ∈ R ∧ c ∉ L) ∧ on.reads.all (fun c => c ∈ L ∨ c ∈ PR) ∧
      G.all (fun c => c ∈ L ∨ c ∈ PR) ∧ PR ≠ [] then
    some (.right, PR)
  else none

/-- When `eagerSide` aggregates the left input first, `eager_left` and `groups_left` apply. -/
theorem eagerSide_left {k : JoinKind} {L R : List Col} {on : Cond} {G P : List Col}
    {fns : List Fn} (h : eagerSide k L R on G fns = some (.left, P)) :
    k = .inner ∧ (∀ fn ∈ fns, fn.decomposes ∧ ∀ c ∈ fn.reads, c ∈ L) ∧
      (∀ c ∈ on.reads, c ∈ L → c ∈ P) ∧ (∀ c ∈ G, c ∈ L → c ∈ P) := by
  unfold eagerSide at h
  simp only at h
  split at h
  · cases h
  · rename_i h0
    split at h
    · rename_i h1
      obtain ⟨hc, hon, hG, _⟩ := h1
      cases h
      simp only [not_or, Decidable.not_not, List.any_eq_true, not_exists, not_and,
        Bool.not_eq_true'] at h0
      refine ⟨h0.1, fun fn hfn => ⟨?_, fun c hc' => ?_⟩, fun c hc' hl => ?_, fun c hc' hl => ?_⟩
      · have := h0.2.2.1 fn hfn
        cases hd : fn.decomposes <;> simp_all
      · simp only [List.all_eq_true, decide_eq_true_eq] at hc
        exact hc c (List.mem_flatMap.mpr ⟨fn, hfn, hc'⟩)
      · simp only [List.all_eq_true, decide_eq_true_eq] at hon
        exact (hon c hc').resolve_left (fun h => h hl)
      · simp only [List.all_eq_true, decide_eq_true_eq] at hG
        exact (hG c hc').resolve_left (fun h => h hl)
    · split at h
      · cases h
      · cases h

/-- When `eagerSide` aggregates the right input first, `eager_right` and `groups_right` apply. -/
theorem eagerSide_right {k : JoinKind} {L R : List Col} {on : Cond} {G P : List Col}
    {fns : List Fn} (h : eagerSide k L R on G fns = some (.right, P)) :
    k = .inner ∧ (∀ fn ∈ fns, fn.decomposes ∧ ∀ c ∈ fn.reads, c ∉ L) ∧
      (∀ c ∈ on.reads, c ∉ L → c ∈ P) ∧ (∀ c ∈ G, c ∉ L → c ∈ P) := by
  unfold eagerSide at h
  simp only at h
  split at h
  · cases h
  · rename_i h0
    split at h
    · cases h
    · split at h
      · rename_i h2
        obtain ⟨hc, hon, hG, _⟩ := h2
        cases h
        simp only [not_or, Decidable.not_not, List.any_eq_true, not_exists, not_and,
          Bool.not_eq_true'] at h0
        refine ⟨h0.1, fun fn hfn => ⟨?_, fun c hc' => ?_⟩, fun c hc' hl => ?_, fun c hc' hl => ?_⟩
        · have := h0.2.2.1 fn hfn
          cases hd : fn.decomposes <;> simp_all
        · simp only [List.all_eq_true, decide_eq_true_eq] at hc
          exact (hc c (List.mem_flatMap.mpr ⟨fn, hfn, hc'⟩)).2
        · simp only [List.all_eq_true, decide_eq_true_eq] at hon
          exact (hon c hc').resolve_left hl
        · simp only [List.all_eq_true, decide_eq_true_eq] at hG
          exact (hG c hc').resolve_left hl
      · cases h

end Wvlet.Federation.Eager
