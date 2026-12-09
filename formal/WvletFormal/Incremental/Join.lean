/-
Licensed under the Apache License, Version 2.0.

The delta rule of inner joins (DBSP, VLDB '23), as `wvlet build` refreshes `materialized:
'incremental'` models whose query joins its sources.

A query here (`JQuery`) adds inner joins to the linear operators of `ZSet.lean`: `join f l r` pairs
every row of `l` with every row of `r` and keeps `f a b` when it is some row, so `f` holds both the
join condition and the joined row. Over Z-sets a joined row's weight is the product of its inputs'
weights (`joinZ`). A join is bilinear, not linear, so its change needs the other side:

  Δ(L ⋈ R) = ΔL ⋈ R_new + L_old ⋈ ΔR

with L and R the integrated inputs (DBSP's I): the sources at the version the model last read
(`old`) and at the one the build reads (`new`), both L-Store versions (`delta`). `delta_correct`:
the query's new result is its old result plus `delta`, for any chain of joins, self-joins (the same
source scanned twice), and the linear operators around them. Rows are compared by weight (`ZEq`),
as entries of the same row may split or merge.

The build runs `delta` as a list of ordinary bag queries (`terms`), one per source scan: that scan
reads the source's change, the scans of a join's right side read the new version, those of its left
side the old version, and those of the other side of a `union all` no rows (`terms_correct`). The
change of a source is its added rows minus its retired rows, and `delta` is linear in the changes
(`delta_add`, `delta_neg`), so the build runs every term once over the added rows and once over the
retired rows, and applies the difference by whole-row match. `refresh_correct`: the refreshed
table equals a full rebuild, and the apply never fails.
-/
import WvletFormal.Incremental.ZSet

namespace Wvlet.Incremental

section Sum

variable {α : Type}

/-- The sum over a Z-set's entries of each weight times `g` of its row. -/
def sumBy (g : α → Int) : ZSet α → Int
  | [] => 0
  | (a, w) :: z => w * g a + sumBy g z

theorem sumBy_append (g : α → Int) (x y : ZSet α) :
    sumBy g (x ++ y) = sumBy g x + sumBy g y := by
  induction x with
  | nil => simp [sumBy]
  | cons e x ih => obtain ⟨a, w⟩ := e; simp only [List.cons_append, sumBy, ih]; omega

theorem sumBy_add (g h : α → Int) (z : ZSet α) :
    sumBy (fun a => g a + h a) z = sumBy g z + sumBy h z := by
  induction z with
  | nil => simp [sumBy]
  | cons e z ih => obtain ⟨a, w⟩ := e; simp only [sumBy, ih]; grind

theorem sumBy_neg_fn (g : α → Int) (z : ZSet α) : sumBy (fun a => - g a) z = - sumBy g z := by
  induction z with
  | nil => simp [sumBy]
  | cons e z ih => obtain ⟨a, w⟩ := e; simp only [sumBy, ih]; grind

theorem sumBy_neg (g : α → Int) (z : ZSet α) : sumBy g (neg z) = - sumBy g z := by
  induction z with
  | nil => simp [sumBy, neg]
  | cons e z ih =>
    obtain ⟨a, w⟩ := e
    simp only [neg, List.map_cons, sumBy] at ih ⊢
    rw [ih]; grind

theorem sumBy_congr_fn (g h : α → Int) (z : ZSet α) (hg : ∀ a, g a = h a) :
    sumBy g z = sumBy h z := by
  induction z with
  | nil => rfl
  | cons e z ih => obtain ⟨a, w⟩ := e; simp only [sumBy, ih, hg]

end Sum

section Weights

variable {α : Type} [DecidableEq α]

/-- Two Z-sets with the same weight for every row. -/
def ZEq (x y : ZSet α) : Prop := ∀ b, weight b x = weight b y

theorem ZEq.refl (x : ZSet α) : ZEq x x := fun _ => rfl

theorem ZEq.trans {x y z : ZSet α} (h₁ : ZEq x y) (h₂ : ZEq y z) : ZEq x z :=
  fun b => (h₁ b).trans (h₂ b)

/-- The entries of other rows than `a`. -/
private def other (a : α) (z : ZSet α) : ZSet α := z.filter fun e => decide (e.1 ≠ a)

private theorem sumBy_other (g : α → Int) (a : α) (z : ZSet α) :
    sumBy g z = g a * weight a z + sumBy g (other a z) := by
  induction z with
  | nil => simp [sumBy, weight, other]
  | cons e z ih =>
    obtain ⟨c, w⟩ := e
    simp only [other] at ih
    by_cases h : c = a
    · subst h; simp [other, sumBy, weight, ih]; grind
    · simp [other, sumBy, weight, h, ih]; grind

private theorem weight_other (a b : α) (z : ZSet α) :
    weight b (other a z) = if b = a then 0 else weight b z := by
  induction z with
  | nil => simp [other, weight]
  | cons e z ih =>
    obtain ⟨c, w⟩ := e
    simp only [other] at ih
    by_cases h : c = a
    · subst h; simp only [other, ne_eq, decide_not, List.filter_cons, decide_true,
        Bool.not_true, Bool.false_eq_true, ↓reduceIte, weight]
      simp only [ne_eq, decide_not] at ih
      rw [ih]; by_cases hb : b = c
      · simp [hb]
      · simp [hb, Ne.symm hb]
    · simp only [other, ne_eq, decide_not, List.filter_cons, h, decide_false, Bool.not_false,
        ↓reduceIte, weight]
      simp only [ne_eq, decide_not] at ih
      rw [ih]; by_cases hb : b = a <;> simp [hb]; intro hc; exact absurd hc h

private theorem length_other (a : α) (z : ZSet α) : (other a z).length ≤ z.length :=
  List.length_filter_le _ _

private theorem length_other_cons (a : α) (w : Int) (z : ZSet α) :
    (other a ((a, w) :: z)).length ≤ z.length := by
  simp only [other, List.filter_cons, ne_eq, decide_not, decide_true, Bool.not_true,
    Bool.false_eq_true, ↓reduceIte]
  exact List.length_filter_le _ _

private theorem sumBy_congr_aux (g : α → Int) :
    ∀ (n : Nat) (x y : ZSet α), x.length + y.length ≤ n → ZEq x y → sumBy g x = sumBy g y := by
  intro n
  induction n with
  | zero =>
    intro x y hn _
    have hx : x = [] := List.eq_nil_of_length_eq_zero (by omega)
    have hy : y = [] := List.eq_nil_of_length_eq_zero (by omega)
    subst hx; subst hy; rfl
  | succ n ih =>
    intro x y hn h
    have step : ∀ a, (other a x).length + (other a y).length ≤ n →
        sumBy g x = sumBy g y := fun a hl => by
      rw [sumBy_other g a x, sumBy_other g a y, h a,
        ih _ _ hl (fun b => by rw [weight_other, weight_other, h b])]
    match x, y with
    | [], [] => rfl
    | (a, w) :: x', y =>
      apply step a
      have := length_other_cons a w x'
      have := length_other a y
      simp only [List.length_cons] at hn
      omega
    | [], (a, w) :: y' =>
      apply step a
      have := length_other_cons a w y'
      have h0 : (other a ([] : ZSet α)).length = 0 := rfl
      simp only [List.length_cons, List.length_nil] at hn
      omega

/-- Sums over Z-sets with the same weights are equal: entries may be split, merged, or reordered. -/
theorem sumBy_congr (g : α → Int) {x y : ZSet α} (h : ZEq x y) : sumBy g x = sumBy g y :=
  sumBy_congr_aux g _ x y (Nat.le_refl _) h

/-- A row's weight is a sum over the entries. -/
theorem weight_eq_sumBy (b : α) (z : ZSet α) :
    weight b z = sumBy (fun a => if a = b then 1 else 0) z := by
  induction z with
  | nil => rfl
  | cons e z ih => obtain ⟨a, w⟩ := e; simp only [weight, sumBy, ih]; by_cases h : a = b <;> simp [h]

theorem weight_filter (p : α → Bool) (b : α) (z : ZSet α) :
    weight b (z.filter fun e => p e.1) = if p b then weight b z else 0 := by
  induction z with
  | nil => simp [weight]
  | cons e z ih =>
    obtain ⟨a, w⟩ := e
    by_cases hp : p a
    · simp only [List.filter_cons, hp, ↓reduceIte, weight, ih]
      by_cases h : a = b
      · subst h; simp [hp]
      · simp [h]
    · simp only [List.filter_cons, hp, Bool.false_eq_true, ↓reduceIte, ih, weight]
      by_cases h : a = b
      · subst h; simp [hp]
      · simp [h]

theorem weight_map (f : α → α) (b : α) (z : ZSet α) :
    weight b (z.map fun e => (f e.1, e.2)) = sumBy (fun a => if f a = b then 1 else 0) z := by
  induction z with
  | nil => rfl
  | cons e z ih =>
    obtain ⟨a, w⟩ := e
    simp only [List.map_cons, weight, sumBy, ih]; by_cases h : f a = b <;> simp [h]

theorem ZEq.filter (p : α → Bool) {x y : ZSet α} (h : ZEq x y) :
    ZEq (x.filter fun e => p e.1) (y.filter fun e => p e.1) := fun b => by
  rw [weight_filter, weight_filter, h b]

theorem ZEq.map (f : α → α) {x y : ZSet α} (h : ZEq x y) :
    ZEq (x.map fun e => (f e.1, e.2)) (y.map fun e => (f e.1, e.2)) := fun b => by
  rw [weight_map, weight_map, sumBy_congr _ h]

end Weights

section Join

variable {α : Type} [DecidableEq α]

/-- Row `a` of weight `w` joined with the entries of `y`: weights multiply. -/
def joinRow (f : α → α → Option α) (a : α) (w : Int) (y : ZSet α) : ZSet α :=
  y.filterMap fun e => (f a e.1).map fun o => (o, w * e.2)

/-- The inner join of two Z-sets. -/
def joinZ (f : α → α → Option α) (x y : ZSet α) : ZSet α :=
  x.flatMap fun e => joinRow f e.1 e.2 y

/-- How many times row `a` joined with `y` gives row `b`, by weight. -/
def hits (f : α → α → Option α) (b : α) (y : ZSet α) (a : α) : Int :=
  sumBy (fun c => if f a c = some b then 1 else 0) y

theorem weight_joinRow (f : α → α → Option α) (a b : α) (w : Int) (y : ZSet α) :
    weight b (joinRow f a w y) = w * hits f b y a := by
  induction y with
  | nil => simp [joinRow, weight, hits, sumBy]
  | cons e y ih =>
    obtain ⟨c, v⟩ := e
    simp only [joinRow, hits] at ih ⊢
    cases hf : f a c with
    | none => simp [hf, sumBy, ih]
    | some o =>
      simp only [List.filterMap_cons, hf, Option.map_some, weight, ih, sumBy]
      by_cases h : o = b
      · subst h; simp; grind
      · simp [h]

theorem weight_joinZ (f : α → α → Option α) (b : α) (x y : ZSet α) :
    weight b (joinZ f x y) = sumBy (hits f b y) x := by
  induction x with
  | nil => rfl
  | cons e x ih =>
    obtain ⟨a, w⟩ := e
    simp only [joinZ, List.flatMap_cons, weight_append, weight_joinRow, sumBy] at ih ⊢
    rw [ih]

omit [DecidableEq α] in
theorem joinZ_append_left (f : α → α → Option α) (x x' y : ZSet α) :
    joinZ f (x ++ x') y = joinZ f x y ++ joinZ f x' y := by
  simp [joinZ, List.flatMap_append]

theorem weight_joinZ_append_right (f : α → α → Option α) (b : α) (x y y' : ZSet α) :
    weight b (joinZ f x (y ++ y')) = weight b (joinZ f x y) + weight b (joinZ f x y') := by
  have h : hits f b (y ++ y') = fun a => hits f b y a + hits f b y' a :=
    funext fun a => by simp only [hits, sumBy_append]
  rw [weight_joinZ, weight_joinZ, weight_joinZ, h, sumBy_add]

theorem weight_joinZ_neg_left (f : α → α → Option α) (b : α) (x y : ZSet α) :
    weight b (joinZ f (neg x) y) = - weight b (joinZ f x y) := by
  simp only [weight_joinZ, sumBy_neg]

theorem weight_joinZ_neg_right (f : α → α → Option α) (b : α) (x y : ZSet α) :
    weight b (joinZ f x (neg y)) = - weight b (joinZ f x y) := by
  have h : hits f b (neg y) = fun a => - hits f b y a :=
    funext fun a => by simp only [hits, sumBy_neg]
  rw [weight_joinZ, weight_joinZ, h, sumBy_neg_fn]

theorem ZEq.joinZ_left (f : α → α → Option α) {x x' : ZSet α} (y : ZSet α) (h : ZEq x x') :
    ZEq (joinZ f x y) (joinZ f x' y) := fun b => by
  rw [weight_joinZ, weight_joinZ, sumBy_congr _ h]

theorem ZEq.joinZ_right (f : α → α → Option α) (x : ZSet α) {y y' : ZSet α} (h : ZEq y y') :
    ZEq (joinZ f x y) (joinZ f x y') := fun b => by
  rw [weight_joinZ, weight_joinZ]
  exact sumBy_congr_fn _ _ x fun a => sumBy_congr _ h

omit [DecidableEq α] in
theorem joinRow_ofBag (f : α → α → Option α) (a : α) (ys : List α) :
    joinRow f a 1 (ofBag ys) = ofBag (ys.filterMap (f a)) := by
  induction ys with
  | nil => rfl
  | cons c ys ih =>
    unfold joinRow ofBag at ih ⊢
    simp only [Int.one_mul] at ih ⊢
    rw [List.map_cons, List.filterMap_cons, List.filterMap_cons]
    cases f a c with
    | none => simp only [Option.map_none]; exact ih
    | some o => simp only [Option.map_some, List.map_cons]; rw [ih]

omit [DecidableEq α] in
theorem joinZ_nil_right (f : α → α → Option α) (x : ZSet α) : joinZ f x [] = [] := by
  induction x with
  | nil => rfl
  | cons e x ih => simp only [joinZ, List.flatMap_cons, joinRow, List.filterMap_nil] at ih ⊢; exact ih

omit [DecidableEq α] in
/-- Joining bags gives the bag of joined rows. -/
theorem joinZ_ofBag (f : α → α → Option α) (xs ys : List α) :
    joinZ f (ofBag xs) (ofBag ys) = ofBag (xs.flatMap fun a => ys.filterMap (f a)) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
    have e : ofBag (a :: xs) = (a, 1) :: ofBag xs := rfl
    rw [e, joinZ, List.flatMap_cons, ← joinZ, ih, joinRow_ofBag, List.flatMap_cons]
    simp [ofBag]

end Join

/-- Queries of linear operators and inner joins over sources named by `σ`. -/
inductive JQuery (σ α : Type) where
  | scan (s : σ)
  | filter (p : α → Bool) (q : JQuery σ α)
  | project (f : α → α) (q : JQuery σ α)
  | unionAll (l r : JQuery σ α)
  /-- The inner join: `f a b` is the joined row when `a` and `b` match. -/
  | join (f : α → α → Option α) (l r : JQuery σ α)
  | empty

namespace JQuery

variable {σ α : Type} [DecidableEq α]

omit [DecidableEq α] in
/-- The query over bags: a table's rows. -/
def eval (env : σ → List α) : JQuery σ α → List α
  | scan s => env s
  | filter p q => (eval env q).filter p
  | project f q => (eval env q).map f
  | unionAll l r => eval env l ++ eval env r
  | join f l r => (eval env l).flatMap fun a => (eval env r).filterMap (f a)
  | empty => []

omit [DecidableEq α] in
/-- The query over Z-sets. -/
def evalZ (env : σ → ZSet α) : JQuery σ α → ZSet α
  | scan s => env s
  | filter p q => (evalZ env q).filter fun e => p e.1
  | project f q => (evalZ env q).map fun e => (f e.1, e.2)
  | unionAll l r => evalZ env l ++ evalZ env r
  | join f l r => joinZ f (evalZ env l) (evalZ env r)
  | empty => []

omit [DecidableEq α] in
theorem evalZ_ofBag (env : σ → List α) (q : JQuery σ α) :
    evalZ (fun s => ofBag (env s)) q = ofBag (eval env q) := by
  induction q with
  | scan s => rfl
  | filter p q ih =>
    simp only [evalZ, eval]; rw [ih]; simp only [ofBag, List.filter_map]; rfl
  | project f q ih => simp only [evalZ, eval]; rw [ih]; simp [ofBag]
  | unionAll l r ihl ihr => simp only [evalZ, eval]; rw [ihl, ihr]; simp [ofBag]
  | join f l r ihl ihr => simp only [evalZ, eval]; rw [ihl, ihr, joinZ_ofBag]
  | empty => rfl

/-- Sources with the same weights give results with the same weights. -/
theorem evalZ_congr (e e' : σ → ZSet α) (h : ∀ s, ZEq (e s) (e' s)) (q : JQuery σ α) :
    ZEq (evalZ e q) (evalZ e' q) := by
  induction q with
  | scan s => exact h s
  | filter p q ih => exact ih.filter p
  | project f q ih => exact ih.map f
  | unionAll l r ihl ihr => intro b; simp only [evalZ, weight_append, ihl b, ihr b]
  | join f l r ihl ihr => exact (ZEq.joinZ_left f _ ihl).trans (ZEq.joinZ_right f _ ihr)
  | empty => exact ZEq.refl _

omit [DecidableEq α] in
/-- Over sources without rows, the query has no rows. -/
theorem evalZ_none (q : JQuery σ α) : evalZ (fun _ => ([] : ZSet α)) q = [] := by
  induction q with
  | scan s => rfl
  | filter p q ih => simp [evalZ, ih]
  | project f q ih => simp [evalZ, ih]
  | unionAll l r ihl ihr => simp [evalZ, ihl, ihr]
  | join f l r ihl ihr => simp [evalZ, ihl, ihr, joinZ]
  | empty => rfl

omit [DecidableEq α] in
/--
The change of the query (DBSP's Q^Δ, derived operator by operator with the chain rule), given the
sources at the old version `eo`, at the new version `en`, and their changes `d`. Linear operators
pass the change through; an inner join is bilinear: Δ(L ⋈ R) = ΔL ⋈ R_new + L_old ⋈ ΔR.
-/
def delta (eo en d : σ → ZSet α) : JQuery σ α → ZSet α
  | scan s => d s
  | filter p q => (delta eo en d q).filter fun e => p e.1
  | project f q => (delta eo en d q).map fun e => (f e.1, e.2)
  | unionAll l r => delta eo en d l ++ delta eo en d r
  | join f l r => joinZ f (delta eo en d l) (evalZ en r) ++ joinZ f (evalZ eo l) (delta eo en d r)
  | empty => []

/--
The new result is the old result plus the change, when each new source is its old version plus
its change.
-/
theorem delta_correct (eo en d : σ → ZSet α) (h : ∀ s, ZEq (en s) (eo s ++ d s))
    (q : JQuery σ α) : ZEq (evalZ en q) (evalZ eo q ++ delta eo en d q) := by
  induction q with
  | scan s => exact h s
  | filter p q ih =>
    intro b; have := ih b
    simp only [evalZ, delta, weight_filter, weight_append] at this ⊢
    rw [this]; split <;> simp
  | project f q ih =>
    intro b
    simp only [evalZ, delta]
    rw [ih.map f b, List.map_append]
  | unionAll l r ihl ihr =>
    intro b; simp only [evalZ, delta, weight_append, ihl b, ihr b]; omega
  | join f l r ihl ihr =>
    intro b
    have hl := ZEq.joinZ_left f (evalZ en r) ihl b
    have hr := ZEq.joinZ_right f (evalZ eo l) ihr b
    simp only [evalZ, delta, weight_append] at hl hr ⊢
    rw [hl, joinZ_append_left, weight_append, hr, weight_joinZ_append_right]
    omega
  | empty => intro b; rfl

/-- The change is linear in the sources' changes: a sum of changes gives the sum of the deltas. -/
theorem delta_add (eo en d₁ d₂ : σ → ZSet α) (q : JQuery σ α) :
    ZEq (delta eo en (fun s => d₁ s ++ d₂ s) q) (delta eo en d₁ q ++ delta eo en d₂ q) := by
  induction q with
  | scan s => exact ZEq.refl _
  | filter p q ih =>
    intro b; have := ih b
    simp only [delta, weight_filter, weight_append] at this ⊢
    rw [this]; split <;> simp
  | project f q ih =>
    intro b; simp only [delta]; rw [ih.map f b, List.map_append]
  | unionAll l r ihl ihr =>
    intro b; simp only [delta, weight_append, ihl b, ihr b]; omega
  | join f l r ihl ihr =>
    intro b
    have hl := ZEq.joinZ_left f (evalZ en r) ihl b
    have hr := ZEq.joinZ_right f (evalZ eo l) ihr b
    simp only [delta, weight_append] at hl hr ⊢
    rw [hl, joinZ_append_left, weight_append, hr, weight_joinZ_append_right]
    omega
  | empty => intro b; rfl

/-- The change is linear in the sources' changes: negated changes give the negated delta. -/
theorem delta_neg (eo en d : σ → ZSet α) (q : JQuery σ α) :
    ZEq (delta eo en (fun s => neg (d s)) q) (neg (delta eo en d q)) := by
  induction q with
  | scan s => exact ZEq.refl _
  | filter p q ih =>
    intro b; have := ih b
    simp only [delta, weight_filter, weight_neg] at this ⊢
    rw [this]; split <;> simp
  | project f q ih =>
    intro b; simp only [delta]; rw [ih.map f b]; simp only [neg, List.map_map]; rfl
  | unionAll l r ihl ihr =>
    intro b; simp only [delta, neg, List.map_append] at ihl ihr ⊢
    rw [weight_append, weight_append, ihl b, ihr b]
  | join f l r ihl ihr =>
    intro b
    have hl := ZEq.joinZ_left f (evalZ en r) ihl b
    have hr := ZEq.joinZ_right f (evalZ eo l) ihr b
    simp only [delta, neg, List.map_append, weight_append] at hl hr ⊢
    rw [hl, hr]
    have h₁ := weight_joinZ_neg_left f b (delta eo en d l) (evalZ en r)
    have h₂ := weight_joinZ_neg_right f b (evalZ eo l) (delta eo en d r)
    have n₁ := weight_neg b (joinZ f (delta eo en d l) (evalZ en r))
    have n₂ := weight_neg b (joinZ f (evalZ eo l) (delta eo en d r))
    simp only [neg] at h₁ h₂ n₁ n₂
    rw [h₁, h₂, n₁, n₂]
  | empty => intro b; rfl

/-! ### The delta as bag queries -/

/-- What a scan of a delta term reads: its source's old or new version, its change, or no rows. -/
inductive Read where
  | old
  | new
  | change
  | none
  deriving DecidableEq

omit [DecidableEq α] in
/-- The query with every scan reading its source as `r`. -/
def reading (r : Read) : JQuery σ α → JQuery (Read × σ) α
  | scan s => scan (r, s)
  | filter p q => filter p (reading r q)
  | project f q => project f (reading r q)
  | unionAll l r' => unionAll (reading r l) (reading r r')
  | join f l r' => join f (reading r l) (reading r r')
  | empty => empty

/-- The sources of delta terms: each source's old and new versions and its change, and no rows. -/
def termEnv {β : Type} (old new d : σ → List β) : Read × σ → List β
  | (.old, s) => old s
  | (.new, s) => new s
  | (.change, s) => d s
  | (.none, _) => []

omit [DecidableEq α] in
/--
The delta as bag queries, one per source scan: the query with that scan reading its source's
change, the scans of the other side of each join it is in reading the new version (right side) or
the old version (left side), and those of the other side of each `union all` no rows.
-/
def terms : JQuery σ α → List (JQuery (Read × σ) α)
  | scan s => [scan (.change, s)]
  | filter p q => (terms q).map (filter p)
  | project f q => (terms q).map (project f)
  | unionAll l r =>
    (terms l).map (fun t => unionAll t (reading .none r)) ++
      (terms r).map (fun t => unionAll (reading .none l) t)
  | join f l r =>
    (terms l).map (fun t => join f t (reading .new r)) ++
      (terms r).map (fun t => join f (reading .old l) t)
  | empty => []

omit [DecidableEq α] in
private theorem evalZ_reading (env : Read × σ → ZSet α) (r : Read) (q : JQuery σ α) :
    evalZ env (reading r q) = evalZ (fun s => env (r, s)) q := by
  induction q with
  | scan s => rfl
  | filter p q ih => simp only [reading, evalZ, ih]
  | project f q ih => simp only [reading, evalZ, ih]
  | unionAll l r' ihl ihr => simp only [reading, evalZ, ihl, ihr]
  | join f l r' ihl ihr => simp only [reading, evalZ, ihl, ihr]
  | empty => rfl

omit [DecidableEq α] in
/-- The Z-set sources of delta terms. -/
def termEnvZ (old new d : σ → ZSet α) : Read × σ → ZSet α
  | (.old, s) => old s
  | (.new, s) => new s
  | (.change, s) => d s
  | (.none, _) => []

private theorem weight_flatMap_joinZ_right (f : α → α → Option α) (b : α) (x : ZSet α)
    (ts : List (JQuery (Read × σ) α)) (g : JQuery (Read × σ) α → ZSet α) :
    weight b (ts.flatMap fun t => joinZ f x (g t)) = weight b (joinZ f x (ts.flatMap g)) := by
  induction ts with
  | nil => simp [joinZ_nil_right, weight]
  | cons t ts ih =>
    simp only [List.flatMap_cons, weight_append, ih, weight_joinZ_append_right]

/-- The terms together are the change of the query. -/
theorem terms_correct (old new d : σ → ZSet α) (q : JQuery σ α) :
    ZEq ((terms q).flatMap (evalZ (termEnvZ old new d))) (delta old new d q) := by
  induction q with
  | scan s => intro b; simp [terms, evalZ, delta, termEnvZ]
  | filter p q ih =>
    intro b
    simp only [terms, delta, List.flatMap_map, evalZ]
    rw [← List.filter_flatMap, weight_filter, weight_filter, ih b]
  | project f q ih =>
    intro b
    simp only [terms, delta, List.flatMap_map, evalZ]
    rw [← List.map_flatMap, ih.map f b]
  | unionAll l r ihl ihr =>
    intro b
    have hn : (fun s => termEnvZ old new d (Read.none, s)) = fun _ => ([] : ZSet α) := rfl
    simp only [terms, delta, List.flatMap_append, List.flatMap_map, evalZ, evalZ_reading, hn,
      evalZ_none, List.append_nil, List.nil_append, weight_append]
    have hl := ihl b
    have hr := ihr b
    exact hl ▸ hr ▸ rfl
  | join f l r ihl ihr =>
    intro b
    have ho : (fun s => termEnvZ old new d (Read.old, s)) = old := rfl
    have hw : (fun s => termEnvZ old new d (Read.new, s)) = new := rfl
    simp only [terms, delta, List.flatMap_append, List.flatMap_map, evalZ, evalZ_reading, ho, hw,
      weight_append]
    have hl : (terms l).flatMap (fun t => joinZ f (evalZ (termEnvZ old new d) t) (evalZ new r)) =
        joinZ f ((terms l).flatMap (evalZ (termEnvZ old new d))) (evalZ new r) := by
      simp [joinZ, List.flatMap_assoc]
    rw [hl, weight_flatMap_joinZ_right, ZEq.joinZ_left f _ ihl b, ZEq.joinZ_right f _ ihr b]
  | empty => intro b; rfl

end JQuery

section Refresh

open JQuery

variable {σ α : Type} [DecidableEq α]

omit [DecidableEq α] in
private theorem termEnvZ_ofBag (old new d : σ → List α) :
    termEnvZ (fun s => ofBag (old s)) (fun s => ofBag (new s)) (fun s => ofBag (d s)) =
      fun n => ofBag (termEnv old new d n) := by
  funext n; obtain ⟨r, s⟩ := n; cases r <;> rfl

/-- The rows a list of bag queries gives together. -/
def evalAll (env : Read × σ → List α) (ts : List (JQuery (Read × σ) α)) : List α :=
  ts.flatMap (eval env)

omit [DecidableEq α] in
private theorem flatMap_evalZ_ofBag (env : Read × σ → List α) (ts : List (JQuery (Read × σ) α)) :
    ts.flatMap (evalZ fun n => ofBag (env n)) = ofBag (ts.flatMap (eval env)) := by
  induction ts with
  | nil => rfl
  | cons t ts ih =>
    rw [List.flatMap_cons, List.flatMap_cons, ih, evalZ_ofBag]
    simp [ofBag]

private theorem weight_terms_bag (old new d : σ → List α) (q : JQuery σ α) (b : α) :
    weight b ((terms q).flatMap (evalZ (termEnvZ (fun s => ofBag (old s))
      (fun s => ofBag (new s)) (fun s => ofBag (d s))))) =
      (evalAll (termEnv old new d) (terms q)).count b := by
  rw [termEnvZ_ofBag, flatMap_evalZ_ofBag, weight_ofBag, evalAll]

/--
An incremental refresh of a query with inner joins equals a full rebuild. Each source's old rows
are its kept and retired rows, and its new rows its kept and added rows. The build runs every delta
term over the old and new sources with the added rows as the change (`plus`) and again with the
retired rows (`minus`), and applies `plus` minus `minus` to a table holding the query's old result:
the apply succeeds and the table then holds the query's new result.
-/
theorem join_refresh_correct (q : JQuery σ α) (old new kept added retired : σ → List α)
    (hold : ∀ s, (old s).Perm (kept s ++ retired s))
    (hnew : ∀ s, (new s).Perm (kept s ++ added s)) (t : List α)
    (ht : ∀ b, t.count b = (eval old q).count b) :
    ∃ t', apply t (change (evalAll (termEnv old new added) (terms q))
        (evalAll (termEnv old new retired) (terms q))) = some t' ∧
      ∀ b, t'.count b = (eval new q).count b := by
  let eo := fun s => ofBag (old s)
  let en := fun s => ofBag (new s)
  let d := fun s => change (added s) (retired s)
  have hsrc : ∀ s, ZEq (en s) (eo s ++ d s) := fun s b => by
    simp only [en, eo, d, change, weight_append, weight_neg, weight_ofBag]
    rw [(hnew s).count_eq, (hold s).count_eq, List.count_append, List.count_append]
    omega
  -- The weight of each row of the applied change is that of the delta
  have hd : ∀ b, weight b (change (evalAll (termEnv old new added) (terms q))
      (evalAll (termEnv old new retired) (terms q))) = weight b (delta eo en d q) := fun b => by
    have ha := delta_add eo en (fun s => ofBag (added s)) (fun s => neg (ofBag (retired s))) q b
    have hn := delta_neg eo en (fun s => ofBag (retired s)) q b
    have tp := terms_correct eo en (fun s => ofBag (added s)) q b
    have tm := terms_correct eo en (fun s => ofBag (retired s)) q b
    rw [weight_terms_bag] at tp tm
    simp only [change, weight_append, weight_neg, weight_ofBag, d] at ha hn ⊢
    rw [ha, hn, ← tp, ← tm]
  have hc : ∀ b, ((eval new q).count b : Int) =
      (eval old q).count b + weight b (delta eo en d q) := fun b => by
    have := JQuery.delta_correct eo en d hsrc q b
    rw [evalZ_ofBag, evalZ_ofBag, weight_append, weight_ofBag, weight_ofBag] at this
    exact this
  have hs := apply_some t _ (fun b => by rw [ht b, hd b, ← hc b]; omega)
  obtain ⟨t', ht'⟩ := Option.isSome_iff_exists.mp hs
  refine ⟨t', ht', fun b => ?_⟩
  have := apply_count _ _ _ ht' b
  rw [ht b, hd b, ← hc b] at this
  omega

end Refresh

end Wvlet.Incremental
