/-
Licensed under the Apache License, Version 2.0.

The delta rules of inner and left outer joins (DBSP, VLDB '23), as `wvlet build` refreshes
`materialized: 'incremental'` models whose query joins its sources.

A query here (`JQuery`) adds joins to the linear operators of `ZSet.lean`: `join f l r` pairs every
row of `l` with every row of `r` and keeps `f a b` when it is some row, so `f` holds both the join
condition and the joined row. Over Z-sets a joined row's weight is the product of its inputs'
weights (`joinZ`). A join is bilinear, not linear, so its change needs the other side:

  Δ(L ⋈ R) = ΔL ⋈ R_new + L_old ⋈ ΔR

with L and R the integrated inputs (DBSP's I): the sources at the version the model last read
(`old`) and at the one the build reads (`new`), both L-Store versions (`delta`).

`leftJoin f pad l r` also keeps each row `a` of `l` without a match, as `pad a` (`leftZ`). It is
linear in `l`, as each left row's output depends on that row and `r` only, but not in `r`: the first
match of a left row removes its padded row. Its change over the right side is the difference of the
two joins of the old left side:

  Δ(L ⟕ R) = ΔL ⟕ R_new + (L_old ⟕ R_new − L_old ⟕ R_old)

A left row that matches no row of ΔR gives the same rows in both joins, so the build reads only the
left rows that may match one (`leftJoin_restrict`); keeping more of them is always correct.

`delta_correct`: the query's new result is its old result plus `delta`, for any nesting of these
joins, self-joins (the same source scanned twice), and the linear operators around them. Rows are
compared by weight (`ZEq`), as entries of the same row may split or merge.

The build runs `delta` as a list of ordinary bag queries, each added or subtracted (`terms`). A scan
gives two terms, over its source's added rows (`inserted`, added) and over its retired rows
(`deleted`, subtracted). In a term over one scan, the scans of a join's right side read the new
version, those of its left side the old version, and those of the other side of a `union all` no
rows. A left join adds the two joins of its old left side (`terms_correct`). The build runs the
added terms and the subtracted ones, and applies the difference by whole-row match.
`join_refresh_correct`: the refreshed table equals a full rebuild, and the apply never fails.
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

section LeftJoin

variable {α : Type} [DecidableEq α]

/-- How many rows of `y` match row `a`, by weight. -/
def matched (f : α → α → Option α) (y : ZSet α) (a : α) : Int :=
  sumBy (fun c => if (f a c).isSome then 1 else 0) y

/-- Row `a` of weight `w` left-joined with the entries of `y`: `pad a` when none matches. -/
def leftRow (f : α → α → Option α) (pad : α → α) (a : α) (w : Int) (y : ZSet α) : ZSet α :=
  joinRow f a w y ++ if matched f y a = 0 then [(pad a, w)] else []

/-- The left outer join of two Z-sets. -/
def leftZ (f : α → α → Option α) (pad : α → α) (x y : ZSet α) : ZSet α :=
  x.flatMap fun e => leftRow f pad e.1 e.2 y

/-- How many times row `a` left-joined with `y` gives row `b`, by weight. -/
def leftHits (f : α → α → Option α) (pad : α → α) (b : α) (y : ZSet α) (a : α) : Int :=
  hits f b y a + if matched f y a = 0 then (if pad a = b then 1 else 0) else 0

theorem weight_leftZ (f : α → α → Option α) (pad : α → α) (b : α) (x y : ZSet α) :
    weight b (leftZ f pad x y) = sumBy (leftHits f pad b y) x := by
  induction x with
  | nil => rfl
  | cons e x ih =>
    obtain ⟨a, w⟩ := e
    simp only [leftZ, List.flatMap_cons, weight_append, sumBy] at ih ⊢
    rw [ih]
    simp only [leftRow, weight_append, weight_joinRow, leftHits]
    by_cases hm : matched f y a = 0
    · by_cases hp : pad a = b <;> simp [hm, hp, weight, Int.mul_add]
    · simp [hm, weight]

omit [DecidableEq α] in
theorem leftZ_append_left (f : α → α → Option α) (pad : α → α) (x x' y : ZSet α) :
    leftZ f pad (x ++ x') y = leftZ f pad x y ++ leftZ f pad x' y := by
  simp [leftZ, List.flatMap_append]

theorem weight_leftZ_neg_left (f : α → α → Option α) (pad : α → α) (b : α) (x y : ZSet α) :
    weight b (leftZ f pad (neg x) y) = - weight b (leftZ f pad x y) := by
  simp only [weight_leftZ, sumBy_neg]

theorem ZEq.leftZ_left (f : α → α → Option α) (pad : α → α) {x x' : ZSet α} (y : ZSet α)
    (h : ZEq x x') : ZEq (leftZ f pad x y) (leftZ f pad x' y) := fun b => by
  rw [weight_leftZ, weight_leftZ, sumBy_congr _ h]

theorem ZEq.leftZ_right (f : α → α → Option α) (pad : α → α) (x : ZSet α) {y y' : ZSet α}
    (h : ZEq y y') : ZEq (leftZ f pad x y) (leftZ f pad x y') := fun b => by
  rw [weight_leftZ, weight_leftZ]
  refine sumBy_congr_fn _ _ x fun a => ?_
  have hh : hits f b y a = hits f b y' a := sumBy_congr _ h
  have hm : matched f y a = matched f y' a := sumBy_congr _ h
  simp only [leftHits, hh, hm]

omit [DecidableEq α] in
private theorem matched_ofBag (f : α → α → Option α) (a : α) (ys : List α) :
    matched f (ofBag ys) a = (ys.filterMap (f a)).length := by
  induction ys with
  | nil => rfl
  | cons c ys ih =>
    simp only [matched, ofBag, List.map_cons, sumBy, List.filterMap_cons] at ih ⊢
    rw [ih]
    cases f a c <;> simp; omega

/-- The rows of row `a` left-joined with a bag. -/
def leftRows (f : α → α → Option α) (pad : α → α) (ys : List α) (a : α) : List α :=
  if (ys.filterMap (f a)).isEmpty then [pad a] else ys.filterMap (f a)

omit [DecidableEq α] in
/-- Left-joining bags gives the bag of joined and padded rows. -/
theorem leftZ_ofBag (f : α → α → Option α) (pad : α → α) (xs ys : List α) :
    leftZ f pad (ofBag xs) (ofBag ys) = ofBag (xs.flatMap (leftRows f pad ys)) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
    have e : ofBag (a :: xs) = (a, 1) :: ofBag xs := rfl
    have hr : leftRow f pad a 1 (ofBag ys) = ofBag (leftRows f pad ys a) := by
      simp only [leftRow, joinRow_ofBag, matched_ofBag, leftRows]
      cases h : ys.filterMap (f a) with
      | nil => simp [ofBag]
      | cons c l => simp; omega
    rw [e, leftZ, List.flatMap_cons, ← leftZ, ih, hr, List.flatMap_cons]
    simp [ofBag]

/--
The rows that a changed right side leaves alone: when every left row outside `p` matches no row of
the change `dy`, the two joins of the left rows in `p` differ as the joins of all left rows do.
-/
theorem leftJoin_restrict (f : α → α → Option α) (pad : α → α) (x yo yn dy : ZSet α)
    (hy : ZEq yn (yo ++ dy)) (p : α → Bool)
    (hp : ∀ a, p a = false → ∀ e ∈ dy, f a e.1 = none) :
    ZEq (leftZ f pad (x.filter fun e => p e.1) yn ++
        neg (leftZ f pad (x.filter fun e => p e.1) yo))
      (leftZ f pad x yn ++ neg (leftZ f pad x yo)) := by
  intro b
  have zero : ∀ (g : α → Int), (∀ e ∈ dy, g e.1 = 0) → sumBy g dy = 0 := by
    intro g
    induction dy with
    | nil => intro _; rfl
    | cons e z ih =>
      intro h
      obtain ⟨c, w⟩ := e
      have h0 := h (c, w) (by simp)
      have hz : sumBy g z = 0 := by
        clear ih hp hy
        induction z with
        | nil => rfl
        | cons e' z' ih' =>
          obtain ⟨c', w'⟩ := e'
          have h1 := h (c', w') (by simp)
          simp only at h1
          simp only [sumBy, h1]
          rw [ih' (fun e he => h e (by
            simp only [List.mem_cons] at he ⊢; rcases he with he | he <;> simp [he]))]
          simp
      simp only at h0
      simp [sumBy, h0, hz]
  have same : ∀ a, p a = false → leftHits f pad b yn a = leftHits f pad b yo a := by
    intro a ha
    have hn := hp a ha
    have hh : hits f b yn a = hits f b yo a := by
      simp only [hits]
      rw [sumBy_congr _ hy, sumBy_append, zero _ (fun e he => by simp [hn e he])]; simp
    have hm : matched f yn a = matched f yo a := by
      simp only [matched]
      rw [sumBy_congr _ hy, sumBy_append, zero _ (fun e he => by simp [hn e he])]; simp
    simp only [leftHits, hh, hm]
  simp only [weight_append, weight_neg, weight_leftZ]
  induction x with
  | nil => rfl
  | cons e x ih =>
    obtain ⟨a, w⟩ := e
    by_cases ha : p a
    · simp only [List.filter_cons, ha, ↓reduceIte, sumBy]; omega
    · have := same a (by simpa using ha)
      simp only [List.filter_cons, ha, Bool.false_eq_true, ↓reduceIte, sumBy, this]; omega

end LeftJoin

/-- Queries of linear operators and inner and left joins over sources named by `σ`. -/
inductive JQuery (σ α : Type) where
  | scan (s : σ)
  | filter (p : α → Bool) (q : JQuery σ α)
  | project (f : α → α) (q : JQuery σ α)
  | unionAll (l r : JQuery σ α)
  /-- The inner join: `f a b` is the joined row when `a` and `b` match. -/
  | join (f : α → α → Option α) (l r : JQuery σ α)
  /-- The left outer join: `pad a` is the row of a left row `a` without a match. -/
  | leftJoin (f : α → α → Option α) (pad : α → α) (l r : JQuery σ α)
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
  | leftJoin f pad l r => (eval env l).flatMap (leftRows f pad (eval env r))
  | empty => []

omit [DecidableEq α] in
/-- The query over Z-sets. -/
def evalZ (env : σ → ZSet α) : JQuery σ α → ZSet α
  | scan s => env s
  | filter p q => (evalZ env q).filter fun e => p e.1
  | project f q => (evalZ env q).map fun e => (f e.1, e.2)
  | unionAll l r => evalZ env l ++ evalZ env r
  | join f l r => joinZ f (evalZ env l) (evalZ env r)
  | leftJoin f pad l r => leftZ f pad (evalZ env l) (evalZ env r)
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
  | leftJoin f pad l r ihl ihr => simp only [evalZ, eval]; rw [ihl, ihr, leftZ_ofBag]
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
  | leftJoin f pad l r ihl ihr =>
    exact (ZEq.leftZ_left f pad _ ihl).trans (ZEq.leftZ_right f pad _ ihr)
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
  | leftJoin f pad l r ihl ihr => simp [evalZ, ihl, ihr, leftZ]
  | empty => rfl

omit [DecidableEq α] in
/--
The change of the query (DBSP's Q^Δ, derived operator by operator with the chain rule), given the
sources at the old version `eo`, at the new version `en`, and their changes `d`. Linear operators
pass the change through; an inner join is bilinear: Δ(L ⋈ R) = ΔL ⋈ R_new + L_old ⋈ ΔR; a left join
is linear in its left side, and its right side's change is the difference of two joins of L_old.
-/
def delta (eo en d : σ → ZSet α) : JQuery σ α → ZSet α
  | scan s => d s
  | filter p q => (delta eo en d q).filter fun e => p e.1
  | project f q => (delta eo en d q).map fun e => (f e.1, e.2)
  | unionAll l r => delta eo en d l ++ delta eo en d r
  | join f l r => joinZ f (delta eo en d l) (evalZ en r) ++ joinZ f (evalZ eo l) (delta eo en d r)
  | leftJoin f pad l r => leftZ f pad (delta eo en d l) (evalZ en r) ++
      (leftZ f pad (evalZ eo l) (evalZ en r) ++ neg (leftZ f pad (evalZ eo l) (evalZ eo r)))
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
  | leftJoin f pad l r ihl _ =>
    intro b
    have hl := ZEq.leftZ_left f pad (evalZ en r) ihl b
    simp only [evalZ, delta, weight_append, weight_neg] at hl ⊢
    rw [hl, leftZ_append_left, weight_append]
    omega
  | empty => intro b; rfl

/-! ### The delta as bag queries -/

/--
What a scan of a delta term reads: its source's old or new version, the rows its change inserted or
deleted, or no rows.
-/
inductive Read where
  | old
  | new
  | inserted
  | deleted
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
  | leftJoin f pad l r' => leftJoin f pad (reading r l) (reading r r')
  | empty => empty

/-- The sources of delta terms: each source's versions and changed rows, and no rows. -/
def termEnv {β : Type} (old new ins del : σ → List β) : Read × σ → List β
  | (.old, s) => old s
  | (.new, s) => new s
  | (.inserted, s) => ins s
  | (.deleted, s) => del s
  | (.none, _) => []

/-- A term with its sign: added (`true`) or subtracted. -/
abbrev Term (σ α : Type) := Bool × JQuery (Read × σ) α

omit [DecidableEq α] in
/--
The delta as signed bag queries. Each source scan gives one over the rows its change inserted, added,
and one over the rows it deleted, subtracted: the query with that scan reading them, the scans of
the other side of each join it is in reading the new version (right side) or the old version (left
side), and those of the other side of each `union all` no rows. A left join passes on the terms of
its left side only, and adds the join of its old left side with its new right side minus the join
with its old right side.
-/
def terms : JQuery σ α → List (Term σ α)
  | scan s => [(true, scan (.inserted, s)), (false, scan (.deleted, s))]
  | filter p q => (terms q).map fun t => (t.1, filter p t.2)
  | project f q => (terms q).map fun t => (t.1, project f t.2)
  | unionAll l r =>
    (terms l).map (fun t => (t.1, unionAll t.2 (reading .none r))) ++
      (terms r).map (fun t => (t.1, unionAll (reading .none l) t.2))
  | join f l r =>
    (terms l).map (fun t => (t.1, join f t.2 (reading .new r))) ++
      (terms r).map (fun t => (t.1, join f (reading .old l) t.2))
  | leftJoin f pad l r =>
    (terms l).map (fun t => (t.1, leftJoin f pad t.2 (reading .new r))) ++
      [(true, leftJoin f pad (reading .old l) (reading .new r)),
       (false, leftJoin f pad (reading .old l) (reading .old r))]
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
  | leftJoin f pad l r' ihl ihr => simp only [reading, evalZ, ihl, ihr]
  | empty => rfl

omit [DecidableEq α] in
/-- The Z-set sources of delta terms. -/
def termEnvZ (old new ins del : σ → ZSet α) : Read × σ → ZSet α
  | (.old, s) => old s
  | (.new, s) => new s
  | (.inserted, s) => ins s
  | (.deleted, s) => del s
  | (.none, _) => []

omit [DecidableEq α] in
/-- A Z-set added or subtracted. -/
def signed (plus : Bool) (z : ZSet α) : ZSet α := if plus then z else neg z

omit [DecidableEq α] in
/-- The sum of signed terms. -/
def evalTerms (env : Read × σ → ZSet α) (ts : List (Term σ α)) : ZSet α :=
  ts.flatMap fun t => signed t.1 (evalZ env t.2)

theorem weight_signed (b : α) (p : Bool) (z : ZSet α) :
    weight b (signed p z) = if p then weight b z else - weight b z := by
  cases p <;> simp [signed, weight_neg]

/-- An operator that keeps sums and negation of Z-sets, by weight. -/
private structure Linear (g : ZSet α → ZSet α) : Prop where
  nil : ∀ b, weight b (g []) = 0
  add : ∀ b x y, weight b (g (x ++ y)) = weight b (g x) + weight b (g y)
  neg : ∀ b x, weight b (g (neg x)) = - weight b (g x)

/-- A linear operator of each term sums to the operator of the terms' sum. -/
private theorem weight_terms_linear {g : ZSet α → ZSet α} (hg : Linear g)
    (env : Read × σ → ZSet α) (b : α) (ts : List (Term σ α)) :
    weight b (ts.flatMap fun t => signed t.1 (g (evalZ env t.2))) =
      weight b (g (evalTerms env ts)) := by
  induction ts with
  | nil => simp [evalTerms, weight, hg.nil]
  | cons t ts ih =>
    simp only [evalTerms, List.flatMap_cons, weight_append, hg.add] at ih ⊢
    rw [ih, weight_signed]
    cases t.1 <;> simp [signed, hg.neg]

private theorem linear_filter (p : α → Bool) :
    Linear (fun z : ZSet α => z.filter fun e => p e.1) where
  nil _ := rfl
  add b x y := by simp only [weight_filter, weight_append]; split <;> simp
  neg b x := by simp only [weight_filter, weight_neg]; split <;> simp

private theorem linear_map (f : α → α) : Linear (fun z : ZSet α => z.map fun e => (f e.1, e.2)) where
  nil _ := rfl
  add b x y := by rw [List.map_append, weight_append]
  neg b x := by simp only [weight_map, sumBy_neg]

private theorem linear_id : Linear (fun z : ZSet α => z) where
  nil _ := rfl
  add b x y := weight_append b x y
  neg b x := weight_neg b x

private theorem linear_join_left (f : α → α → Option α) (y : ZSet α) :
    Linear (fun x => joinZ f x y) where
  nil _ := rfl
  add b x x' := by simp only [joinZ_append_left, weight_append]
  neg b x := weight_joinZ_neg_left f b x y

private theorem linear_join_right (f : α → α → Option α) (x : ZSet α) :
    Linear (fun y => joinZ f x y) where
  nil _ := by simp only [joinZ_nil_right, weight]
  add b y y' := weight_joinZ_append_right f b x y y'
  neg b y := weight_joinZ_neg_right f b x y

private theorem linear_leftJoin (f : α → α → Option α) (pad : α → α) (y : ZSet α) :
    Linear (fun x => leftZ f pad x y) where
  nil _ := rfl
  add b x x' := by simp only [leftZ_append_left, weight_append]
  neg b x := weight_leftZ_neg_left f pad b x y

/-- The terms together are the change of the query. -/
theorem terms_correct (old new ins del : σ → ZSet α) (q : JQuery σ α) :
    ZEq (evalTerms (termEnvZ old new ins del) (terms q))
      (delta old new (fun s => ins s ++ neg (del s)) q) := by
  have hn : (fun s => termEnvZ old new ins del (Read.none, s)) = fun _ => ([] : ZSet α) := rfl
  have ho : (fun s => termEnvZ old new ins del (Read.old, s)) = old := rfl
  have hw : (fun s => termEnvZ old new ins del (Read.new, s)) = new := rfl
  induction q with
  | scan s => intro b; simp [terms, evalTerms, evalZ, delta, termEnvZ, signed]
  | filter p q ih =>
    intro b
    simp only [terms, evalTerms, List.flatMap_map, evalZ, delta]
    rw [weight_terms_linear (linear_filter p)]
    exact ih.filter p b
  | project f q ih =>
    intro b
    simp only [terms, evalTerms, List.flatMap_map, evalZ, delta]
    rw [weight_terms_linear (linear_map f)]
    exact ih.map f b
  | unionAll l r ihl ihr =>
    intro b
    simp only [terms, evalTerms, List.flatMap_append, List.flatMap_map, evalZ, evalZ_reading, hn,
      evalZ_none, List.append_nil, List.nil_append, weight_append, delta]
    have hl := ihl b
    have hr := ihr b
    simp only [evalTerms] at hl hr
    rw [hl, hr]
  | join f l r ihl ihr =>
    intro b
    simp only [terms, evalTerms, List.flatMap_append, List.flatMap_map, evalZ, evalZ_reading, ho,
      hw, weight_append, delta]
    rw [weight_terms_linear (linear_join_left f _), weight_terms_linear (linear_join_right f _),
      ZEq.joinZ_left f _ ihl b, ZEq.joinZ_right f _ ihr b]
  | leftJoin f pad l r ihl _ =>
    intro b
    simp only [terms, evalTerms, List.flatMap_append, List.flatMap_map, evalZ, evalZ_reading, hw,
      weight_append, delta]
    rw [weight_terms_linear (linear_leftJoin f pad _), ZEq.leftZ_left f pad _ ihl b]
    simp [evalZ, evalZ_reading, ho, hw, signed, weight_append]
  | empty => intro b; rfl

end JQuery

section Refresh

open JQuery

variable {σ α : Type} [DecidableEq α]

omit [DecidableEq α] in
private theorem termEnvZ_ofBag (old new ins del : σ → List α) :
    termEnvZ (fun s => ofBag (old s)) (fun s => ofBag (new s)) (fun s => ofBag (ins s))
      (fun s => ofBag (del s)) = fun n => ofBag (termEnv old new ins del n) := by
  funext n; obtain ⟨r, s⟩ := n; cases r <;> rfl

/-- The rows the terms of one sign give together: the added ones, or the subtracted ones. -/
def evalSide (env : Read × σ → List α) (plus : Bool) (ts : List (Term σ α)) : List α :=
  (ts.filter fun t => t.1 == plus).flatMap fun t => eval env t.2

/-- The added terms' rows minus the subtracted terms' rows are the terms' sum. -/
private theorem weight_sides (env : Read × σ → List α) (ts : List (Term σ α)) (b : α) :
    weight b (change (evalSide env true ts) (evalSide env false ts)) =
      weight b (evalTerms (fun n => ofBag (env n)) ts) := by
  simp only [change, weight_append, weight_neg, weight_ofBag]
  induction ts with
  | nil => simp [evalSide, evalTerms, weight]
  | cons t ts ih =>
    obtain ⟨p, q⟩ := t
    simp only [evalSide, evalTerms, List.flatMap_cons, weight_append, weight_signed,
      evalZ_ofBag, weight_ofBag] at ih ⊢
    cases p <;> simp [List.count_append] at ih ⊢ <;> omega

/--
An incremental refresh of a query with joins equals a full rebuild. Each source's old rows are its
kept and retired rows, and its new rows its kept and added rows. The build runs the added delta
terms and the subtracted ones over the old and new sources and their added and retired rows, and
applies the difference to a table holding the query's old result: the apply succeeds and the table
then holds the query's new result.
-/
theorem join_refresh_correct (q : JQuery σ α) (old new kept added retired : σ → List α)
    (hold : ∀ s, (old s).Perm (kept s ++ retired s))
    (hnew : ∀ s, (new s).Perm (kept s ++ added s)) (t : List α)
    (ht : ∀ b, t.count b = (eval old q).count b) :
    ∃ t', apply t (change (evalSide (termEnv old new added retired) true (terms q))
        (evalSide (termEnv old new added retired) false (terms q))) = some t' ∧
      ∀ b, t'.count b = (eval new q).count b := by
  let eo := fun s => ofBag (old s)
  let en := fun s => ofBag (new s)
  let d := fun s => ofBag (added s) ++ neg (ofBag (retired s))
  have hsrc : ∀ s, ZEq (en s) (eo s ++ d s) := fun s b => by
    simp only [en, eo, d, weight_append, weight_neg, weight_ofBag]
    rw [(hnew s).count_eq, (hold s).count_eq, List.count_append, List.count_append]
    omega
  -- The weight of each row of the applied change is that of the delta
  have hd : ∀ b, weight b (change (evalSide (termEnv old new added retired) true (terms q))
      (evalSide (termEnv old new added retired) false (terms q))) =
        weight b (delta eo en d q) := fun b => by
    rw [weight_sides, ← termEnvZ_ofBag]
    exact terms_correct eo en _ _ q b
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

/--
A rebuild that applies its difference: the new result minus the table's rows, applied to the table,
gives the new result, whatever the query. Its difference is the change that models reading the table
in the same build take.
-/
theorem rebuild_diff_correct (t new : List α) :
    ∃ t', apply t (change new t) = some t' ∧ ∀ b, t'.count b = new.count b := by
  have hw : ∀ b, (t.count b : Int) + weight b (change new t) = new.count b := fun b => by
    simp only [change, weight_append, weight_neg, weight_ofBag]; omega
  obtain ⟨t', ht'⟩ := Option.isSome_iff_exists.mp
    (apply_some t (change new t) (fun b => by rw [hw b]; omega))
  refine ⟨t', ht', fun b => ?_⟩
  have := apply_count _ _ _ ht' b
  rw [hw b] at this
  omega

end Refresh

end Wvlet.Incremental
