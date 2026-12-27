/-
Licensed under the Apache License, Version 2.0.

Which side of a join a hot bucket may split on (`design/distributed.md`, Re-planning). A split
gives each consumer of a bucket some of one input's rows (the chunks, one per consumer; by
`Replan.one_consumer` they partition the bucket's rows) and the other input's rows whole. The
join's result is then the union of each consumer's join of its chunk with the other side. Rows
are their join keys; an output row is a pair of optional rows (`none`: no match).

- `splitOk k s`: kind `k` may split on side `s`: the left side of inner, left, semi, anti, and
  cross joins; the right side of inner, right, right semi, right anti, and cross joins.
- `split_ok`: under `splitOk`, the consumers' results together are the join's rows (a
  permutation), whatever the chunks.
- `unsafe_split_changes_rows`: for every other kind and side, some split adds or drops rows: a
  copied row without a match (left join split on the right) or with a match in several chunks
  (semi join split on the right) is emitted once per consumer.
-/
namespace Wvlet.Exchange.SplitJoin

inductive Kind where
  | inner | left | right | full | semi | anti | cross | rightSemi | rightAnti
  deriving DecidableEq, Repr

inductive Side where
  | left | right
  deriving DecidableEq, Repr

abbrev Row := Option Nat × Option Nat

/-- The pairs of `l` with its matches in `R`. -/
def matchL (R : List Nat) (l : Nat) : List Row :=
  R.flatMap fun r => if l = r then [(some l, some r)] else []

/-- The pairs of `r` with its matches in `L`. -/
def matchR (L : List Nat) (r : Nat) : List Row :=
  L.flatMap fun l => if l = r then [(some l, some r)] else []

def unmatchedL (R : List Nat) (l : Nat) : List Row := if R.contains l then [] else [(some l, none)]

def unmatchedR (L : List Nat) (r : Nat) : List Row := if L.contains r then [] else [(none, some r)]

def join : Kind → List Nat → List Nat → List Row
  | .inner, L, R => L.flatMap (matchL R)
  | .cross, L, R => L.flatMap fun l => R.flatMap fun r => [(some l, some r)]
  | .left, L, R => L.flatMap fun l => matchL R l ++ unmatchedL R l
  | .right, L, R => L.flatMap (matchL R) ++ R.flatMap (unmatchedR L)
  | .full, L, R => L.flatMap (fun l => matchL R l ++ unmatchedL R l) ++ R.flatMap (unmatchedR L)
  | .semi, L, R => L.flatMap fun l => if R.contains l then [(some l, none)] else []
  | .anti, L, R => L.flatMap fun l => if R.contains l then [] else [(some l, none)]
  | .rightSemi, L, R => R.flatMap fun r => if L.contains r then [(none, some r)] else []
  | .rightAnti, L, R => R.flatMap fun r => if L.contains r then [] else [(none, some r)]

def splitOk : Kind → Side → Bool
  | .inner, _ | .cross, _ => true
  | .left, .left | .semi, .left | .anti, .left => true
  | .right, .right | .rightSemi, .right | .rightAnti, .right => true
  | _, _ => false

/-- The join of the whole input: `chunks` on side `s`, `other` on the other side. -/
def whole (k : Kind) (s : Side) (chunks : List (List Nat)) (other : List Nat) : List Row :=
  match s with
  | .left => join k chunks.flatten other
  | .right => join k other chunks.flatten

/-- Each consumer joins its chunk with the whole other side. -/
def split (k : Kind) (s : Side) (chunks : List (List Nat)) (other : List Nat) : List Row :=
  chunks.flatMap fun c =>
    match s with
    | .left => join k c other
    | .right => join k other c

theorem flatMap_flatten {α β : Type} (f : α → List β) (cs : List (List α)) :
    cs.flatMap (fun c => c.flatMap f) = cs.flatten.flatMap f := by
  induction cs with
  | nil => rfl
  | cons c cs ih => simp [List.flatMap_append, ih]

theorem perm_flatMap {α β : Type} {f g : α → List β} (h : ∀ x, (f x).Perm (g x)) (xs : List α) :
    (xs.flatMap f).Perm (xs.flatMap g) := by
  induction xs with
  | nil => exact List.Perm.refl _
  | cons x xs ih => simpa using (h x).append ih

theorem flatMap_append_perm {α β : Type} [DecidableEq β] (A B : α → List β) (xs : List α) :
    (xs.flatMap fun x => A x ++ B x).Perm (xs.flatMap A ++ xs.flatMap B) := by
  induction xs with
  | nil => exact List.Perm.refl _
  | cons x xs ih =>
    simp only [List.flatMap_cons]
    refine List.perm_iff_count.mpr fun y => ?_
    have := List.perm_iff_count.mp ih y
    simp only [List.count_append] at this ⊢
    omega

/-- Nested loops over two lists give the same rows in either order. -/
theorem swap_perm {β : Type} [DecidableEq β] (f : Nat → Nat → List β) (L R : List Nat) :
    (L.flatMap fun l => R.flatMap (f l)).Perm (R.flatMap fun r => L.flatMap fun l => f l r) := by
  induction L with
  | nil => simp
  | cons a L ih =>
    simp only [List.flatMap_cons]
    exact ((List.Perm.refl _).append ih).trans
      (flatMap_append_perm (fun r => f a r) (fun r => L.flatMap fun l => f l r) R).symm

theorem inner_perm (L R : List Nat) :
    (L.flatMap (matchL R)).Perm (R.flatMap (matchR L)) :=
  swap_perm (fun l r => if l = r then [(some l, some r)] else []) L R

theorem cross_perm (L R : List Nat) :
    (L.flatMap fun l => R.flatMap fun r => [((some l, some r) : Row)]).Perm
      (R.flatMap fun r => L.flatMap fun l => [((some l, some r) : Row)]) :=
  swap_perm (fun l r => [((some l, some r) : Row)]) L R

/-- A left-splittable kind is a loop over its left rows, each joined with the whole right. -/
theorem left_loop (k : Kind) (hk : splitOk k .left = true) :
    ∃ g : List Nat → Nat → List Row, ∀ L R, join k L R = L.flatMap (g R) := by
  cases k <;> simp [splitOk] at hk
  · exact ⟨fun R => matchL R, fun _ _ => rfl⟩
  · exact ⟨fun R l => matchL R l ++ unmatchedL R l, fun _ _ => rfl⟩
  · exact ⟨fun R l => if R.contains l then [(some l, none)] else [], fun _ _ => rfl⟩
  · exact ⟨fun R l => if R.contains l then [] else [(some l, none)], fun _ _ => rfl⟩
  · exact ⟨fun R l => R.flatMap fun r => [(some l, some r)], fun _ _ => rfl⟩

/-- A right-splittable kind is, up to order, a loop over its right rows. -/
theorem right_loop (k : Kind) (hk : splitOk k .right = true) :
    ∃ h : List Nat → Nat → List Row, ∀ L R, (join k L R).Perm (R.flatMap (h L)) := by
  cases k <;> simp [splitOk] at hk
  · exact ⟨fun L => matchR L, fun L R => inner_perm L R⟩
  · refine ⟨fun L r => matchR L r ++ unmatchedR L r, fun L R => ?_⟩
    exact ((inner_perm L R).append (List.Perm.refl _)).trans
      (flatMap_append_perm (matchR L) (unmatchedR L) R).symm
  · exact ⟨fun L r => L.flatMap fun l => [(some l, some r)], fun L R => cross_perm L R⟩
  · exact ⟨fun L r => if L.contains r then [(none, some r)] else [], fun _ _ => List.Perm.refl _⟩
  · exact ⟨fun L r => if L.contains r then [] else [(none, some r)], fun _ _ => List.Perm.refl _⟩

/-- Under `splitOk`, the consumers' results together are the join's rows. -/
theorem split_ok (k : Kind) (s : Side) (hk : splitOk k s = true) (chunks : List (List Nat))
    (other : List Nat) : (split k s chunks other).Perm (whole k s chunks other) := by
  cases s with
  | left =>
    obtain ⟨g, hg⟩ := left_loop k hk
    simp only [split, whole, hg]
    rw [flatMap_flatten]
  | right =>
    obtain ⟨h, hh⟩ := right_loop k hk
    simp only [split, whole]
    refine (perm_flatMap (fun c => hh other c) chunks).trans ?_
    rw [flatMap_flatten]
    exact (hh other chunks.flatten).symm

/-- Every other kind and side has a split that changes the number of rows. -/
theorem unsafe_split_changes_rows (k : Kind) (s : Side) (hk : splitOk k s = false) :
    (split k s [[1], [2]] [1]).length ≠ (whole k s [[1], [2]] [1]).length ∨
      (split k s [[1], [1]] [1]).length ≠ (whole k s [[1], [1]] [1]).length := by
  cases k <;> cases s <;> simp [splitOk] at hk <;> decide

end Wvlet.Exchange.SplitJoin
