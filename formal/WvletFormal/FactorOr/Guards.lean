/-
Licensed under the Apache License, Version 2.0.

Factoring an `or`, and adding the filters it implies, never makes a condition fail on a row where it
didn't: a cast, a division, or an overflow in a conjunct that an earlier conjunct of its branch
excludes (`kind = 'n' and cast(s as int) > 5`) isn't evaluated, as in `design/sql-semantics.md`.

`Cond.eval` is total, so failures are a separate predicate `fails c x`: `c` raises an error on the
row `x`. A branch is evaluated from left to right and stops at the first conjunct that isn't TRUE,
and an `or` stops at its first branch that is TRUE, as a WHERE's selections do in the engine.
-/
import WvletFormal.FactorOr.Implied

namespace Wvlet.FactorOr

open Wvlet.Algebra
open Wvlet.Rewrite (Value Tri)

/-- Every conjunct is TRUE on the row. -/
def allTrue (x : Row) (b : List Cond) : Bool := b.all fun c => c.holds x

/-- Evaluating the conjuncts from left to right fails on the row. -/
def conjFails (fails : Cond → Row → Bool) (x : Row) : List Cond → Bool
  | [] => false
  | c :: cs => fails c x || (c.holds x && conjFails fails x cs)

/-- Evaluating the branches from left to right fails on the row. -/
def disjFails (fails : Cond → Row → Bool) (x : Row) : List (List Cond) → Bool
  | [] => false
  | b :: bs => conjFails fails x b || (!allTrue x b && disjFails fails x bs)

variable {K : Type} [DecidableEq K] {fails : Cond → Row → Bool} {x : Row}

omit [DecidableEq K] in
/-- The conjuncts taken out fail only where the first branch does. -/
theorem takeOut_fails {common safe : Cond → Bool} (hs : ∀ c, safe c = true → fails c x = false)
    (b : List Cond) (lead : Bool) (h : conjFails fails x (takeOut common safe lead b) = true) :
    lead = true ∧ conjFails fails x b = true := by
  induction b generalizing lead with
  | nil => simp [takeOut, conjFails] at h
  | cons c cs ih =>
    simp only [takeOut] at h
    split at h
    · rename_i hc
      simp only [conjFails, Bool.or_eq_true, Bool.and_eq_true] at h ⊢
      rcases h with h | ⟨hh, h⟩
      · have : safe c = false := by
          cases hsc : safe c
          · rfl
          · simp [hs c hsc] at h
        simp [this] at hc
        exact ⟨hc.2, Or.inl h⟩
      · exact ⟨(ih lead h).1, Or.inr ⟨hh, (ih lead h).2⟩⟩
    · exact absurd (ih false h).1 (by simp)

/-- A branch without conjuncts that are TRUE on the row fails only where the branch does. -/
theorem filter_fails (p : Cond → Bool) (hp : ∀ c, p c = false → c.holds x = true) (b : List Cond)
    (h : conjFails fails x (b.filter p) = true) : conjFails fails x b = true := by
  induction b with
  | nil => simp [conjFails] at h
  | cons c cs ih =>
    simp only [List.filter_cons] at h
    simp only [conjFails, Bool.or_eq_true, Bool.and_eq_true]
    split at h
    · simp only [conjFails, Bool.or_eq_true, Bool.and_eq_true] at h
      exact h.imp id fun ⟨hh, h⟩ => ⟨hh, ih h⟩
    · rename_i hc
      exact Or.inr ⟨hp c (by simpa using hc), ih h⟩

theorem disj_filter_fails (p : Cond → Bool) (hp : ∀ c, p c = false → c.holds x = true)
    (bs : List (List Cond)) (h : disjFails fails x (bs.map (·.filter p)) = true) :
    disjFails fails x bs = true := by
  induction bs with
  | nil => simp [disjFails] at h
  | cons b bs ih =>
    simp only [List.map_cons, disjFails, Bool.or_eq_true, Bool.and_eq_true] at h ⊢
    rcases h with h | ⟨hb, h⟩
    · exact Or.inl (filter_fails p hp b h)
    · refine Or.inr ⟨?_, ih h⟩
      simp only [allTrue, Bool.not_eq_true', List.all_eq_false] at hb ⊢
      obtain ⟨c, hc, hh⟩ := hb
      exact ⟨c, (List.mem_filter.mp hc).1, hh⟩

/-- Factoring adds no failure: where the conjuncts taken out fail, or are all TRUE and the `or` of
the rest fails, the original `or` fails too. -/
theorem factor_fails (key : Cond → K) (safe : Cond → Bool)
    (hs : ∀ c, safe c = true → fails c x = false) (hf : FaithfulOn key x) (hd : List Cond)
    (tl : List (List Cond)) :
    let C := takeOut (isCommon key (hd :: tl)) safe true hd
    let rest := (hd :: tl).map fun b => b.filter fun c => !isTaken key C c
    (conjFails fails x C || (allTrue x C && disjFails fails x rest)) = true →
      disjFails fails x (hd :: tl) = true := by
  intro C rest h
  simp only [Bool.or_eq_true, Bool.and_eq_true] at h
  rcases h with h | ⟨hC, h⟩
  · simp [disjFails, (takeOut_fails hs hd true h).2]
  · refine disj_filter_fails _ (fun c hc => ?_) _ h
    obtain ⟨c', hc', he⟩ := taken_value hf (C := C) (c := c) (by simpa using hc)
    have := List.all_eq_true.mp hC c' hc'
    simpa only [Cond.holds, he] using this

omit [DecidableEq K] in
/-- An implied filter never fails: it has only conjuncts that can't. -/
theorem implied_fails (cols : List Col) (safe : Cond → Bool)
    (hs : ∀ c, safe c = true → fails c x = false) (bs : List (List Cond)) :
    disjFails fails x (bs.map (localConjuncts cols safe)) = false := by
  have conjs : ∀ b : List Cond, conjFails fails x (localConjuncts cols safe b) = false := by
    intro b
    induction b with
    | nil => rfl
    | cons c cs ih =>
      simp only [localConjuncts, List.filter_cons] at ih ⊢
      split
      · rename_i hc
        simp [conjFails, hs c (Bool.and_eq_true_iff.mp hc).2, ih]
      · exact ih
  induction bs with
  | nil => rfl
  | cons b bs ih => simp [disjFails, conjs b, ih]

/-- Taking out every common conjunct, as before, adds a failure: in
`(a = 1 and c) or (a = 2 and c)`, where `c` fails on `a = 3`, the row `a = 3` fails. -/
theorem unguarded_fails :
    let a (n : Int) : Cond := .eq (.col 0) (.lit (.int n))
    let c : Cond := .eq (.col 1) (.lit (.int 0))
    let fails : Cond → Row → Bool := fun d x => decide (d = c) && (a 3).holds x
    let x : Row := fun _ => .int 3
    conjFails fails x [c] = true ∧ disjFails fails x [[a 1, c], [a 2, c]] = false ∧
      factor (K := Cond) id (fun d => decide (d ≠ c)) [[a 1, c], [a 2, c]] = none := by
  decide

end Wvlet.FactorOr
