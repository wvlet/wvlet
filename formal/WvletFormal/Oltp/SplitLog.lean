/-
Licensed under the Apache License, Version 2.0.

A design, not code: how a new writer puts together a log that is split by key range
(plans/2026-12-31-oltp-writes-on-several-machines.md).

Each commit is one part per key range that it writes, and each part names all of them. The log of a
range is a quorum log of its own (`Epoch.lean`), so a new writer finds in each everything that was
durable there, and maybe more. It keeps the versions up to the first one that misses a part.

- `kept_is_whole`: every version that it keeps has all its parts.
- `durable_is_kept`: a version that was durable in all its ranges, as was each one before it, is
  kept. So an acknowledged commit survives, if commits are acknowledged in version order.
- `out_of_order_loses`: acknowledged on its own, a commit after a gap is lost.

`OltpSplitLog.qnt` checks the same rule with several writers, readers, and commits in flight.
-/

namespace Wvlet.Oltp.SplitLog

/-- The ranges that each version writes, by version from 1 on. No version writes nothing. -/
abbrev Touches := Nat → List Nat

/-- Which parts were found: `found r v` is the part of version v in the log of range r. -/
abbrev Found := Nat → Nat → Bool

/-- Some part of the version is there, and so are all that it names. -/
def isWhole (t : Touches) (f : Found) (v : Nat) : Bool :=
  !(t v).isEmpty && (t v).all fun r => f r v

/-- The last version to keep, among the first n: that before the first one that isn't whole. -/
def keep (t : Touches) (f : Found) : Nat → Nat
  | 0 => 0
  | n + 1 => if keep t f n = n ∧ isWhole t f (n + 1) then n + 1 else keep t f n

theorem keep_le (t : Touches) (f : Found) (n : Nat) : keep t f n ≤ n := by
  induction n with
  | zero => simp [keep]
  | succ n ih =>
    simp only [keep]
    split <;> omega

theorem kept_is_whole (t : Touches) (f : Found) (n v : Nat) (h1 : 1 ≤ v) (hv : v ≤ keep t f n) :
    isWhole t f v = true := by
  induction n with
  | zero => simp only [keep] at hv; omega
  | succ n ih =>
    simp only [keep] at hv
    split at hv
    · next h =>
      by_cases heq : v = n + 1
      · exact heq ▸ h.2
      · exact ih (by omega)
    · exact ih hv

/-- What was durable is found, whatever else is. -/
theorem durable_is_kept (t : Touches) (durable found : Found) (n a : Nat) (ha : a ≤ n)
    (hf : ∀ r v, durable r v = true → found r v = true)
    (hd : ∀ v, 1 ≤ v → v ≤ a → isWhole t durable v = true) : a ≤ keep t found n := by
  have whole : ∀ v, 1 ≤ v → v ≤ a → isWhole t found v = true := by
    intro v h1 h2
    have := hd v h1 h2
    simp only [isWhole, Bool.and_eq_true, List.all_eq_true] at this ⊢
    exact ⟨this.1, fun r hr => hf r v (this.2 r hr)⟩
  have all : ∀ m ≤ a, keep t found m = m := by
    intro m hm
    induction m with
    | zero => rfl
    | succ m ih => simp [keep, ih (by omega), whole (m + 1) (by omega) hm]
  have mono : ∀ m, keep t found a ≤ keep t found (a + m) := by
    intro m
    induction m with
    | zero => exact Nat.le_refl _
    | succ m ih =>
      show _ ≤ keep t found (a + m + 1)
      have := keep_le t found (a + m)
      simp only [keep]
      split <;> omega
  have h := mono (n - a)
  rw [all a (Nat.le_refl a), show a + (n - a) = n by omega] at h
  exact h

/-- Version 1 writes range 0 and version 2 range 1. Only range 1 has its part: version 2 goes, too. -/
theorem out_of_order_loses :
    let t : Touches := fun v => if v = 1 then [0] else [1]
    let found : Found := fun r v => r = 1 ∧ v = 2
    isWhole t found 2 = true ∧ keep t found 2 = 0 := by
  decide

end Wvlet.Oltp.SplitLog
