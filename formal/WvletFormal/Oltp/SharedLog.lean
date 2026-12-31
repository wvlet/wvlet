/-
Licensed under the Apache License, Version 2.0.

What a writer deletes of the log on shared storage, while writers replace each other.

**The archive.** A claim names the kept checkpoints and the pins. The records up to the lowest of
them, the claim's cut, may go. A replaced writer goes on deleting up to the cut of its own last claim.

- `pinned_are_there`: a pin at or above every earlier cut keeps the records after it, for as long as
  the claims name it, whatever the older writers delete.
- `cut_before_claim_loses`: a writer that deletes before it took the claim loses pinned records.

**Old claims** are deleted, too, oldest first. A writer that slept may then find its next number free.

- `claimed_is_newest`: a writer whose next claim was put, and that finds its claim before that still
  there afterwards, has the newest claim.
- `free_number_misleads`: the free number alone doesn't say that.
-/

namespace Wvlet.Oltp.SharedLog

/-- `floor` is the highest cut of any claim so far, `cut e` that of writer e's last claim. The archive
has the records after `low`. -/
structure State where
  latest : Nat
  floor : Nat
  last : Nat
  cut : Nat → Nat
  low : Nat

inductive Step where
  | takeover
  /-- Writer e takes a claim whose cut is c. -/
  | claim (e c : Nat)
  /-- Writer e deletes the records through v. -/
  | delete (e v : Nat)
deriving Repr

/-- `claimsFirst` is the rule that a writer deletes only up to the cut of its last claim. -/
def step (claimsFirst : Bool) (s : State) : Step → Option State
  | .takeover =>
    let n := s.latest + 1
    some { s with latest := n, cut := fun e => if e = n then s.last else s.cut e }
  | .claim e c =>
    if e = s.latest then
      some { s with last := c, floor := max s.floor c, cut := fun e' => if e' = e then c else s.cut e' }
    else none
  | .delete e v =>
    if e ≤ s.latest ∧ (claimsFirst = true → v ≤ s.cut e) then some { s with low := max s.low v }
    else none

structure Inv (s : State) : Prop where
  low : s.low ≤ s.floor
  last : s.last ≤ s.floor
  cuts : ∀ e ≤ s.latest, s.cut e ≤ s.floor

theorem step_inv (s s' : State) (a : Step) (hs : Inv s) (h : step true s a = some s') : Inv s' := by
  obtain ⟨hl, ht, hc⟩ := hs
  cases a with
  | takeover =>
    simp only [step, Option.some.injEq] at h
    subst h
    refine ⟨hl, ht, fun e he => ?_⟩
    by_cases hn : e = s.latest + 1
    · simpa [hn] using ht
    · simp only [hn, ite_false]
      exact hc e (by simp only at he; omega)
  | claim e c =>
    simp only [step] at h
    split at h
    · cases h
      refine ⟨by simp only; omega, by simp only; omega, fun e' he' => ?_⟩
      by_cases heq : e' = e
      · simp only [heq, ite_true]; omega
      · simp only [heq, ite_false]
        have := hc e' he'
        omega
    · cases h
  | delete e v =>
    simp only [step] at h
    split at h
    · next hv =>
      cases h
      have h1 := hc e hv.1
      have h2 := hv.2 trivial
      exact ⟨by simp only; omega, ht, hc⟩
    · cases h

def run (claimsFirst : Bool) (s : State) : List Step → State
  | [] => s
  | a :: rest => run claimsFirst ((step claimsFirst s a).getD s) rest

/-- The claims among `as` name a pin at p, so that their cuts are at or below it. -/
def Names (p : Nat) (as : List Step) : Prop := ∀ e c, .claim e c ∈ as → c ≤ p

theorem step_floor (s s' : State) (a : Step) (p : Nat) (hp : s.floor ≤ p) (ha : Names p [a])
    (h : step true s a = some s') : s'.floor ≤ p := by
  cases a with
  | takeover => simp only [step, Option.some.injEq] at h; subst h; exact hp
  | claim e c =>
    have := ha e c (by simp)
    simp only [step] at h
    split at h
    · cases h; simp only; omega
    · cases h
  | delete e v =>
    simp only [step] at h
    split at h
    · cases h; exact hp
    · cases h

/-- From when the pin at p was made, at or above each earlier cut, the records after it stay. -/
theorem pinned_are_there (s : State) (p : Nat) (as : List Step) (hs : Inv s) (hp : s.floor ≤ p)
    (ha : Names p as) : (run true s as).low ≤ p := by
  induction as generalizing s with
  | nil => exact Nat.le_trans hs.low hp
  | cons a rest ih =>
    have hr : Names p rest := fun e c hc => ha e c (List.mem_cons_of_mem _ hc)
    have h1 : Names p [a] := fun e c hc => ha e c (by simp at hc; simp [hc])
    simp only [run]
    cases h : step true s a with
    | none => exact ih s hs hp hr
    | some s' => exact ih s' (step_inv s s' a hs h) (step_floor s s' a p hp h1 h) hr

def init : State := ⟨0, 0, 0, fun _ => 0, 0⟩

theorem init_inv : Inv init := by constructor <;> simp [init]

/-- Writer 0 deletes through 9 for a claim that it can't take any more, and writer 1 has a pin at 5. -/
theorem cut_before_claim_loses :
    let as := [.takeover, .claim 1 5, .claim 0 9, .delete 0 9]
    (run false init as).last = 5 ∧ (run false init as).low = 9 ∧ (run true init as).low = 0 := by
  decide

/-- The claims 1 to `hi` were taken, and those below `lo` are deleted again. -/
structure Claims where
  hi : Nat
  lo : Nat

/-- A number is free when nobody took it, or when its claim was deleted. -/
def isFree (c : Claims) (n : Nat) : Prop := c.hi < n ∨ n < c.lo

/--
A writer has claim n and puts claim n + 1 when the claims are `c`. It reads claim n again later, when
they are `c'`. The code compares what claim n says, since another late writer may have put one there.
-/
theorem claimed_is_newest (c c' : Claims) (n : Nat) (hn : n ≤ c.hi) (hlo : c.lo ≤ c'.lo)
    (hfree : isFree c (n + 1)) (hthere : c'.lo ≤ n) : n = c.hi := by
  unfold isFree at hfree
  omega

theorem free_number_misleads : ∃ c n, n ≤ c.hi ∧ isFree c (n + 1) ∧ n ≠ c.hi :=
  ⟨⟨9, 5⟩, 2, by simp [isFree]⟩

end Wvlet.Oltp.SharedLog
