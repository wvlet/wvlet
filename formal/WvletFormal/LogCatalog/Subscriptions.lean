/-
Licensed under the Apache License, Version 2.0.

Subscriptions of the L-Store catalog (plans/2026-12-16-lstore-changesets-phase3.md): a named cursor
on a branch, the last version its consumer finished. An expiry pass caps the floor of the tables a
live subscription follows at its version, so `changes(t, from: cursor)` reads only kept files.

- `capFloor`: the floor a pass records: the previous floor, or the policy's capped at every cursor
  it read, whichever is later, so floors never move back.
- `cap_keeps`: when the previous floor is at most the cursor, every file a read at a version at or
  after the cursor sees is kept: the read at the cursor and the state after each transaction since,
  which is all `changes` reads. `older_pass_keeps`: cursors only move forward, so a pass that read
  an older record of the subscription keeps those files too, and concurrent passes and advances
  never delete one.
- `stale_read_keeps` / `stale_read_fails`: past `max_lag` a pass puts a stale record, and the
  subscription keeps pinning for one grace period after it. A read that found no stale record when
  it started and ends within a grace period reads only kept files at every pass; a read that starts
  after the record fails.
- `create_sees`: a creator reads the latest retention record `m`, puts its subscription at the
  head, then puts record `m + 1`. Every other record was read by the creator, or its pass read the
  subscriptions after the creator's put. `floors_below`: so, over the records from `m` on, no
  recorded floor passes the subscription's cursor.
-/
import WvletFormal.LogCatalog.Expiry

namespace Wvlet.LogCatalog.Subscriptions

open Wvlet.LogCatalog.PartitionSets
open Wvlet.LogCatalog.Expiry

variable {α : Type}

/-- The floor a pass records: at least `prev`, else the policy floor capped at each cursor. -/
def capFloor (prev policy : Nat) (cursors : List Nat) : Nat :=
  max prev (cursors.foldr min policy)

theorem foldr_min_le (policy : Nat) (cursors : List Nat) (c : Nat) (h : c ∈ cursors) :
    cursors.foldr min policy ≤ c := by
  induction cursors with
  | nil => simp at h
  | cons x xs ih =>
    simp only [List.foldr_cons]
    rcases List.mem_cons.mp h with rfl | h
    · exact Nat.min_le_left _ _
    · exact Nat.le_trans (Nat.min_le_right _ _) (ih h)

theorem capFloor_le (prev policy : Nat) (cursors : List Nat) (c : Nat) (h : c ∈ cursors)
    (hp : prev ≤ c) : capFloor prev policy cursors ≤ c :=
  Nat.max_le.mpr ⟨hp, foldr_min_le policy cursors c h⟩

/-- Every file a read at a version at or after a live cursor sees is kept. -/
theorem cap_keeps (n : Nat) (ops : List (Op α)) (prev policy : Nat) (cursors pins : List Nat)
    (c : Nat) (hc : c ∈ cursors) (hp : prev ≤ c) (v : Nat) (hv : c ≤ v) :
    ∀ e ∈ runS [] n (ops.take v), e.1 ∈ keepIds n ops (capFloor prev policy cursors) pins :=
  expire_keeps n ops _ pins v
    (Or.inl (Nat.le_trans (capFloor_le prev policy cursors c hc hp) hv))

/-- A pass that read an older record of the subscription, at cursor `c' ≤ c`, keeps a read from the
cursor `c` too. -/
theorem older_pass_keeps (n : Nat) (ops : List (Op α)) (prev policy : Nat) (cursors pins : List Nat)
    (c' c : Nat) (hc : c' ∈ cursors) (hp : prev ≤ c') (hle : c' ≤ c) (v : Nat) (hv : c ≤ v) :
    ∀ e ∈ runS [] n (ops.take v), e.1 ∈ keepIds n ops (capFloor prev policy cursors) pins :=
  cap_keeps n ops prev policy cursors pins c' hc hp v (Nat.le_trans hle hv)

/-- Whether a pass at time `t` pins the subscription: it has no stale record, or its stale record,
put at `m`, is younger than the grace period. -/
def pinned (mark : Option Nat) (grace t : Nat) : Bool :=
  match mark with
  | none => true
  | some m => decide (t < m + grace)

/-- Whether a read that starts at `t0` finds no stale record. -/
def readOk (mark : Option Nat) (t0 : Nat) : Bool :=
  match mark with
  | none => true
  | some m => decide (t0 < m)

/-- A read that found no stale record and ends within a grace period is pinned at every pass. -/
theorem stale_read_keeps (mark : Option Nat) (grace t0 t : Nat) (hok : readOk mark t0 = true)
    (ht : t < t0 + grace) : pinned mark grace t = true := by
  cases mark with
  | none => rfl
  | some m =>
    simp only [readOk, decide_eq_true_eq] at hok
    simp only [pinned, decide_eq_true_eq]
    omega

/-- A read that starts after the stale record fails. -/
theorem stale_read_fails (m t0 : Nat) (h : m ≤ t0) : readOk (some m) t0 = false := by
  simp only [readOk, decide_eq_false_iff_not]
  omega

/-- Retention records are put in order: record `j + 1` after record `j`. -/
def PutsInOrder (put : Nat → Nat) : Prop := ∀ j, put j < put (j + 1)

theorem put_le (put : Nat → Nat) (h : PutsInOrder put) {i j : Nat} (hij : i ≤ j) :
    put i ≤ put j := by
  induction hij with
  | refl => exact Nat.le_refl _
  | step _ ih => exact Nat.le_trans ih (Nat.le_of_lt (h _))

/-- A pass that puts record `j` read the latest record, `j - 1`, by `rd`, then the subscriptions at
`sd`. A creator read record `m` by `tc`, put its subscription at `tp`, then put record `m + 1`.
Every record other than `m + 1` was put before the creator read, or its pass saw the subscription. -/
theorem create_sees (put : Nat → Nat) (hp : PutsInOrder put) (m tc tp j rd sd : Nat)
    (hc : put m ≤ tc) (htp : tp < put (m + 1)) (hrd : put (j - 1) ≤ rd) (hsd : rd < sd)
    (hj : j ≠ m + 1) : put j ≤ tc ∨ tp < sd := by
  by_cases h : j ≤ m
  · exact Or.inl (Nat.le_trans (put_le put hp h) hc)
  · right
    have := put_le put hp (show m + 1 ≤ j - 1 by omega)
    omega

/-- The floors of the records from `m` on: `cur` is the cursor at a time, which never moves back,
`rt j` the time record `j`'s pass read the subscriptions (the creator's put for `m` and for its own
record `m + 1`, which copies `m`'s floors), and `g j` the floor a later pass computed, at most the
cursor it read (`capFloor_le`). No recorded floor passes the cursor at its time. -/
theorem floors_below (f g rt cur : Nat → Nat) (m : Nat)
    (hcur : ∀ s t, s ≤ t → cur s ≤ cur t)
    (hrt : ∀ j, m ≤ j → rt j ≤ rt (j + 1))
    (hm : f m ≤ cur (rt m))
    (hcopy : f (m + 1) = f m)
    (hstep : ∀ j, m + 1 ≤ j → f (j + 1) = max (f j) (g (j + 1)))
    (hg : ∀ j, m + 2 ≤ j → g j ≤ cur (rt j)) :
    ∀ k, f (m + k) ≤ cur (rt (m + k)) := by
  intro k
  induction k with
  | zero => exact hm
  | succ k ih =>
    have hmono : cur (rt (m + k)) ≤ cur (rt (m + k + 1)) := hcur _ _ (hrt _ (by omega))
    cases k with
    | zero =>
      rw [show m + (0 + 1) = m + 1 by omega, hcopy]
      exact Nat.le_trans hm hmono
    | succ k =>
      rw [show m + (k + 1 + 1) = m + (k + 1) + 1 by omega,
        hstep (m + (k + 1)) (by omega)]
      exact Nat.max_le.mpr ⟨Nat.le_trans ih hmono, hg _ (by omega)⟩

end Wvlet.LogCatalog.Subscriptions
