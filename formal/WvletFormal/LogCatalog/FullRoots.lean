/-
Licensed under the Apache License, Version 2.0.

Full roots and log truncation (plans/2026-12-05-lstore-full-roots.md). A full root at seq S holds
every relation's row versions after replaying batches 1..S, minus the versions no retained read
sees. Opening adopts the root and replays only the batches after S, so the batches up to S can be
deleted.

Retention: a branch's floor `f` and its snapshot versions `pins`. A version N is retained when
`f ≤ N` or `N ∈ pins`; a read below the floor and not pinned fails (`VERSION_EXPIRED`), so only reads
at retained versions must be preserved.

- `keep f pins r`: a row version some retained read can see: not removed, removed after the floor,
  or visible at a pinned version.
- `rootRows`: the root at `S`: the versioned rows of batches 1..S, filtered by `keep`.
- `read_root_tail`: when `f ≤ S` (the floor never passes the applied seq a root is written at),
  adopting the root and replaying the batches after `S` gives the same read at every retained
  version as replaying the whole log, before or after `S`. The batches up to `S` are never read,
  which is what makes truncating them safe.
- `read_root_tail_later_floor`: a root written under floor `f` still serves reads under any later
  floor `f' ≥ f` (expiry only moves floors forward), so truncation below a root written earlier is
  safe too.
- `read_branch_fork`: a branch forked at `F` reads its parent's rows up to `F`; with a parent root
  at `S ≤ F` and the parent's batches `S+1..F` kept, every read of the branch at a version up to the
  fork is unchanged, which is the cap on the parent's truncation point.
-/
import WvletFormal.LogCatalog.Visibility

namespace Wvlet.LogCatalog.FullRoots

open Wvlet.LogCatalog

variable {K V : Type} [DecidableEq K]

/-- Version N is retained under floor `f` and snapshot versions `pins`. -/
def Retained (f : Nat) (pins : List Nat) (N : Nat) : Prop := f ≤ N ∨ N ∈ pins

/-- A row version some retained read can see. -/
def keep (f : Nat) (pins : List Nat) (r : Row K V) : Bool :=
  match r.removed with
  | none => true
  | some x => decide (f < x) || pins.any (fun p => r.visibleAt p)

/-- The full root at `S`: the rows of the first `S` batches that a retained read can see. -/
def rootRows (f : Nat) (pins : List Nat) (log : List (Batch K V)) (S : Nat) : List (Row K V) :=
  (replayV (log.take S)).filter (keep f pins)

/-! ### Replay splits at any seq -/

theorem replayFrom_append (seq : Nat) (vs : List (Row K V)) (a b : List (Batch K V)) :
    replayFrom seq vs (a ++ b) = replayFrom (seq + a.length) (replayFrom seq vs a) b := by
  induction a generalizing seq vs with
  | nil => simp [replayFrom]
  | cons x xs ih =>
    simp only [List.cons_append, replayFrom, List.length_cons]
    rw [ih]
    congr 1
    omega

theorem replayV_split (log : List (Batch K V)) (S : Nat) (hS : S ≤ log.length) :
    replayV log = replayFrom S (replayV (log.take S)) (log.drop S) := by
  unfold replayV
  conv => lhs; rw [← List.take_append_drop S log]
  rw [replayFrom_append]
  simp [List.length_take_of_le hS]

/-! ### Filtering commutes with replay -/

/--
A row predicate the root may filter by: it holds for every live row, and killing a live row after
`s` keeps it.
-/
structure Stable (q : Row K V → Bool) (s : Nat) : Prop where
  live : ∀ r : Row K V, r.removed = none → q r = true
  kill : ∀ (seq : Nat) (r : Row K V), s < seq → r.removed = none → q { r with removed := some seq } = true

omit [DecidableEq K] in
theorem Stable.mono {q : Row K V → Bool} {s s' : Nat} (h : Stable q s) (hs : s ≤ s') : Stable q s' :=
  ⟨h.live, fun seq r hseq hr => h.kill seq r (by omega) hr⟩

theorem q_kill {q : Row K V → Bool} {s : Nat} (h : Stable q s) (seq : Nat) (k : K) (r : Row K V)
    (hseq : s < seq) : q (kill seq k r) = q r := by
  unfold kill
  by_cases hl : r.liveFor k
  · have hn : r.removed = none := by
      simp [Row.liveFor] at hl
      exact hl.2
    simp only [hl, ite_true]
    rw [h.kill seq r hseq hn, h.live r hn]
  · simp [hl]

theorem filter_map_kill {q : Row K V → Bool} {s : Nat} (h : Stable q s) (seq : Nat) (k : K)
    (vs : List (Row K V)) (hseq : s < seq) :
    (vs.filter q).map (kill seq k) = (vs.map (kill seq k)).filter q := by
  induction vs with
  | nil => rfl
  | cons r rs ih =>
    simp only [List.filter_cons, List.map_cons]
    rw [q_kill h seq k r hseq]
    by_cases hq : q r = true
    · simp [hq, ih]
    · simp [hq, ih]

theorem any_liveFor_filter {q : Row K V → Bool} {s : Nat} (h : Stable q s) (k : K)
    (vs : List (Row K V)) : (vs.filter q).any (Row.liveFor k) = vs.any (Row.liveFor k) := by
  induction vs with
  | nil => rfl
  | cons r rs ih =>
    simp only [List.filter_cons, List.any_cons]
    by_cases hq : q r = true
    · simp [hq, ih]
    · have : r.liveFor k = false := by
        cases hl : r.liveFor k with
        | false => rfl
        | true =>
          simp [Row.liveFor] at hl
          exact absurd (h.live r hl.2) hq
      simp [hq, ih, this]

theorem applyV_filter {q : Row K V → Bool} {s : Nat} (h : Stable q s) (seq : Nat)
    (vs : List (Row K V)) (op : RelOp K V) (hseq : s < seq) :
    applyV seq (vs.filter q) op = (applyV seq vs op).filter q := by
  cases op with
  | put k v =>
    simp [applyV, List.filter_append, h.live]
  | del k =>
    simp [applyV, filter_map_kill h seq k vs hseq]
  | upd k v =>
    simp only [applyV, any_liveFor_filter h k vs]
    by_cases ha : vs.any (Row.liveFor k) = true
    · simp [ha, List.filter_append, filter_map_kill h seq k vs hseq, h.live]
    · simp [ha]

theorem applyBatchV_filter {q : Row K V → Bool} {s : Nat} (h : Stable q s) (seq : Nat)
    (vs : List (Row K V)) (b : Batch K V) (hseq : s < seq) :
    applyBatchV seq (vs.filter q) b = (applyBatchV seq vs b).filter q := by
  unfold applyBatchV
  induction b generalizing vs with
  | nil => rfl
  | cons op ops ih =>
    simp only [List.foldl_cons]
    rw [applyV_filter h seq vs op hseq, ih]

theorem replayFrom_filter {q : Row K V → Bool} {s : Nat} (h : Stable q s) (vs : List (Row K V))
    (log : List (Batch K V)) : replayFrom s (vs.filter q) log = (replayFrom s vs log).filter q := by
  induction log generalizing s vs with
  | nil => rfl
  | cons b bs ih =>
    simp only [replayFrom]
    rw [applyBatchV_filter h (s + 1) vs b (Nat.lt_succ_self s), ih (h.mono (Nat.le_succ s))]

omit [DecidableEq K] in
/-- Filtering keeps a read at N when every row visible at N passes. -/
theorem read_filter (q : Row K V → Bool) (vs : List (Row K V)) (N : Nat)
    (hq : ∀ r ∈ vs, r.visibleAt N = true → q r = true) : read (vs.filter q) N = read vs N := by
  unfold read
  congr 1
  rw [List.filter_filter]
  apply List.filter_congr
  intro r hr
  by_cases hv : r.visibleAt N = true
  · simp [hv, hq r hr hv]
  · simp [hv]

/-! ### Roots -/

omit [DecidableEq K] in
theorem keep_stable (f : Nat) (pins : List Nat) (S : Nat) (hf : f ≤ S) :
    Stable (keep (K := K) (V := V) f pins) S :=
  ⟨fun r hr => by simp [keep, hr], fun seq r hseq _ => by simp [keep]; omega⟩

omit [DecidableEq K] in
theorem keep_visible (f : Nat) (pins : List Nat) (N : Nat) (hN : Retained f pins N) (r : Row K V)
    (hv : r.visibleAt N = true) : keep f pins r = true := by
  unfold keep
  cases hr : r.removed with
  | none => rfl
  | some x =>
    rcases hN with hN | hN
    · have : N < x := by
        simp [Row.visibleAt, hr] at hv
        exact hv.2
      simp; omega
    · simp only [Bool.or_eq_true, decide_eq_true_eq, List.any_eq_true]
      exact Or.inr ⟨N, hN, hv⟩

/--
Adopting the root at `S` and replaying the batches after it reads, at every retained version, what
replaying the whole log reads.
-/
theorem read_root_tail (log : List (Batch K V)) (f : Nat) (pins : List Nat) (S N : Nat)
    (hS : S ≤ log.length) (hf : f ≤ S) (hN : Retained f pins N) :
    read (replayFrom S (rootRows f pins log S) (log.drop S)) N = read (replayV log) N := by
  unfold rootRows
  rw [replayFrom_filter (keep_stable f pins S hf), replayV_split log S hS]
  exact read_filter _ _ N (fun r _ hv => keep_visible f pins N hN r hv)

/-- Floors only move forward, so a root written under floor `f` serves reads under a later floor. -/
theorem read_root_tail_later_floor (log : List (Batch K V)) (f f' : Nat) (pins : List Nat)
    (S N : Nat) (hS : S ≤ log.length) (hf : f ≤ S) (hff : f ≤ f') (hN : Retained f' pins N) :
    read (replayFrom S (rootRows f pins log S) (log.drop S)) N = read (replayV log) N :=
  read_root_tail log f pins S N hS hf (hN.elim (fun h => Or.inl (by omega)) Or.inr)

/-- Truncation: the batches up to `S` can be gone; the tail after them and the root suffice. -/
theorem read_truncated (log : List (Batch K V)) (f : Nat) (pins : List Nat) (S N : Nat)
    (hS : S ≤ log.length) (hf : f ≤ S) (hN : Retained f pins N) (tail : List (Batch K V))
    (htail : tail = log.drop S) :
    read (replayFrom S (rootRows f pins log S) tail) N = read (replayV log) N := by
  subst htail
  exact read_root_tail log f pins S N hS hf hN

/-! ### Branches -/

/--
A branch forked at `F` replays its parent's batches up to `F`, then its own. With a parent root at
`S ≤ F` whose floor is at most `S`, and the parent's batches `S+1..F` kept, every retained read of
the branch equals replaying the parent's log up to the fork and then the branch's own.
-/
theorem read_branch_fork (parent own : List (Batch K V)) (F f : Nat) (pins : List Nat) (S N : Nat)
    (hF : F ≤ parent.length) (hSF : S ≤ F) (hf : f ≤ S) (hN : Retained f pins N) :
    read (replayFrom S (rootRows f pins parent S) ((parent.take F).drop S ++ own)) N =
      read (replayV (parent.take F ++ own)) N := by
  have hS : S ≤ (parent.take F ++ own).length := by
    simp [List.length_take_of_le hF]; omega
  have htake : (parent.take F ++ own).take S = parent.take S := by
    rw [List.take_append_of_le_length (by simp [List.length_take_of_le hF]; omega),
      List.take_take, Nat.min_eq_left hSF]
  have hdrop : (parent.take F ++ own).drop S = (parent.take F).drop S ++ own := by
    rw [List.drop_append_of_le_length (by simp [List.length_take_of_le hF]; omega)]
  have := read_root_tail (parent.take F ++ own) f pins S N hS hf hN
  unfold rootRows at this ⊢
  rw [htake, hdrop] at this
  exact this

end Wvlet.LogCatalog.FullRoots
