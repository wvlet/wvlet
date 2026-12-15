/-
Licensed under the Apache License, Version 2.0.

Visibility in L-Store (plans/2026-12-01-log-structured-catalog.md, "State and reads"). A relation
keeps, per key, versions with `added_seq` / `removed_seq`; batch k of the log is applied at seq k.
A read at N keeps the versions with `added ≤ N` and `removed` absent or `> N`.

The reference is a plain snapshot (`Snap`): the key-value pairs that are live, changed by each
operation in place. `read_replay`: the versioned rows built by replaying the whole log, read at
N, equal the snapshot after replaying batches 1..N, for every N and every log, including
operations at one seq that cancel each other (a create and a drop in one batch), a removal of a
key that is not live, and a key put twice.

Operations (`RelOp`):
- `put k v` adds a version (a create, an added file).
- `del k` removes every live version of k (a drop).
- `upd k v` replaces the live versions of k by one with value v when k is live (a rename); it
  does nothing otherwise.
-/

namespace Wvlet.LogCatalog

/-- A version of a row: key, value, the seq that added it, and the seq that removed it. -/
structure Row (K V : Type) where
  key : K
  val : V
  added : Nat
  removed : Option Nat
  deriving Repr

/-- The live pairs of a relation, in the order they were added. -/
abbrev Snap (K V : Type) := List (K × V)

/-- An operation on one relation. -/
inductive RelOp (K V : Type) where
  | put (k : K) (v : V)
  | del (k : K)
  | upd (k : K) (v : V)
  deriving Repr

/-- The operations of one batch, applied at one seq in order. -/
abbrev Batch (K V : Type) := List (RelOp K V)

variable {K V : Type} [DecidableEq K]

/-! ### The snapshot reference -/

/-- Apply one operation to a snapshot. -/
def applyS (s : Snap K V) : RelOp K V → Snap K V
  | .put k v => s ++ [(k, v)]
  | .del k => s.filter fun p => p.1 != k
  | .upd k v => if s.any (fun p => p.1 == k) then s.filter (fun p => p.1 != k) ++ [(k, v)] else s

/-- Apply a batch to a snapshot. -/
def applyBatchS (s : Snap K V) (b : Batch K V) : Snap K V := b.foldl applyS s

/-- Replay batches on a snapshot. -/
def replayS (s : Snap K V) (log : List (Batch K V)) : Snap K V := log.foldl applyBatchS s

theorem applyBatchS_append (s : Snap K V) (a b : Batch K V) :
    applyBatchS s (a ++ b) = applyBatchS (applyBatchS s a) b := by
  simp [applyBatchS, List.foldl_append]

/-! ### Versioned rows -/

/-- Visible at N: added at or before N, and not removed at or before N. -/
def Row.visibleAt (N : Nat) (r : Row K V) : Bool :=
  decide (r.added ≤ N) &&
    match r.removed with
    | none => true
    | some x => decide (N < x)

/-- A version of k that no seq has removed yet. -/
def Row.liveFor (k : K) (r : Row K V) : Bool := r.key == k && r.removed.isNone

/-- Remove r at `seq` when it is a live version of k. -/
def kill (seq : Nat) (k : K) (r : Row K V) : Row K V :=
  if r.liveFor k then { r with removed := some seq } else r

/-- Apply one operation at `seq`: rows are only added, or given a `removed` seq. -/
def applyV (seq : Nat) (vs : List (Row K V)) : RelOp K V → List (Row K V)
  | .put k v => vs ++ [⟨k, v, seq, none⟩]
  | .del k => vs.map (kill seq k)
  | .upd k v =>
    if vs.any (Row.liveFor k) then vs.map (kill seq k) ++ [⟨k, v, seq, none⟩] else vs

/-- Apply a batch at `seq`. -/
def applyBatchV (seq : Nat) (vs : List (Row K V)) (b : Batch K V) : List (Row K V) :=
  b.foldl (applyV seq) vs

/-- Replay batches after `seq`: the first one is applied at `seq + 1`. -/
def replayFrom : Nat → List (Row K V) → List (Batch K V) → List (Row K V)
  | _, vs, [] => vs
  | seq, vs, b :: bs => replayFrom (seq + 1) (applyBatchV (seq + 1) vs b) bs

/-- The versioned rows of a log: batch k is applied at seq k. -/
def replayV (log : List (Batch K V)) : List (Row K V) := replayFrom 0 [] log

def Row.pair (r : Row K V) : K × V := (r.key, r.val)

/-- A read at N. -/
def read (vs : List (Row K V)) (N : Nat) : Snap K V := (vs.filter (Row.visibleAt N)).map Row.pair

/-- The versions not removed yet. -/
def live (vs : List (Row K V)) : Snap K V :=
  (vs.filter fun r => r.removed.isNone).map Row.pair

/-- Every version was added, and removed if it was, at or before `seq`. -/
def Inv (seq : Nat) (vs : List (Row K V)) : Prop :=
  ∀ r ∈ vs, r.added ≤ seq ∧ ∀ x, r.removed = some x → x ≤ seq

/-! ### Proofs -/

theorem any_liveFor (k : K) (vs : List (Row K V)) :
    vs.any (Row.liveFor k) = (live vs).any (fun p => p.1 == k) := by
  induction vs with
  | nil => rfl
  | cons r vs ih =>
    unfold live at *
    cases h : r.removed <;> simp_all [Row.liveFor, Row.pair]

theorem live_kill (seq : Nat) (k : K) (vs : List (Row K V)) :
    live (vs.map (kill seq k)) = (live vs).filter fun p => p.1 != k := by
  induction vs with
  | nil => rfl
  | cons r vs ih =>
    unfold live at *
    by_cases hk : r.key = k <;> cases h : r.removed <;>
      simp_all [kill, Row.liveFor, Row.pair]

/-- The live versions follow the snapshot. -/
theorem live_applyV (seq : Nat) (vs : List (Row K V)) (op : RelOp K V) :
    live (applyV seq vs op) = applyS (live vs) op := by
  cases op with
  | put k v => simp [live, applyV, applyS, List.filter_append, Row.pair]
  | del k => exact live_kill seq k vs
  | upd k v =>
    simp only [applyV, applyS, ← any_liveFor]
    split
    · simp [live, List.filter_append, Row.pair] at *
      have := live_kill seq k vs
      simp only [live] at this
      rw [this]
    · rfl

theorem live_applyBatchV (seq : Nat) (vs : List (Row K V)) (b : Batch K V) :
    live (applyBatchV seq vs b) = applyBatchS (live vs) b := by
  induction b generalizing vs with
  | nil => rfl
  | cons op b ih =>
    simp only [applyBatchV, applyBatchS, List.foldl_cons] at *
    rw [ih, live_applyV]

omit [DecidableEq K] in
/-- At or after the last seq, a read sees exactly the live versions. -/
theorem read_eq_live (seq N : Nat) (vs : List (Row K V)) (h : Inv seq vs) (hN : seq ≤ N) :
    read vs N = live vs := by
  induction vs with
  | nil => rfl
  | cons r vs ih =>
    have hr := h r (List.mem_cons_self ..)
    have hvs : Inv seq vs := fun x hx => h x (List.mem_cons_of_mem _ hx)
    have := ih hvs
    unfold read live at *
    cases hrm : r.removed with
    | none =>
      have : r.added ≤ N := Nat.le_trans hr.1 hN
      simp_all [Row.visibleAt]
    | some x =>
      have : x ≤ N := Nat.le_trans (hr.2 x hrm) hN
      simp_all [Row.visibleAt]

theorem visibleAt_kill (seq N : Nat) (k : K) (r : Row K V) (hN : N < seq) :
    (kill seq k r).visibleAt N = r.visibleAt N := by
  unfold kill
  split
  · rename_i h
    simp only [Row.liveFor, Bool.and_eq_true, Option.isNone_iff_eq_none] at h
    simp [Row.visibleAt, h.2, hN]
  · rfl

/-- Operations at a later seq do not change a read at N. -/
theorem read_applyV (seq N : Nat) (vs : List (Row K V)) (op : RelOp K V) (hN : N < seq) :
    read (applyV seq vs op) N = read vs N := by
  have hmap (k : K) : read (vs.map (kill seq k)) N = read vs N := by
    induction vs with
    | nil => rfl
    | cons r vs ih =>
      have hv := visibleAt_kill seq N k r hN
      have hp : (kill seq k r).pair = r.pair := by unfold kill; split <;> rfl
      unfold read at *
      simp only [List.map_cons, List.filter_cons, hv]
      split <;> simp_all
  have hnew (k : K) (v : V) : read [(⟨k, v, seq, none⟩ : Row K V)] N = [] := by
    simp [read, Row.visibleAt]
    omega
  cases op with
  | put k v =>
    have := hnew k v
    unfold read at *
    simp only [applyV, List.filter_append, List.map_append, this, List.append_nil]
  | del k => exact hmap k
  | upd k v =>
    simp only [applyV]
    split
    · have := hnew k v
      have hm := hmap k
      unfold read at *
      simp only [List.filter_append, List.map_append, this, List.append_nil, hm]
    · rfl

theorem read_applyBatchV (seq N : Nat) (vs : List (Row K V)) (b : Batch K V) (hN : N < seq) :
    read (applyBatchV seq vs b) N = read vs N := by
  induction b generalizing vs with
  | nil => rfl
  | cons op b ih =>
    simp only [applyBatchV, List.foldl_cons] at *
    rw [ih, read_applyV seq N vs op hN]

omit [DecidableEq K] in
theorem inv_mono {s s' : Nat} {vs : List (Row K V)} (h : Inv s vs) (hs : s ≤ s') : Inv s' vs :=
  fun r hr => ⟨Nat.le_trans (h r hr).1 hs, fun x hx => Nat.le_trans ((h r hr).2 x hx) hs⟩

theorem inv_applyV (seq : Nat) (vs : List (Row K V)) (op : RelOp K V) (h : Inv seq vs) :
    Inv seq (applyV seq vs op) := by
  have hmap (k : K) : Inv seq (vs.map (kill seq k)) := by
    intro r hr
    simp only [List.mem_map] at hr
    obtain ⟨r0, h0, rfl⟩ := hr
    unfold kill
    split
    · exact ⟨(h r0 h0).1, fun x hx => by simp at hx; omega⟩
    · exact h r0 h0
  have hnew (k : K) (v : V) (r : Row K V) (hr : r ∈ [(⟨k, v, seq, none⟩ : Row K V)]) :
      r.added ≤ seq ∧ ∀ x, r.removed = some x → x ≤ seq := by
    simp at hr
    subst hr
    simp
  cases op with
  | put k v =>
    intro r hr
    simp only [applyV, List.mem_append] at hr
    rcases hr with hr | hr
    · exact h r hr
    · exact hnew k v r hr
  | del k => exact hmap k
  | upd k v =>
    simp only [applyV]
    split
    · intro r hr
      simp only [List.mem_append] at hr
      rcases hr with hr | hr
      · exact hmap k r hr
      · exact hnew k v r hr
    · exact h

theorem inv_applyBatchV (seq : Nat) (vs : List (Row K V)) (b : Batch K V) (h : Inv seq vs) :
    Inv seq (applyBatchV seq vs b) := by
  induction b generalizing vs with
  | nil => exact h
  | cons op b ih =>
    simp only [applyBatchV, List.foldl_cons] at *
    exact ih _ (inv_applyV seq vs op h)

/-- Later batches never change a read at or before the current seq. -/
theorem read_replayFrom_le (seq N : Nat) (vs : List (Row K V)) (log : List (Batch K V))
    (hN : N ≤ seq) : read (replayFrom seq vs log) N = read vs N := by
  induction log generalizing seq vs with
  | nil => rfl
  | cons b bs ih =>
    simp only [replayFrom]
    rw [ih (seq + 1) _ (Nat.le_succ_of_le hN), read_applyBatchV _ _ _ _ (Nat.lt_succ_of_le hN)]

theorem read_replayFrom (seq N : Nat) (vs : List (Row K V)) (log : List (Batch K V))
    (h : Inv seq vs) (hN : seq ≤ N) :
    read (replayFrom seq vs log) N = replayS (live vs) (log.take (N - seq)) := by
  induction log generalizing seq vs with
  | nil =>
    simp [replayFrom, replayS]
    exact read_eq_live seq N vs h hN
  | cons b bs ih =>
    simp only [replayFrom]
    by_cases hs : N = seq
    · subst hs
      rw [read_replayFrom_le _ _ _ _ (Nat.le_succ N),
        read_applyBatchV _ _ _ _ (Nat.lt_succ_self N), read_eq_live N N vs h (Nat.le_refl N)]
      simp [replayS]
    · have h' : Inv (seq + 1) (applyBatchV (seq + 1) vs b) :=
        inv_applyBatchV _ _ _ (inv_mono h (Nat.le_succ seq))
      rw [ih (seq + 1) _ h' (by omega), live_applyBatchV]
      have : N - seq = (N - (seq + 1)) + 1 := by omega
      rw [this, List.take_succ_cons]
      rfl

/--
Visibility: a read at N of the versioned rows of the whole log equals the snapshot after
replaying batches 1..N.
-/
theorem read_replay (log : List (Batch K V)) (N : Nat) :
    read (replayV log) N = replayS [] (log.take N) := by
  have := read_replayFrom 0 N ([] : List (Row K V)) log (fun _ h => by simp at h) (Nat.zero_le N)
  simpa [replayV, live] using this

end Wvlet.LogCatalog
