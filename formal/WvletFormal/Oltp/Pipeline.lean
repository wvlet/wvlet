/-
Licensed under the Apache License, Version 2.0.

The commit pipeline of `OltpStore`: the sequencer checks transactions while the log syncs earlier
ones. `hist` holds every checked transaction, in version order. One append at a time writes a
stretch of it (`write`), the sync makes it durable (`sync`), and only then does the sequencer
apply it, let reads see it, and acknowledge it (`publish`). A rejected transaction is answered
once the versions it was checked against are published, so its retry reads after them.

- `pipeline_history`: the history is `runHist` of the submitted transactions, so every theorem of
  `Commit.lean` holds however checks, writes, and syncs interleave.
- `acknowledged_durable` / `acknowledged_recovered`: a crash at any point recovers a log that
  holds every acknowledged version.
- `recovered_history`: the recovered log is the history of a prefix of the submissions, so no
  transaction in it was checked against one that was lost.
- `published_reads`: a read at a published version sees the state of that version in the history.
- `rejected_waits` / `retry_after_rejection`: a rejection is held back while a version it was
  checked against is unpublished; a retry that reads after it doesn't meet those versions again.
-/
import WvletFormal.Oltp.Commit

namespace Wvlet.Oltp

variable {K V : Type} [DecidableEq K]

structure PState (K V : Type) where
  hist : List (Txn K V × Writes K V)
  /-- The versions handed to the log; those after `durable` are in the append in flight. -/
  written : Nat
  durable : Nat
  /-- The newest version reads see. Every version through it is acknowledged. -/
  applied : Nat
  /-- For each unanswered rejection, the last version it was checked against. -/
  rejected : List Nat

def PState.empty : PState K V := ⟨[], 0, 0, 0, []⟩

inductive PStep (K V : Type) where
  | submit (t : Txn K V)
  | write (n : Nat)
  | sync
  | publish

def PState.log (s : PState K V) : List (Writes K V) := s.hist.map (·.2)

def pstep (window : Option Nat) (s : PState K V) : PStep K V → PState K V
  | .submit t =>
    match submit window s.log t with
    | some ws => { s with hist := s.hist ++ [(t, ws)] }
    | none => { s with rejected := s.rejected ++ [s.hist.length] }
  | .write n =>
    if s.written = s.durable ∧ s.written ≤ n ∧ n ≤ s.hist.length then { s with written := n } else s
  | .sync => { s with durable := s.written }
  | .publish =>
    { s with applied := s.durable, rejected := s.rejected.filter fun n => decide (s.durable < n) }

def prun (window : Option Nat) (s : PState K V) (as : List (PStep K V)) : PState K V :=
  as.foldl (pstep window) s

def submissions : List (PStep K V) → List (Txn K V)
  | [] => []
  | .submit t :: as => t :: submissions as
  | _ :: as => submissions as

/-- A crash keeps every synced version, and any whole records of the append in flight. -/
def Recovered (s : PState K V) (log : List (Writes K V)) : Prop :=
  ∃ k, s.durable ≤ k ∧ k ≤ s.written ∧ log = s.log.take k

theorem prun_history (window : Option Nat) (as : List (PStep K V)) (s : PState K V) :
    (prun window s as).hist = runHist window s.hist (submissions as) := by
  induction as generalizing s with
  | nil => rfl
  | cons a as ih =>
    have h : prun window s (a :: as) = prun window (pstep window s a) as := rfl
    rw [h, ih]
    cases a with
    | submit t =>
      simp only [submissions, runHist, pstep, PState.log]
      cases submit window (s.hist.map (·.2)) t <;> rfl
    | write n => simp only [submissions, pstep]; split <;> rfl
    | sync => rfl
    | publish => rfl

/-- Checking during a sync decides as checking transactions one after another. -/
theorem pipeline_history (window : Option Nat) (as : List (PStep K V)) :
    (prun window .empty as).hist = runHist window [] (submissions as) :=
  prun_history window as .empty

def PInv (s : PState K V) : Prop :=
  s.applied ≤ s.durable ∧ s.durable ≤ s.written ∧ s.written ≤ s.hist.length ∧
    ∀ n ∈ s.rejected, n ≤ s.hist.length

theorem pstep_inv (window : Option Nat) (s : PState K V) (a : PStep K V) (h : PInv s) :
    PInv (pstep window s a) := by
  obtain ⟨h1, h2, h3, h4⟩ := h
  cases a with
  | submit t =>
    simp only [pstep]
    split
    · refine ⟨h1, h2, ?_, fun n hn => ?_⟩
      · simp only [List.length_append, List.length_singleton]; omega
      · have := h4 n hn
        simp only [List.length_append, List.length_singleton]; omega
    · refine ⟨h1, h2, h3, fun n hn => ?_⟩
      simp only [List.mem_append, List.mem_singleton] at hn
      rcases hn with hn | hn
      · exact h4 n hn
      · exact Nat.le_of_eq hn
  | write n =>
    simp only [pstep]
    split
    · next hc => exact ⟨h1, by simp only; omega, hc.2.2, h4⟩
    · exact ⟨h1, h2, h3, h4⟩
  | sync => exact ⟨Nat.le_trans h1 h2, Nat.le_refl _, h3, h4⟩
  | publish => exact ⟨Nat.le_refl _, h2, h3, fun n hn => h4 n (List.mem_filter.1 hn).1⟩

theorem prun_inv (window : Option Nat) (as : List (PStep K V)) (s : PState K V) (h : PInv s) :
    PInv (prun window s as) := by
  induction as generalizing s with
  | nil => exact h
  | cons a as ih => exact ih _ (pstep_inv window s a h)

omit [DecidableEq K] in
theorem empty_pinv : PInv (PState.empty : PState K V) :=
  ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, fun _ h => absurd h List.not_mem_nil⟩

theorem acknowledged_durable (window : Option Nat) (as : List (PStep K V)) :
    (prun window .empty as).applied ≤ (prun window .empty as).durable :=
  (prun_inv window as _ empty_pinv).1

/-- No crash loses an acknowledged version. -/
theorem acknowledged_recovered (window : Option Nat) (as : List (PStep K V))
    (log : List (Writes K V)) (h : Recovered (prun window .empty as) log) :
    (prun window .empty as).log.take (prun window .empty as).applied <+: log := by
  obtain ⟨k, hk, _, rfl⟩ := h
  have ha := acknowledged_durable window as
  have e : (prun window .empty as).log.take (prun window .empty as).applied =
      ((prun window .empty as).log.take k).take (prun window .empty as).applied := by
    rw [List.take_take, Nat.min_eq_left (Nat.le_trans ha hk)]
  rw [e]
  exact List.take_prefix _ _

theorem runHist_extends (window : Option Nat) (ts : List (Txn K V))
    (hist : List (Txn K V × Writes K V)) : hist <+: runHist window hist ts := by
  induction ts generalizing hist with
  | nil => exact List.prefix_refl _
  | cons t ts ih =>
    simp only [runHist]
    split
    · exact (List.prefix_append _ _).trans (ih _)
    · exact ih _

theorem runHist_take (window : Option Nat) (ts : List (Txn K V)) (k : Nat)
    (hist : List (Txn K V × Writes K V)) (h : hist.length ≤ k) :
    ∃ ts', ts' <+: ts ∧ (runHist window hist ts).take k = runHist window hist ts' := by
  induction ts generalizing hist with
  | nil => exact ⟨[], List.prefix_refl _, List.take_of_length_le h⟩
  | cons t ts ih =>
    by_cases he : hist.length = k
    · refine ⟨[], List.nil_prefix, ?_⟩
      have hp := runHist_extends window (t :: ts) hist
      rw [← he]
      exact (List.prefix_iff_eq_take.1 hp).symm
    · cases hs : submit window (hist.map (·.2)) t with
      | none =>
        obtain ⟨ts', hp, heq⟩ := ih hist h
        refine ⟨t :: ts', List.cons_prefix_cons.2 ⟨rfl, hp⟩, ?_⟩
        simp only [runHist, hs]; exact heq
      | some ws =>
        obtain ⟨ts', hp, heq⟩ := ih (hist ++ [(t, ws)])
          (by simp only [List.length_append, List.length_singleton]; omega)
        refine ⟨t :: ts', List.cons_prefix_cons.2 ⟨rfl, hp⟩, ?_⟩
        simp only [runHist, hs]; exact heq

/-- A crash that loses checked transactions leaves the history of the submissions before them. -/
theorem recovered_history (window : Option Nat) (as : List (PStep K V)) (log : List (Writes K V))
    (h : Recovered (prun window .empty as) log) :
    ∃ ts, ts <+: submissions as ∧ log = runLog window ts := by
  obtain ⟨k, _, _, rfl⟩ := h
  obtain ⟨ts, hp, heq⟩ := runHist_take window (submissions as) k [] (Nat.zero_le _)
  refine ⟨ts, hp, ?_⟩
  rw [PState.log, pipeline_history, ← List.map_take, heq, runLog]

theorem published_reads (s : PState K V) (v : Nat) (h : v ≤ s.applied) :
    stateAt (s.log.take s.applied) v = stateAt s.log v := by
  simp only [stateAt, List.take_take, Nat.min_eq_left h]

theorem rejected_waits (window : Option Nat) (s : PState K V) (n : Nat) (hn : n ∈ s.rejected)
    (h : s.durable < n) : n ∈ (pstep window s .publish).rejected := by
  simp only [pstep, List.mem_filter, decide_eq_true_eq]
  exact ⟨hn, h⟩

omit [DecidableEq K] in
/-- Reading at or after the versions of a check leaves none of them to conflict with. -/
theorem retry_after_rejection (log : List (Writes K V)) (n rv : Nat) (p : K → Bool) (h : n ≤ rv) :
    conflict (log.take n) rv p = false := by
  have : (log.take n).drop rv = [] :=
    List.drop_eq_nil_of_le (Nat.le_trans (List.length_take_le _ _) h)
  simp [conflict, this]

/-! ### The store's schedule -/

/-- The log takes every checked version whenever it is free. -/
def pump (s : PState K V) : PState K V := pstep none s (.write s.hist.length)

/-- One transaction arrives. A rejection with nothing in flight is answered at once. -/
def arrive (window : Option Nat) (s : PState K V) (t : Txn K V) : PState K V :=
  let s := pstep window s (.submit t)
  pump (if s.written = s.durable then pstep window s .publish else s)

/-- The append in flight becomes durable, and the next one starts. -/
def synced (s : PState K V) : PState K V := pump (pstep none (pstep none s .sync) .publish)

end Wvlet.Oltp
