/-
Licensed under the Apache License, Version 2.0.

Request ids of L-Store transactions (plans/2026-12-23-lstore-request-ids.md). Every attempt of one
piece of work commits its transaction under the same id, the caller's request id. A committer
accepts a transaction only when no commit at or above the horizon has its id, counting the
transactions it accepted before it in the batch (`accept`). Batches and horizons come in any order,
from any number of processes: put-if-absent makes them one sequence (`run`).

- `run_once`: at every version, at most one commit at or above the horizon has a given id.
- `loser_adds_nothing`: an attempt whose request has committed leaves the commits as they are.
- `commit_known`: after a batch with an attempt of a request, the request is committed, by that
  attempt or by another, so the attempt can always learn a version that holds its work.
- `Horizon.committed_root`: a node that opened from a pruned root decides the same.

Below the horizon nothing is promised: a request whose commit fell below it is accepted again
(`forgotten`).
-/
import WvletFormal.LogCatalog.Horizon

namespace Wvlet.LogCatalog.Requests

open Wvlet.LogCatalog.Horizon

variable {K : Type} [DecidableEq K]

/-- Whether a commit is one of request `k` that the rule under horizon `h` counts. -/
def counts (h : Nat) (k : K) (c : K × Nat) : Bool := c.1 == k && decide (h ≤ c.2)

/-- Validate a transaction with id `k` at version `seq`, and add its commit when accepted. -/
def accept (h seq : Nat) (cs : List (K × Nat)) (k : K) : List (K × Nat) :=
  if committed h k cs then cs else cs ++ [(k, seq)]

/-- Commit a batch at version `seq`: each transaction sees the ones accepted before it. -/
def commitBatch (h seq : Nat) (cs : List (K × Nat)) (ks : List K) : List (K × Nat) :=
  ks.foldl (accept h seq) cs

inductive Step (K : Type) where
  | batch (ks : List K)
  | horizon (h : Nat)

/-- The horizon, the last version, and the commits, oldest first. -/
structure St (K : Type) where
  h : Nat
  seq : Nat
  cs : List (K × Nat)

/-- A batch with no accepted transaction writes no version, and neither does a refused horizon. -/
def step (s : St K) : Step K → St K
  | .batch ks =>
    let cs := commitBatch s.h (s.seq + 1) s.cs ks
    if cs.length = s.cs.length then s else ⟨s.h, s.seq + 1, cs⟩
  | .horizon h => if setOk s.h h (s.seq + 1) then ⟨h, s.seq + 1, s.cs⟩ else s

def run (s : St K) (steps : List (Step K)) : St K := steps.foldl step s

/-- At most one commit per request at or above the horizon. -/
def Once (h : Nat) (cs : List (K × Nat)) : Prop :=
  ∀ k, (cs.filter (counts h k)).length ≤ 1

theorem filter_of_not_committed {h : Nat} {k : K} {cs : List (K × Nat)}
    (hc : committed h k cs = false) : cs.filter (counts h k) = [] := by
  unfold committed at hc
  rw [List.any_eq_false] at hc
  exact List.filter_eq_nil_iff.mpr hc

theorem accept_once {h seq : Nat} {cs : List (K × Nat)} (k : K) (ho : Once h cs) :
    Once h (accept h seq cs k) := by
  unfold accept
  split
  · exact ho
  · rename_i hc
    intro k'
    rw [List.filter_append, List.length_append]
    by_cases hk : k = k'
    · subst hk
      rw [filter_of_not_committed (by simpa using hc)]
      simpa using List.length_filter_le (counts h k) [(k, seq)]
    · have : [(k, seq)].filter (counts h k') = [] := by simp [counts, hk]
      rw [this]
      simpa using ho k'

theorem batch_once {h seq : Nat} (ks : List K) {cs : List (K × Nat)} (ho : Once h cs) :
    Once h (commitBatch h seq cs ks) := by
  unfold commitBatch
  induction ks generalizing cs with
  | nil => exact ho
  | cons k ks ih => exact ih (accept_once k ho)

/-- A horizon that moves up counts no commit it didn't count before. -/
theorem horizon_once {h h' : Nat} {cs : List (K × Nat)} (hle : h ≤ h') (ho : Once h cs) :
    Once h' cs := by
  intro k
  refine Nat.le_trans ?_ (ho k)
  rw [← List.countP_eq_length_filter, ← List.countP_eq_length_filter]
  apply List.countP_mono_left
  intro c _ hc
  simp only [counts, Bool.and_eq_true, decide_eq_true_eq] at hc ⊢
  exact ⟨hc.1, Nat.le_trans hle hc.2⟩

theorem step_once (s : St K) (st : Step K) (ho : Once s.h s.cs) :
    Once (step s st).h (step s st).cs := by
  cases st with
  | batch ks =>
    simp only [step]
    split
    · exact ho
    · exact batch_once ks ho
  | horizon h =>
    simp only [step]
    split
    · rename_i hs
      exact horizon_once (setOk_mono hs).1 ho
    · exact ho

/-- However attempts and horizons interleave, a request commits at most once above the horizon. -/
theorem run_once (steps : List (Step K)) (s : St K) (ho : Once s.h s.cs) :
    Once (run s steps).h (run s steps).cs := by
  unfold run
  induction steps generalizing s with
  | nil => exact ho
  | cons st steps ih => exact ih (step s st) (step_once s st ho)

theorem loser_adds_nothing {h seq : Nat} {k : K} {cs : List (K × Nat)}
    (hc : committed h k cs = true) : accept h seq cs k = cs := by
  simp [accept, hc]

theorem accept_keeps {h seq : Nat} {k k' : K} {cs : List (K × Nat)}
    (hc : committed h k cs = true) : committed h k (accept h seq cs k') = true := by
  unfold accept
  split
  · exact hc
  · unfold committed at hc ⊢
    rw [List.any_append, hc, Bool.true_or]

theorem batch_keeps {h seq : Nat} {k : K} (ks : List K) {cs : List (K × Nat)}
    (hc : committed h k cs = true) : committed h k (commitBatch h seq cs ks) = true := by
  unfold commitBatch
  induction ks generalizing cs with
  | nil => exact hc
  | cons k' ks ih => exact ih (accept_keeps hc)

/-- After a batch with an attempt of request `k`, the request is committed, whoever won. -/
theorem commit_known {h seq : Nat} {k : K} (ks : List K) (cs : List (K × Nat)) (hle : h ≤ seq)
    (hk : k ∈ ks) : committed h k (commitBatch h seq cs ks) = true := by
  induction ks generalizing cs with
  | nil => cases hk
  | cons k' ks ih =>
    rcases List.mem_cons.mp hk with he | hm
    · subst he
      refine batch_keeps ks (cs := accept h seq cs k) ?_
      unfold accept
      split
      · assumption
      · simp [committed, hle]
    · exact ih (accept h seq cs k') hm

/-- The end of the period: once the horizon passes every commit of a request, it is accepted. -/
theorem forgotten {h seq : Nat} {k : K} {cs : List (K × Nat)}
    (hb : ∀ c ∈ cs, c.1 = k → c.2 < h) : accept h seq cs k = cs ++ [(k, seq)] := by
  have : committed h k cs = false := by
    unfold committed
    rw [List.any_eq_false]
    intro c hm hc
    simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at hc
    exact absurd (hb c hm hc.1) (Nat.not_lt.mpr hc.2)
  simp [accept, this]

end Wvlet.LogCatalog.Requests
