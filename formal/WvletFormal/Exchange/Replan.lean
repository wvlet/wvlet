/-
Licensed under the Apache License, Version 2.0.

Re-planning a consumer stage over virtual buckets (`design/distributed.md`, Re-planning). Each
bucket is read by the consumer `assign` maps it to; a read records `(bucket, consumer)`. The
coordinator may move a bucket nobody has read, and replace the whole assignment while the stage
has read nothing.

- `one_consumer`: every bucket is read by one consumer only, whatever moves and re-plans happen;
  with `exactly_once_in_order` per (producer task, bucket) edge, each row reaches the stage once.
- `each_bucket_once`: a bucket whose consumer is below `k` is in exactly one of the bucket lists of
  consumers `0 .. k - 1`, whatever assignment a re-plan picked.
- Splitting a hot bucket by producer task is not modeled: here a bucket has one consumer.
- `unguarded_move_duplicates`: moving a bucket after a consumer read it makes two consumers read it.
-/
namespace Wvlet.Exchange.Replan

structure Stage where
  /-- The consumer of each bucket. -/
  assign : List Nat
  /-- Every read, as (bucket, consumer), in order. -/
  reads : List (Nat × Nat)
  deriving DecidableEq, Repr

inductive Op where
  /-- The bucket's consumer fetches a page of it. -/
  | read (b : Nat)
  /-- Move a bucket to another consumer: to an idle worker, or to coalesce. -/
  | move (b c : Nat)
  /-- Re-plan the whole stage with a new assignment. -/
  | replan (assign : List Nat)
  deriving DecidableEq, Repr

def Stage.consumer (st : Stage) (b : Nat) : Nat := st.assign.getD b 0

def Stage.started (st : Stage) (b : Nat) : Bool := st.reads.any (·.1 == b)

/-- Apply an operation; returns whether it was accepted. -/
def Op.apply : Op → Stage → Bool × Stage
  | .read b, st =>
    if b < st.assign.length then (true, { st with reads := st.reads ++ [(b, st.consumer b)] })
    else (false, st)
  | .move b c, st =>
    if b < st.assign.length ∧ st.started b = false then
      (true, { st with assign := st.assign.set b c })
    else (false, st)
  | .replan a, st =>
    if st.reads = [] ∧ a.length = st.assign.length then (true, { st with assign := a })
    else (false, st)

inductive Reachable (init : List Nat) : Stage → Prop where
  | init : Reachable init ⟨init, []⟩
  | step {st : Stage} (op : Op) : Reachable init st → Reachable init (op.apply st).2

/-- Every recorded read is by the bucket's current consumer. -/
def Inv (st : Stage) : Prop := ∀ p ∈ st.reads, st.consumer p.1 = p.2

theorem Inv.step {st : Stage} (op : Op) (h : Inv st) : Inv (op.apply st).2 := by
  cases op with
  | read b =>
    simp only [Op.apply]
    split
    · intro p hp
      simp only [List.mem_append, List.mem_singleton] at hp
      rcases hp with hp | hp
      · exact h p hp
      · subst hp; rfl
    · exact h
  | move b c =>
    simp only [Op.apply]
    split
    · next hc =>
      intro p hp
      have hne : p.1 ≠ b := by
        intro e
        have := hc.2
        simp only [Stage.started, List.any_eq_false] at this
        exact this p hp (by simp [e])
      have := h p hp
      simp only [Stage.consumer, List.getD_eq_getElem?_getD] at this ⊢
      rw [List.getElem?_set_ne (Ne.symm hne)]
      exact this
    · exact h
  | replan a =>
    simp only [Op.apply]
    split
    · next hc => intro p hp; simp [hc.1] at hp
    · exact h

theorem Reachable.inv {init : List Nat} {st : Stage} (h : Reachable init st) : Inv st := by
  induction h with
  | init => intro p hp; simp at hp
  | step op _ ih => exact ih.step op

/-- Every bucket is read by one consumer only. -/
theorem one_consumer {init : List Nat} {st : Stage} (h : Reachable init st) :
    ∀ p ∈ st.reads, ∀ q ∈ st.reads, p.1 = q.1 → p.2 = q.2 := by
  intro p hp q hq e
  rw [← h.inv p hp, ← h.inv q hq, e]

theorem filter_range_ge (v k : Nat) (h : k ≤ v) :
    (List.range k).filter (fun c => decide (v = c)) = [] := by
  induction k with
  | zero => rfl
  | succ k ih =>
    rw [List.range_succ, List.filter_append, ih (by omega)]
    simp; omega

/-- A bucket assigned below `k` is in exactly one of the bucket lists of consumers `0 .. k - 1`. -/
theorem each_bucket_once (assign : List Nat) (k b : Nat) (h : assign.getD b 0 < k) :
    ((List.range k).filter (fun c => decide (assign.getD b 0 = c))).length = 1 := by
  generalize assign.getD b 0 = v at h
  induction k with
  | zero => omega
  | succ k ih =>
    rw [List.range_succ, List.filter_append, List.length_append]
    by_cases hv : v = k
    · subst hv; rw [filter_range_ge v v (Nat.le_refl _)]; simp
    · rw [ih (by omega)]; simp [hv]

/-- Moving a bucket without the guard: two consumers read bucket 0. -/
theorem unguarded_move_duplicates :
    let st : Stage := ((Op.read 0).apply ⟨[0], []⟩).2
    let moved : Stage := { st with assign := st.assign.set 0 1 }
    ((Op.read 0).apply moved).2.reads = [(0, 0), (0, 1)] ∧
      (Op.move 0 1).apply st = (false, st) := by
  decide

end Wvlet.Exchange.Replan
