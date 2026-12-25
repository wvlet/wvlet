/-
Licensed under the Apache License, Version 2.0.

Re-planning a consumer stage over virtual buckets (`design/distributed.md`, Re-planning). The
stage reads each bucket from every producer task: a stream is a (bucket, producer task) pair, and
`assign` maps each stream to the consumer task that reads it. A read records
`(bucket, producer, consumer)`. The coordinator may move a bucket nobody has read (to an idle
worker, or to coalesce small buckets), split a bucket nobody has read by moving some of its
streams to another consumer (a hot bucket), and replace the whole assignment while the stage has
read nothing.

- `one_consumer`: every stream is read by one consumer only, whatever moves, splits, and re-plans
  happen; with `exactly_once_in_order` per (producer task, bucket) edge, each row reaches the
  stage once.
- `each_stream_once`: a stream whose consumer is below `k` is in exactly one of the stream lists
  of consumers `0 .. k - 1`, whatever assignment a re-plan picked.
- A split sends a bucket's rows to several consumers, so it is only for a per-row input: a side
  of a join whose other side each of those consumers reads whole, on the sides `SplitJoin.splitOk`
  allows (`SplitJoin.split_ok`).
- `unguarded_move_duplicates` / `unguarded_split_duplicates`: moving or splitting a bucket after a
  consumer read it makes two consumers read the same stream.
-/
namespace Wvlet.Exchange.Replan

structure Stage where
  /-- For each bucket, the consumer of each producer task's stream. -/
  assign : List (List Nat)
  /-- Every read, as (bucket, producer, consumer), in order. -/
  reads : List (Nat × Nat × Nat)
  deriving DecidableEq, Repr

inductive Op where
  /-- The stream's consumer fetches a page of it. -/
  | read (b p : Nat)
  /-- Move every stream of a bucket to one consumer: to an idle worker, or to coalesce. -/
  | move (b c : Nat)
  /-- Move one stream of a bucket to another consumer: split a hot bucket by producer task. -/
  | split (b p c : Nat)
  /-- Re-plan the whole stage with a new assignment of the same shape. -/
  | replan (assign : List (List Nat))
  deriving DecidableEq, Repr

def Stage.streams (st : Stage) (b : Nat) : List Nat := st.assign.getD b []

def Stage.consumer (st : Stage) (b p : Nat) : Nat := (st.streams b).getD p 0

def Stage.started (st : Stage) (b : Nat) : Bool := st.reads.any (·.1 == b)

def Stage.shape (st : Stage) : List Nat := st.assign.map List.length

/-- Apply an operation; returns whether it was accepted. -/
def Op.apply : Op → Stage → Bool × Stage
  | .read b p, st =>
    if b < st.assign.length ∧ p < (st.streams b).length then
      (true, { st with reads := st.reads ++ [(b, p, st.consumer b p)] })
    else (false, st)
  | .move b c, st =>
    if b < st.assign.length ∧ st.started b = false then
      (true, { st with assign := st.assign.set b (List.replicate (st.streams b).length c) })
    else (false, st)
  | .split b p c, st =>
    if b < st.assign.length ∧ p < (st.streams b).length ∧ st.started b = false then
      (true, { st with assign := st.assign.set b ((st.streams b).set p c) })
    else (false, st)
  | .replan a, st =>
    if st.reads = [] ∧ a.map List.length = st.shape then (true, { st with assign := a })
    else (false, st)

inductive Reachable (init : List (List Nat)) : Stage → Prop where
  | init : Reachable init ⟨init, []⟩
  | step {st : Stage} (op : Op) : Reachable init st → Reachable init (op.apply st).2

/-- Every recorded read is by its stream's current consumer. -/
def Inv (st : Stage) : Prop := ∀ r ∈ st.reads, st.consumer r.1 r.2.1 = r.2.2

/-- Changing bucket `b`'s streams keeps the consumer of every stream of another bucket. -/
theorem consumer_set_ne (st : Stage) (b q : Nat) (l : List Nat) (h : q ≠ b) (p : Nat) :
    ({ st with assign := st.assign.set b l } : Stage).consumer q p = st.consumer q p := by
  simp only [Stage.consumer, Stage.streams, List.getD_eq_getElem?_getD]
  rw [List.getElem?_set_ne (Ne.symm h)]

/-- A read of a bucket that has not started is not in `reads`. -/
theorem not_started (st : Stage) (b : Nat) (hs : st.started b = false) :
    ∀ r ∈ st.reads, r.1 ≠ b := by
  intro r hr e
  simp only [Stage.started, List.any_eq_false] at hs
  exact hs r hr (by simp [e])

theorem Inv.step {st : Stage} (op : Op) (h : Inv st) : Inv (op.apply st).2 := by
  cases op with
  | read b p =>
    simp only [Op.apply]
    split
    · intro r hr
      simp only [List.mem_append, List.mem_singleton] at hr
      rcases hr with hr | hr
      · exact h r hr
      · subst hr; rfl
    · exact h
  | move b c =>
    simp only [Op.apply]
    split
    · next hc =>
      intro r hr
      rw [consumer_set_ne st b r.1 _ (not_started st b hc.2 r hr)]
      exact h r hr
    · exact h
  | split b p c =>
    simp only [Op.apply]
    split
    · next hc =>
      intro r hr
      rw [consumer_set_ne st b r.1 _ (not_started st b hc.2.2 r hr)]
      exact h r hr
    · exact h
  | replan a =>
    simp only [Op.apply]
    split
    · next hc => intro r hr; simp [hc.1] at hr
    · exact h

theorem Reachable.inv {init : List (List Nat)} {st : Stage} (h : Reachable init st) : Inv st := by
  induction h with
  | init => intro r hr; simp at hr
  | step op _ ih => exact ih.step op

/-- Every stream is read by one consumer only. -/
theorem one_consumer {init : List (List Nat)} {st : Stage} (h : Reachable init st) :
    ∀ r ∈ st.reads, ∀ s ∈ st.reads, r.1 = s.1 → r.2.1 = s.2.1 → r.2.2 = s.2.2 := by
  intro r hr s hs e1 e2
  rw [← h.inv r hr, ← h.inv s hs, e1, e2]

theorem filter_range_ge (v k : Nat) (h : k ≤ v) :
    (List.range k).filter (fun c => decide (v = c)) = [] := by
  induction k with
  | zero => rfl
  | succ k ih =>
    rw [List.range_succ, List.filter_append, ih (by omega)]
    simp; omega

/-- A stream assigned below `k` is in exactly one of the stream lists of consumers `0 .. k - 1`. -/
theorem each_stream_once (st : Stage) (k b p : Nat) (h : st.consumer b p < k) :
    ((List.range k).filter (fun c => decide (st.consumer b p = c))).length = 1 := by
  generalize st.consumer b p = v at h
  induction k with
  | zero => omega
  | succ k ih =>
    rw [List.range_succ, List.filter_append, List.length_append]
    by_cases hv : v = k
    · subst hv; rw [filter_range_ge v v (Nat.le_refl _)]; simp
    · rw [ih (by omega)]; simp [hv]

/-- Moving a bucket without the guard: two consumers read stream (0, 0). -/
theorem unguarded_move_duplicates :
    let st : Stage := ((Op.read 0 0).apply ⟨[[0, 0]], []⟩).2
    let moved : Stage := { st with assign := st.assign.set 0 [1, 1] }
    ((Op.read 0 0).apply moved).2.reads = [(0, 0, 0), (0, 0, 1)] ∧
      (Op.move 0 1).apply st = (false, st) := by
  decide

/-- Splitting a bucket without the guard: two consumers read stream (0, 1). -/
theorem unguarded_split_duplicates :
    let st : Stage := ((Op.read 0 1).apply ⟨[[0, 0]], []⟩).2
    let moved : Stage := { st with assign := st.assign.set 0 [0, 1] }
    ((Op.read 0 1).apply moved).2.reads = [(0, 1, 0), (0, 1, 1)] ∧
      (Op.split 0 1 1).apply st = (false, st) := by
  decide

end Wvlet.Exchange.Replan
