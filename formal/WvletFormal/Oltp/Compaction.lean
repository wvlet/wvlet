/-
Licensed under the Apache License, Version 2.0.

Compaction of neighbouring runs in the OLTP engine's LSM store (`LsmStore.compact`).

A store holds runs, here oldest first, each with the entries of a range of versions. A flush adds a
run of the versions after the flushed one. A merge replaces neighbouring runs with one run that
drops the entries shadowed within them at or below a horizon h (`gc`). Only a merge that includes
the oldest run may also drop deletes at or below h (`gcOldest`): below any other run an older value
may lie, which would come back (`dropped_delete_resurrects`).

Theorems:

- `mergeRuns_keeps_reads`: a merge at h keeps every read at v ≥ h.
- `mrun_valid`: after any flushes and merges, the runs are a valid checkpoint of the log up to the
  flushed version (`ValidBase`), with the highest horizon of the merges. So the store reads as the
  log at or above that horizon, and so does a client replica started from its runs.
-/
import WvletFormal.Oltp.Replica

namespace Wvlet.Oltp

variable {K V : Type} [DecidableEq K]

/-- `gc h`, which also drops the deletes at or below h that nothing at or below h shadows. -/
def gcOldest (h : Nat) : List (Ver K V) → List (Ver K V)
  | [] => []
  | e :: rest =>
    if rest.any (fun e' => e'.key = e.key ∧ e'.ver ≤ h) then gcOldest h rest
    else if e.ver ≤ h ∧ e.val.isNone then gcOldest h rest
    else e :: gcOldest h rest

theorem mem_gcOldest (h : Nat) (st : List (Ver K V)) : ∀ e ∈ gcOldest h st, e ∈ st := by
  induction st with
  | nil => simp [gcOldest]
  | cons x rest ih =>
    intro e he
    simp only [gcOldest] at he
    split at he
    · exact List.mem_cons_of_mem _ (ih e he)
    · split at he
      · exact List.mem_cons_of_mem _ (ih e he)
      · rcases List.mem_cons.mp he with rfl | he
        · exact List.mem_cons_self
        · exact List.mem_cons_of_mem _ (ih e he)

/-- Dropping deletes keeps a read that starts from nothing, or from a value that no entry at or
below h follows. -/
theorem gcOldest_keeps_reads_from (h v : Nat) (hv : h ≤ v) (st : List (Ver K V)) (k : K)
    (d : Option V) (hd : d = none ∨ ∀ e ∈ st, ¬ (e.key = k ∧ e.ver ≤ h)) :
    readFrom d (gcOldest h st) v k = readFrom d st v k := by
  induction st generalizing d with
  | nil => rfl
  | cons e rest ih =>
    have hrest : d = none ∨ ∀ e' ∈ rest, ¬ (e'.key = k ∧ e'.ver ≤ h) :=
      hd.imp id fun hn e' he' => hn e' (List.mem_cons_of_mem _ he')
    simp only [gcOldest]
    split
    · next hs =>
      rw [ih d hrest]
      simp only [readFrom, List.foldl_cons]
      by_cases he : e.key = k ∧ e.ver ≤ v
      · simp only [he, and_self, ↓reduceIte]
        apply readFrom_indep
        simp only [List.any_eq_true, decide_eq_true_eq] at hs ⊢
        obtain ⟨e', h1, h2, h3⟩ := hs
        exact ⟨e', h1, by rw [h2, he.1], by omega⟩
      · simp only [he, ↓reduceIte]
    · next hs =>
      split
      · next hdel =>
        rw [ih d hrest]
        simp only [readFrom, List.foldl_cons]
        by_cases he : e.key = k ∧ e.ver ≤ v
        · have hnone : d = none :=
            hd.resolve_right fun hn => hn e List.mem_cons_self ⟨he.1, hdel.1⟩
          have hval : e.val = none := by simpa using hdel.2
          simp only [he, and_self, ↓reduceIte, hnone, hval]
        · simp only [he, ↓reduceIte]
      · simp only [readFrom, List.foldl_cons] at ih ⊢
        by_cases he : e.key = k ∧ e.ver ≤ v
        · simp only [he, and_self, ↓reduceIte]
          apply ih
          right
          intro e' he' hk
          apply hs
          simp only [List.any_eq_true, decide_eq_true_eq]
          exact ⟨e', he', by rw [hk.1, he.1], hk.2⟩
        · simp only [he, ↓reduceIte]
          exact ih d hrest

/-- Merge the n runs from the i-th oldest into one at horizon h. -/
def mergeRuns (h i n : Nat) (rs : List (List (Ver K V))) : List (List (Ver K V)) :=
  let m := ((rs.drop i).take n).flatten
  rs.take i ++ (if i = 0 then gcOldest h m else gc h m) :: (rs.drop i).drop n

omit [DecidableEq K] in
theorem split_runs (i n : Nat) (rs : List (List (Ver K V))) :
    rs.flatten = (rs.take i).flatten ++ (((rs.drop i).take n).flatten ++
      ((rs.drop i).drop n).flatten) := by
  rw [← List.flatten_append, List.take_append_drop, ← List.flatten_append, List.take_append_drop]

/-- A merge of neighbouring runs at h keeps every read at v ≥ h. -/
theorem mergeRuns_keeps_reads (h i n v : Nat) (hv : h ≤ v) (rs : List (List (Ver K V))) (k : K) :
    readAt (mergeRuns h i n rs).flatten v k = readAt rs.flatten v k := by
  rw [split_runs i n rs]
  simp only [mergeRuns, readAt, List.flatten_append, List.flatten_cons, readFrom_append]
  congr 1
  split
  · next hi =>
    subst hi
    exact gcOldest_keeps_reads_from h v hv _ k _ (Or.inl rfl)
  · exact gc_keeps_reads h v hv _ _ k

theorem mem_mergeRuns (h i n : Nat) (rs : List (List (Ver K V))) :
    ∀ e ∈ (mergeRuns h i n rs).flatten, e ∈ rs.flatten := by
  intro e he
  rw [split_runs i n rs]
  simp only [mergeRuns, List.flatten_append, List.flatten_cons, List.mem_append] at he ⊢
  rcases he with he | he | he
  · exact Or.inl he
  · right; left
    split at he
    · exact mem_gcOldest h _ e he
    · exact mem_gc h _ e he
  · exact Or.inr (Or.inr he)

/-- A store's runs, oldest first, with the flushed version and the highest horizon of a merge. -/
structure MState (K V : Type) where
  flushed : Nat
  horizon : Nat
  runs : List (List (Ver K V))

/-- Flush the versions up to `upTo`, or merge the n runs from the i-th oldest at horizon h. -/
inductive MStep where
  | flush (upTo : Nat)
  | merge (h i n : Nat)

def mstep (log : List (Writes K V)) (s : MState K V) : MStep → MState K V
  | .flush f =>
    if s.flushed ≤ f ∧ f ≤ log.length then
      ⟨f, s.horizon, s.runs ++
        [buildFrom (s.flushed + 1) ((log.drop s.flushed).take (f - s.flushed))]⟩
    else s
  | .merge h i n => ⟨s.flushed, max s.horizon h, mergeRuns h i n s.runs⟩

/-- The store after `as`, from an empty one. -/
def mrun (log : List (Writes K V)) (as : List MStep) : MState K V :=
  as.foldl (mstep log) ⟨0, 0, []⟩

def MInv (log : List (Writes K V)) (s : MState K V) : Prop :=
  s.flushed ≤ log.length ∧ ValidBase log s.flushed s.horizon s.runs.flatten

theorem mstep_inv (log : List (Writes K V)) (s : MState K V) (a : MStep) (hs : MInv log s) :
    MInv log (mstep log s a) := by
  obtain ⟨hl, hver, hread⟩ := hs
  cases a with
  | merge h i n =>
    refine ⟨hl, fun e he => hver e (mem_mergeRuns h i n _ e he), fun v k hv => ?_⟩
    simp only [mstep] at hv ⊢
    rw [mergeRuns_keeps_reads h i n v (by omega), hread v k (by omega)]
  | flush f =>
    simp only [mstep]
    split
    · next hf =>
      refine ⟨hf.2, ?_, ?_⟩
      · intro e he
        simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil,
          List.mem_append] at he
        rcases he with he | he
        · have := hver e he
          show e.ver ≤ f
          omega
        · have h1 := buildFrom_ver_lt _ _ e he
          have h2 := List.length_take_le (f - s.flushed) (log.drop s.flushed)
          show e.ver ≤ f
          omega
      · intro v k hv
        show readAt (s.runs ++ [_]).flatten v k = stateAt log (min v f) k
        simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil,
          readAt, readFrom_append]
        rw [← readAt, hread v k hv]
        by_cases hvf : v ≤ s.flushed
        · rw [Nat.min_eq_left hvf, Nat.min_eq_left (by omega), readFrom_above]
          intro e he
          have := buildFrom_ver _ _ e he
          omega
        · rw [Nat.min_eq_right (by omega)]
          have := buildFrom_reads ((log.drop s.flushed).take (f - s.flushed)) s.flushed
            (v - s.flushed) (stateAt log s.flushed) k
          rw [show s.flushed + (v - s.flushed) = v by omega] at this
          rw [this, List.take_take]
          simp only [stateAt]
          rw [← applyAll_append, ← List.take_add,
            show s.flushed + min (v - s.flushed) (f - s.flushed) = min v f by omega]
    · exact ⟨hl, hver, hread⟩

/-- After any flushes and merges, the runs are a valid checkpoint of the log. -/
theorem mrun_valid (log : List (Writes K V)) (as : List MStep) :
    ValidBase log (mrun log as).flushed (mrun log as).horizon (mrun log as).runs.flatten := by
  suffices h : ∀ s : MState K V, MInv log s → MInv log (as.foldl (mstep log) s) from
    (h ⟨0, 0, []⟩ ⟨Nat.zero_le _, by simp, fun v k _ => by
      simp [readAt, readFrom, stateAt, applyAll, State.empty]⟩).2
  induction as with
  | nil => exact fun s hs => hs
  | cons a as ih => exact fun s hs => ih _ (mstep_inv log s a hs)

/-- Dropping a delete in a merge without the oldest run brings the deleted value back. -/
theorem dropped_delete_resurrects :
    let old : List (Ver Nat Nat) := [⟨1, 1, some 10⟩]
    let newer : List (Ver Nat Nat) := [⟨1, 2, none⟩]
    readAt (old ++ newer) 2 1 = none ∧ readAt (old ++ gcOldest 2 newer) 2 1 = some 10 := by
  decide

end Wvlet.Oltp
