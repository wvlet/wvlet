/-
Licensed under the Apache License, Version 2.0.

Collection of the checkpoints and runs a store published for its client replicas
(plans/2026-12-13-oltp-checkpoint-gc.md).

The store publishes checkpoints to object storage, each naming the runs it reads, and later deletes
old ones. A client replica reads the runs of the checkpoints it attached to: the current one, and an
older one while a read that started before a switch still runs (`release` ends it). Before it reads
a checkpoint it holds a lease at or below that checkpoint's version (`attach`), and while it reads
any its lease stays at or below it (`lease`). Collection keeps every checkpoint at or above the
oldest lease and every run a kept checkpoint names.

- `collect_keeps`: collection keeps every checkpoint at or above its floor and every run they name.
- `gstep_inv`, `grun_inv`: publishing, leasing, attaching, expiring, and collecting keep the
  checkpoint each replica reads published with all of its runs (`reads_published`): no replica reads
  a deleted run.

Leases are the store's view of the replicas. The store drops a lease (`expire`) only once the
replica has stopped reading published runs: the replica gives up its reads a margin before its lease
can end, and a restarted store, which lost its leases, waits one lease period before it collects, so
every replica that still reads has reported again.
-/

namespace Wvlet.Oltp

/-- A published checkpoint: its version and the runs it names. -/
structure Ckpt where
  ver : Nat
  runs : List Nat
deriving DecidableEq, Repr

/-- Published checkpoints and runs, the store's leases, and the checkpoints each replica reads. -/
structure GState where
  ckpts : List Ckpt
  runs : List Nat
  leases : List (Nat × Nat)
  reading : List (Nat × Nat)

/--
A step: publish a checkpoint with its runs, renew replica r's lease at version v, let replica r
read the checkpoint at v, end replica r's reads of v, expire replica r's lease, or collect keeping
the newest `keep` checkpoints and every one at or above `bound` (those superseded within the grace
period).
-/
inductive GStep where
  | publish (v : Nat) (rs : List Nat)
  | lease (r v : Nat)
  | attach (r v : Nat)
  | release (r v : Nat)
  | expire (r : Nat)
  | collect (keep bound : Nat)

/-- The version of the `keep`-th newest checkpoint (the newest for keep ≤ 1), or 0 with none. -/
def newestKept (ckpts : List Ckpt) (keep : Nat) : Nat :=
  ((ckpts.map (·.ver)).reverse.drop (keep - 1)).head?.getD 0

/-- The oldest version collection keeps: below every lease, the newest kept, and `bound`. -/
def gcFloor (s : GState) (keep bound : Nat) : Nat :=
  s.leases.foldl (fun m l => min m l.2) (min (newestKept s.ckpts keep) bound)

/-- Collection: the checkpoints at or above the floor, and the runs they name. -/
def collect (s : GState) (keep bound : Nat) : GState :=
  let f := gcFloor s keep bound
  let kept := s.ckpts.filter fun c => decide (f ≤ c.ver)
  { s with ckpts := kept, runs := s.runs.filter fun x => kept.any fun c => decide (x ∈ c.runs) }

/--
Publishing needs a version newer than every checkpoint. A lease must not pass any checkpoint the
replica reads. A replica reads only a published checkpoint at or above its lease, and keeps reading
the checkpoints it attached to before until it releases them.
-/
def gstep (s : GState) : GStep → Option GState
  | .publish v rs =>
    if s.ckpts.all (fun c => decide (c.ver < v)) then
      some { s with ckpts := s.ckpts ++ [⟨v, rs⟩], runs := s.runs ++ rs }
    else none
  | .lease r v =>
    if s.reading.all (fun p => decide (p.1 = r → v ≤ p.2)) then
      some { s with leases := (r, v) :: s.leases.filter fun l => decide (l.1 ≠ r) }
    else none
  | .attach r v =>
    if s.ckpts.any (fun c => decide (c.ver = v)) ∧ s.leases.any (fun l => decide (l.1 = r ∧ l.2 ≤ v))
    then some { s with reading := (r, v) :: s.reading }
    else none
  | .release r v => some { s with reading := s.reading.filter fun p => decide (p ≠ (r, v)) }
  | .expire r =>
    some { s with leases := s.leases.filter (fun l => decide (l.1 ≠ r)),
                  reading := s.reading.filter fun p => decide (p.1 ≠ r) }
  | .collect keep bound => some (collect s keep bound)

/--
Every checkpoint's runs are published, and each replica reads a published checkpoint at or above
its lease.
-/
def GInv (s : GState) : Prop :=
  (∀ c ∈ s.ckpts, ∀ x ∈ c.runs, x ∈ s.runs) ∧
    ∀ p ∈ s.reading, (∃ c ∈ s.ckpts, c.ver = p.2) ∧ ∃ l, (p.1, l) ∈ s.leases ∧ l ≤ p.2

theorem foldl_min_le_init (ls : List (Nat × Nat)) (m : Nat) :
    ls.foldl (fun m l => min m l.2) m ≤ m := by
  induction ls generalizing m with
  | nil => exact Nat.le_refl _
  | cons l ls ih =>
    simp only [List.foldl_cons]
    exact Nat.le_trans (ih _) (Nat.min_le_left _ _)

theorem foldl_min_le (ls : List (Nat × Nat)) (m : Nat) :
    ∀ l ∈ ls, ls.foldl (fun m l => min m l.2) m ≤ l.2 := by
  induction ls generalizing m with
  | nil => simp
  | cons l ls ih =>
    intro l' hl'
    simp only [List.foldl_cons]
    rcases List.mem_cons.mp hl' with rfl | hl'
    · exact Nat.le_trans (foldl_min_le_init _ _) (Nat.min_le_right _ _)
    · exact ih _ l' hl'

/-- The floor is at or below every lease. -/
theorem gcFloor_le_lease (s : GState) (keep bound : Nat) : ∀ l ∈ s.leases, gcFloor s keep bound ≤ l.2 :=
  foldl_min_le _ _

/-- Collection keeps every checkpoint at or above its floor, and every run a kept one names. -/
theorem collect_keeps (s : GState) (keep bound : Nat) (hs : ∀ c ∈ s.ckpts, ∀ x ∈ c.runs, x ∈ s.runs)
    (c : Ckpt) (hc : c ∈ s.ckpts) (hf : gcFloor s keep bound ≤ c.ver) :
    c ∈ (collect s keep bound).ckpts ∧ ∀ x ∈ c.runs, x ∈ (collect s keep bound).runs := by
  have hk : c ∈ (collect s keep bound).ckpts := by
    simp only [collect, List.mem_filter, decide_eq_true_eq]
    exact ⟨hc, hf⟩
  refine ⟨hk, fun x hx => ?_⟩
  simp only [collect, List.mem_filter, List.any_eq_true, decide_eq_true_eq] at hk ⊢
  exact ⟨hs c hc x hx, c, hk, hx⟩

theorem collect_inv (s : GState) (keep bound : Nat) (hs : GInv s) : GInv (collect s keep bound) := by
  obtain ⟨hw, hr⟩ := hs
  constructor
  · intro c hc x hx
    have hc' : c ∈ s.ckpts ∧ gcFloor s keep bound ≤ c.ver := by
      simpa [collect] using hc
    exact (collect_keeps s keep bound hw c hc'.1 hc'.2).2 x hx
  · intro p hp
    obtain ⟨⟨c, hc, hv⟩, l, hl, hle⟩ := hr p hp
    have hf := gcFloor_le_lease s keep bound _ hl
    refine ⟨⟨c, (collect_keeps s keep bound hw c hc (by simp only at hf; omega)).1, hv⟩, l, hl, hle⟩

theorem gstep_inv (s s' : GState) (a : GStep) (hs : GInv s) (h : gstep s a = some s') : GInv s' := by
  obtain ⟨hw, hr⟩ := hs
  cases a with
  | publish v rs =>
    simp only [gstep] at h
    split at h
    · cases h
      constructor
      · intro c hc x hx
        rcases List.mem_append.mp hc with hc | hc
        · exact List.mem_append_left _ (hw c hc x hx)
        · simp only [List.mem_singleton] at hc
          subst hc
          exact List.mem_append_right _ hx
      · intro p hp
        obtain ⟨⟨c, hc, hv⟩, hl⟩ := hr p hp
        exact ⟨⟨c, List.mem_append_left _ hc, hv⟩, hl⟩
    · cases h
  | lease r v =>
    simp only [gstep] at h
    split at h
    · next hc =>
      cases h
      refine ⟨hw, fun p hp => ?_⟩
      obtain ⟨hck, l, hl, hle⟩ := hr p hp
      refine ⟨hck, ?_⟩
      by_cases hpr : p.1 = r
      · have := List.all_eq_true.mp hc p hp
        simp only [decide_eq_true_eq] at this
        exact ⟨v, by simp [hpr], this hpr⟩
      · exact ⟨l, List.mem_cons_of_mem _ (by simp [hl, hpr]), hle⟩
    · cases h
  | attach r v =>
    simp only [gstep] at h
    split at h
    · next hc =>
      cases h
      refine ⟨hw, fun p hp => ?_⟩
      rcases List.mem_cons.mp hp with rfl | hp
      · obtain ⟨h1, h2⟩ := hc
        obtain ⟨c, hc1, hc2⟩ := List.any_eq_true.mp h1
        obtain ⟨l, hl1, hl2⟩ := List.any_eq_true.mp h2
        simp only [decide_eq_true_eq] at hc2 hl2
        refine ⟨⟨c, hc1, hc2⟩, l.2, ?_, hl2.2⟩
        rw [← hl2.1]
        exact hl1
      · exact hr p hp
    · cases h
  | release r v =>
    simp only [gstep] at h
    cases h
    exact ⟨hw, fun p hp => hr p (List.mem_filter.mp hp).1⟩
  | expire r =>
    simp only [gstep] at h
    cases h
    refine ⟨hw, fun p hp => ?_⟩
    have hp' := List.mem_filter.mp hp
    obtain ⟨hck, l, hl, hle⟩ := hr p hp'.1
    refine ⟨hck, l, List.mem_filter.mpr ⟨hl, ?_⟩, hle⟩
    simpa using hp'.2
  | collect keep bound =>
    simp only [gstep] at h
    cases h
    exact collect_inv s keep bound ⟨hw, hr⟩

/-- Runs steps in order; a step that does not apply leaves the state as it was. -/
def grun (s : GState) : List GStep → GState
  | [] => s
  | a :: rest => grun ((gstep s a).getD s) rest

theorem grun_inv (s : GState) (as : List GStep) (hs : GInv s) : GInv (grun s as) := by
  induction as generalizing s with
  | nil => exact hs
  | cons a rest ih =>
    apply ih
    cases h : gstep s a with
    | none => exact hs
    | some s' => exact gstep_inv s s' a hs h

/-- No replica reads a deleted run: the checkpoint it reads is published with all of its runs. -/
theorem reads_published (s : GState) (hs : GInv s) (p : Nat × Nat) (hp : p ∈ s.reading) :
    ∃ c ∈ s.ckpts, c.ver = p.2 ∧ ∀ x ∈ c.runs, x ∈ s.runs := by
  obtain ⟨hw, hr⟩ := hs
  obtain ⟨⟨c, hc, hv⟩, _⟩ := hr p hp
  exact ⟨c, hc, hv, hw c hc⟩

/-- The empty store satisfies the invariant, so every run of steps from it does. -/
theorem empty_inv : GInv ⟨[], [], [], []⟩ := by
  constructor <;> simp

end Wvlet.Oltp
