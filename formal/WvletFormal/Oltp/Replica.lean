/-
Licensed under the Apache License, Version 2.0.

Reads at a version on a replica of the OLTP engine (plans/2026-12-12-oltp-engine.md, "Storage"
and "Client replicas").

A replica applies the log in order into a versioned store: every write of version n becomes an
entry (key, n, value), appended after the earlier ones, as an LSM keyed by (key, version) holds
them. A read of key k at version v takes the last entry of k with a version at or below v.

- `replica_reads_prefix`: a replica that applied versions 1..a, read at v ≤ a, equals the state
  after the log prefix 1..v (`stateAt`).
- `read_per_key`: a read depends only on the entries of its key, in their order, so merging
  sorted runs that keep each key's entries in order changes no read.
- `gc_keeps_reads`: dropping every entry that a later entry of the same key at or below a horizon
  h shadows keeps every read at v ≥ h.

A client replica (M5) starts from a checkpoint instead of the whole log: the entries of versions
1..F that a store published, valid for reads at or above its horizon h (`ValidBase`). It then takes
batches of the log tail and may switch to a newer checkpoint (`rstep`).

- `checkpoint_valid`: the store's compacted prefix `gc h (replica log F)` is a valid checkpoint.
- `rstep_inv`, `rrun_inv`: tail batches that repeat versions are no-ops, a batch that skips versions
  is rejected, and a switch keeps the tail above the new checkpoint, so the replica's entries stay
  the checkpoint's followed by the log's versions after it.
- `replica_reads`: on such a replica, a read at v from the checkpoint's horizon to the applied
  version equals the state after the log prefix 1..v.
- `read_blocks`: a read that skips every block without its key reads the same, so a replica need
  fetch only the blocks whose key range covers the key.
- `read_your_writes`: a read that waits until the replica applied the session's token sees the
  last value the session's commit at c ≤ token wrote to a key, unless a later version wrote it.
-/
import WvletFormal.Oltp.Commit

namespace Wvlet.Oltp

/-- An entry of the versioned store. -/
structure Ver (K V : Type) where
  key : K
  ver : Nat
  val : Option V

variable {K V : Type} [DecidableEq K]

/-- The entries of version n. -/
def entries (n : Nat) (ws : Writes K V) : List (Ver K V) := ws.map fun w => ⟨w.1, n, w.2⟩

/-- The entries of a log whose first write set is version n. -/
def buildFrom : Nat → List (Writes K V) → List (Ver K V)
  | _, [] => []
  | n, ws :: rest => entries n ws ++ buildFrom (n + 1) rest

/-- The store of a replica that applied versions 1..a. -/
def replica (log : List (Writes K V)) (a : Nat) : List (Ver K V) := buildFrom 1 (log.take a)

/-- The last entry of k at or below v, starting from d. -/
def readFrom (d : Option V) (st : List (Ver K V)) (v : Nat) (k : K) : Option V :=
  st.foldl (fun acc e => if e.key = k ∧ e.ver ≤ v then e.val else acc) d

/-- A read of k at version v. -/
def readAt (st : List (Ver K V)) (v : Nat) (k : K) : Option V := readFrom none st v k

theorem readFrom_append (d : Option V) (a b : List (Ver K V)) (v : Nat) (k : K) :
    readFrom d (a ++ b) v k = readFrom (readFrom d a v k) b v k := by
  simp [readFrom, List.foldl_append]

theorem readFrom_above (d : Option V) (st : List (Ver K V)) (v : Nat) (k : K)
    (h : ∀ e ∈ st, v < e.ver) : readFrom d st v k = d := by
  induction st generalizing d with
  | nil => rfl
  | cons e st ih =>
    have he : ¬ (e.key = k ∧ e.ver ≤ v) := fun hc => by have := h e (by simp); omega
    simp only [readFrom, List.foldl_cons, he, ↓reduceIte] at ih ⊢
    exact ih d (fun e' h' => h e' (by simp [h']))

omit [DecidableEq K] in
theorem buildFrom_ver (n : Nat) (log : List (Writes K V)) : ∀ e ∈ buildFrom n log, n ≤ e.ver := by
  induction log generalizing n with
  | nil => simp [buildFrom]
  | cons ws rest ih =>
    intro e he
    simp only [buildFrom, List.mem_append] at he
    rcases he with he | he
    · simp only [entries, List.mem_map] at he
      obtain ⟨w, _, rfl⟩ := he
      exact Nat.le_refl _
    · have := ih (n + 1) e he; omega

theorem readFrom_entries (d : Option V) (n v : Nat) (ws : Writes K V) (k : K) (h : n ≤ v) :
    readFrom d (entries n ws) v k = ws.foldl (fun acc w => if w.1 = k then w.2 else acc) d := by
  induction ws generalizing d with
  | nil => rfl
  | cons w ws ih =>
    simp only [entries, List.map_cons, readFrom, List.foldl_cons] at ih ⊢
    rw [← ih]
    congr 1
    by_cases hk : w.1 = k <;> simp [hk, h]

theorem buildFrom_reads (log : List (Writes K V)) (n m : Nat) (s : State K V) (k : K) :
    readFrom (s k) (buildFrom (n + 1) log) (n + m) k = applyAll s (log.take m) k := by
  induction log generalizing n m s with
  | nil => simp [buildFrom, readFrom, applyAll]
  | cons ws rest ih =>
    simp only [buildFrom, readFrom_append]
    cases m with
    | zero =>
      have h1 : ∀ e ∈ entries (n + 1) ws, n + 0 < e.ver := by
        intro e he
        simp only [entries, List.mem_map] at he
        obtain ⟨w, _, rfl⟩ := he
        show n + 0 < n + 1
        omega
      have h2 : ∀ e ∈ buildFrom (n + 1 + 1) rest, n + 0 < e.ver := by
        intro e he
        have := buildFrom_ver _ _ e he
        omega
      rw [readFrom_above _ _ _ _ h1, readFrom_above _ _ _ _ h2]
      rfl
    | succ m =>
      rw [readFrom_entries _ _ _ _ _ (by omega)]
      have := ih (n + 1) m (apply s ws)
      rw [show n + 1 + m = n + (m + 1) by omega] at this
      exact this

/-- A replica that applied versions 1..a reads, at v ≤ a, the state after the log prefix 1..v. -/
theorem replica_reads_prefix (log : List (Writes K V)) (a v : Nat) (k : K) (h : v ≤ a) :
    readAt (replica log a) v k = stateAt log v k := by
  have := buildFrom_reads (log.take a) 0 v State.empty k
  rw [Nat.zero_add, Nat.zero_add, List.take_take, Nat.min_eq_left h] at this
  exact this

/-- A read depends only on the entries of its key, in their order. -/
theorem read_per_key (d : Option V) (st : List (Ver K V)) (v : Nat) (k : K) :
    readFrom d st v k = readFrom d (st.filter fun e => e.key = k) v k := by
  induction st generalizing d with
  | nil => rfl
  | cons e st ih =>
    by_cases hk : e.key = k
    · simp only [readFrom, List.foldl_cons, List.filter_cons, hk, decide_true, ↓reduceIte,
        true_and] at ih ⊢
      exact ih _
    · simp only [readFrom, List.foldl_cons, List.filter_cons, hk, decide_false, ↓reduceIte,
        false_and, Bool.false_eq_true] at ih ⊢
      exact ih _

/-- Drop the entries that a later entry of the same key at or below h shadows. -/
def gc (h : Nat) : List (Ver K V) → List (Ver K V)
  | [] => []
  | e :: rest =>
    if rest.any (fun e' => e'.key = e.key ∧ e'.ver ≤ h) then gc h rest else e :: gc h rest

theorem readFrom_indep (d d' : Option V) (st : List (Ver K V)) (v : Nat) (k : K)
    (h : st.any (fun e => e.key = k ∧ e.ver ≤ v) = true) : readFrom d st v k = readFrom d' st v k := by
  induction st generalizing d d' with
  | nil => simp at h
  | cons e st ih =>
    simp only [readFrom, List.foldl_cons] at ih ⊢
    by_cases he : e.key = k ∧ e.ver ≤ v
    · simp only [he, and_self, ↓reduceIte]
    · simp only [he, ↓reduceIte]
      apply ih
      simp only [List.any_cons, Bool.or_eq_true, decide_eq_true_eq] at h
      rcases h with h | h
      · exact absurd h he
      · exact h

/-- Dropping versions shadowed at or below h keeps every read at v ≥ h. -/
theorem gc_keeps_reads (h v : Nat) (hv : h ≤ v) (d : Option V) (st : List (Ver K V)) (k : K) :
    readFrom d (gc h st) v k = readFrom d st v k := by
  induction st generalizing d with
  | nil => rfl
  | cons e rest ih =>
    simp only [gc]
    split
    · next hs =>
      rw [ih]
      simp only [readFrom, List.foldl_cons]
      by_cases he : e.key = k ∧ e.ver ≤ v
      · simp only [he, and_self, ↓reduceIte]
        apply readFrom_indep
        simp only [List.any_eq_true, decide_eq_true_eq] at hs ⊢
        obtain ⟨e', h1, h2, h3⟩ := hs
        exact ⟨e', h1, by rw [h2, he.1], by omega⟩
      · simp only [he, ↓reduceIte]
    · simp only [readFrom, List.foldl_cons] at ih ⊢
      exact ih _


/-! ### Client replicas started from a checkpoint -/

omit [DecidableEq K] in
theorem buildFrom_append (n : Nat) (a b : List (Writes K V)) :
    buildFrom n (a ++ b) = buildFrom n a ++ buildFrom (n + a.length) b := by
  induction a generalizing n with
  | nil => simp [buildFrom]
  | cons ws rest ih =>
    simp only [List.cons_append, buildFrom, ih, List.append_assoc, List.length_cons]
    rw [show n + 1 + rest.length = n + (rest.length + 1) by omega]

omit [DecidableEq K] in
theorem buildFrom_ver_lt (n : Nat) (log : List (Writes K V)) :
    ∀ e ∈ buildFrom n log, e.ver < n + log.length := by
  induction log generalizing n with
  | nil => simp [buildFrom]
  | cons ws rest ih =>
    intro e he
    simp only [buildFrom, List.mem_append] at he
    rcases he with he | he
    · simp only [entries, List.mem_map] at he
      obtain ⟨w, _, rfl⟩ := he
      simp only [List.length_cons]
      omega
    · have := ih (n + 1) e he
      simp only [List.length_cons]
      omega

omit [DecidableEq K] in
/-- Keeping the entries above m drops the versions before m + 1. -/
theorem filter_buildFrom (n m : Nat) (log : List (Writes K V)) (h : n ≤ m + 1) :
    (buildFrom n log).filter (fun e => decide (m < e.ver)) = buildFrom (m + 1) (log.drop (m + 1 - n)) := by
  induction log generalizing n with
  | nil => simp [buildFrom]
  | cons ws rest ih =>
    by_cases hn : n = m + 1
    · subst hn
      simp only [Nat.sub_self, List.drop_zero]
      apply List.filter_eq_self.mpr
      intro e he
      have := buildFrom_ver (m + 1) (ws :: rest) e he
      simp only [decide_eq_true_eq]
      omega
    · simp only [buildFrom, List.filter_append]
      have h1 : (entries n ws).filter (fun e => decide (m < e.ver)) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro e he
        simp only [entries, List.mem_map] at he
        obtain ⟨w, _, rfl⟩ := he
        simp only [decide_eq_true_eq]
        omega
      rw [h1, ih (n + 1) (by omega), List.nil_append,
        show m + 1 - n = (m + 1 - (n + 1)) + 1 by omega, List.drop_succ_cons]

/-- A read of the first a versions at v reads the state after the prefix 1..min v a. -/
theorem replica_reads_min (log : List (Writes K V)) (a v : Nat) (k : K) :
    readAt (replica log a) v k = stateAt log (min v a) k := by
  have := buildFrom_reads (log.take a) 0 v State.empty k
  rw [Nat.zero_add, Nat.zero_add, List.take_take] at this
  exact this

/--
A checkpoint at version F with horizon h: entries of versions at most F that read, at every
v ≥ h, as the log prefix 1..min v F does.
-/
def ValidBase (log : List (Writes K V)) (f h : Nat) (b : List (Ver K V)) : Prop :=
  (∀ e ∈ b, e.ver ≤ f) ∧ ∀ v k, h ≤ v → readAt b v k = stateAt log (min v f) k

theorem mem_gc (h : Nat) (st : List (Ver K V)) : ∀ e ∈ gc h st, e ∈ st := by
  induction st with
  | nil => simp [gc]
  | cons x rest ih =>
    intro e he
    simp only [gc] at he
    split at he
    · exact List.mem_cons_of_mem _ (ih e he)
    · rcases List.mem_cons.mp he with rfl | he
      · exact List.mem_cons_self
      · exact List.mem_cons_of_mem _ (ih e he)

/-- The store's prefix 1..F, compacted at h ≤ F, is a checkpoint. -/
theorem checkpoint_valid (log : List (Writes K V)) (f h : Nat) :
    ValidBase log f h (gc h (replica log f)) := by
  constructor
  · intro e he
    have := buildFrom_ver_lt 1 (log.take f) e (mem_gc h _ e he)
    have hl := List.length_take_le f log
    omega
  · intro v k hv
    rw [readAt, gc_keeps_reads h v hv, ← readAt, replica_reads_min]

/-- A client replica: a checkpoint, the newest version applied, and the tail after the checkpoint. -/
structure RState (K V : Type) where
  ckpt : Nat
  gcAt : Nat
  applied : Nat
  base : List (Ver K V)
  tail : List (Ver K V)

/-- The replica's entries: the checkpoint's, then the tail's. -/
def RState.store (s : RState K V) : List (Ver K V) := s.base ++ s.tail

/-- A replica started from checkpoint `b` at version f with horizon h. -/
def boot (f h : Nat) (b : List (Ver K V)) : RState K V := ⟨f, h, f, b, []⟩

/-- The replica agrees with the log: a valid checkpoint, then the log's versions after it. -/
def RInv (log : List (Writes K V)) (s : RState K V) : Prop :=
  s.gcAt ≤ s.ckpt ∧ s.ckpt ≤ s.applied ∧ s.applied ≤ log.length ∧
    ValidBase log s.ckpt s.gcAt s.base ∧
    s.tail = buildFrom (s.ckpt + 1) ((log.drop s.ckpt).take (s.applied - s.ckpt))

/-- What a replica receives: a tail batch of versions first..last, or a newer checkpoint. -/
inductive RStep (K V : Type) where
  | tail (first last : Nat)
  | switch (f h : Nat) (b : List (Ver K V))

/--
A tail batch applies when it starts at or before the next version; only its part after the
applied version is taken. A checkpoint switch applies when it is not older than the current one;
the tail keeps the entries above it.
-/
def rstep (log : List (Writes K V)) (s : RState K V) : RStep K V → Option (RState K V)
  | .tail first last =>
    if first ≤ s.applied + 1 ∧ last ≤ log.length then
      if last ≤ s.applied then some s
      else some ⟨s.ckpt, s.gcAt, last, s.base,
        s.tail ++ buildFrom (s.applied + 1) ((log.drop s.applied).take (last - s.applied))⟩
    else none
  | .switch f h b =>
    if s.ckpt ≤ f ∧ h ≤ f ∧ f ≤ log.length then
      some ⟨f, h, max s.applied f, b, s.tail.filter fun e => decide (f < e.ver)⟩
    else none

theorem boot_inv (log : List (Writes K V)) (f h : Nat) (b : List (Ver K V)) (hf : h ≤ f)
    (hl : f ≤ log.length) (hb : ValidBase log f h b) : RInv log (boot f h b) := by
  refine ⟨hf, Nat.le_refl _, hl, hb, ?_⟩
  simp [boot, buildFrom]

theorem rstep_inv (log : List (Writes K V)) (s s' : RState K V) (a : RStep K V)
    (hs : RInv log s) (hb : ∀ f h b, a = .switch f h b → ValidBase log f h b)
    (h : rstep log s a = some s') : RInv log s' := by
  obtain ⟨h1, h2, h3, h4, h5⟩ := hs
  cases a with
  | tail first last =>
    simp only [rstep] at h
    split at h
    · next hc =>
      split at h
      · cases h; exact ⟨h1, h2, h3, h4, h5⟩
      · next hlt =>
        cases h
        unfold RInv; dsimp only
        refine ⟨h1, by omega, hc.2, h4, ?_⟩
        have hlen : ((log.drop s.ckpt).take (s.applied - s.ckpt)).length = s.applied - s.ckpt := by
          simp only [List.length_take, List.length_drop]; omega
        have hd : (log.drop s.ckpt).drop (s.applied - s.ckpt) = log.drop s.applied := by
          rw [List.drop_drop]; congr 1; omega
        rw [h5, show last - s.ckpt = (s.applied - s.ckpt) + (last - s.applied) by omega,
          List.take_add, buildFrom_append, hlen, hd,
          show s.ckpt + 1 + (s.applied - s.ckpt) = s.applied + 1 by omega]
    · cases h
  | switch f hz b =>
    simp only [rstep] at h
    split at h
    · next hc =>
      cases h
      unfold RInv; dsimp only
      refine ⟨hc.2.1, Nat.le_max_right _ _, by omega, hb f hz b rfl, ?_⟩
      rw [h5, filter_buildFrom _ _ _ (by omega), show f + 1 - (s.ckpt + 1) = f - s.ckpt by omega,
        List.drop_take, List.drop_drop]
      congr 2
      · simp only [Nat.max_def]; split <;> omega
      · congr 1; omega
    · cases h

/-- Runs steps in order; a step that does not apply leaves the replica as it was. -/
def rrun (log : List (Writes K V)) (s : RState K V) : List (RStep K V) → RState K V
  | [] => s
  | a :: rest => rrun log ((rstep log s a).getD s) rest

theorem rrun_inv (log : List (Writes K V)) (s : RState K V) (as : List (RStep K V))
    (hs : RInv log s) (hb : ∀ f h b, RStep.switch f h b ∈ as → ValidBase log f h b) :
    RInv log (rrun log s as) := by
  induction as generalizing s with
  | nil => exact hs
  | cons a rest ih =>
    apply ih
    · cases hst : rstep log s a with
      | none => exact hs
      | some s' =>
        exact rstep_inv log s s' a hs (fun f h b he => hb f h b (by simp [he])) hst
    · exact fun f h b hm => hb f h b (List.mem_cons_of_mem _ hm)

/-- A replica that agrees with the log reads, at v from its horizon to its applied version, the
state after the log prefix 1..v. -/
theorem replica_reads (log : List (Writes K V)) (s : RState K V) (hs : RInv log s) (v : Nat) (k : K)
    (hv1 : s.gcAt ≤ v) (hv2 : v ≤ s.applied) : readAt s.store v k = stateAt log v k := by
  obtain ⟨h1, h2, h3, ⟨_, hb2⟩, h5⟩ := hs
  simp only [RState.store, readAt, readFrom_append]
  rw [← readAt, hb2 v k hv1, h5]
  by_cases hvf : v ≤ s.ckpt
  · rw [Nat.min_eq_left hvf, readFrom_above]
    intro e he
    have := buildFrom_ver _ _ e he
    omega
  · rw [Nat.min_eq_right (by omega)]
    have := buildFrom_reads ((log.drop s.ckpt).take (s.applied - s.ckpt)) s.ckpt (v - s.ckpt)
      (stateAt log s.ckpt) k
    rw [show s.ckpt + (v - s.ckpt) = v by omega] at this
    rw [this, List.take_take, Nat.min_eq_left (by omega : v - s.ckpt ≤ s.applied - s.ckpt)]
    simp only [stateAt]
    rw [← applyAll_append, ← List.take_add, show s.ckpt + (v - s.ckpt) = v by omega]

/-- A read that skips blocks without its key reads the same as one over every block. -/
theorem read_blocks (d : Option V) (bs : List (List (Ver K V))) (p : List (Ver K V) → Bool)
    (v : Nat) (k : K) (h : ∀ b ∈ bs, p b = false → ∀ e ∈ b, e.key ≠ k) :
    readFrom d (bs.filter p).flatten v k = readFrom d bs.flatten v k := by
  rw [read_per_key, read_per_key d bs.flatten]
  congr 1
  induction bs with
  | nil => rfl
  | cons b bs ih =>
    have ih' := ih (fun b' hb' => h b' (List.mem_cons_of_mem _ hb'))
    simp only [List.filter_cons]
    split
    · simp only [List.flatten_cons, List.filter_append, ih']
    · next hp =>
      have hnil : b.filter (fun e => decide (e.key = k)) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro e he
        simpa using h b List.mem_cons_self (by simpa using hp) e he
      simp only [List.flatten_cons, List.filter_append, hnil, List.nil_append, ih']

/-- A read with session token t: it waits until the replica applied t, then reads the latest. -/
def readSince (s : RState K V) (t : Nat) (k : K) : Option (Option V) :=
  if t ≤ s.applied then some (readAt s.store s.applied k) else none

/--
Read-your-writes: once the replica applied the session's token t, a read sees the state after the
session's commit at c ≤ t for every key no later applied version wrote.
-/
theorem read_your_writes (log : List (Writes K V)) (s : RState K V) (hs : RInv log s) (t c : Nat)
    (k : K) (hc : c ≤ t) (ht : t ≤ s.applied)
    (hlater : ∀ e ∈ (log.take s.applied).drop c, ∀ w ∈ e, w.1 ≠ k) :
    readSince s t k = some (stateAt log c k) := by
  have hs' := hs
  obtain ⟨h1, h2, h3, _, _⟩ := hs'
  simp only [readSince, ht, ↓reduceIte, Option.some.injEq]
  rw [replica_reads log s hs s.applied k (by omega) (Nat.le_refl _)]
  have hu := stateAt_unwritten (log.take s.applied) c k hlater
  have hl : (log.take s.applied).length = s.applied := by simp only [List.length_take]; omega
  simp only [stateAt, List.take_take, hl, Nat.min_eq_left (by omega : c ≤ s.applied),
    Nat.min_self] at hu
  simp only [stateAt]
  exact hu.symm

end Wvlet.Oltp
