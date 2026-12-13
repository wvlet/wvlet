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

end Wvlet.Oltp
