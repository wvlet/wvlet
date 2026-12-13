/-
Licensed under the Apache License, Version 2.0.

The batch subscription of OLTP tables into L-Store (plans/2026-12-13-oltp-m3-lstore-mirror.md).

The mirror is a row set `(key, value)` in L-Store, with the OLTP version it reflects (its cursor,
the table property `wvlet.oltp.version`). A batch from f to a cut t takes the write sets of
versions f+1..t, keeps the last write of each key (`net`), and rewrites the rows by key: rows of
changed keys go, and the changed keys that still exist come back with their new values
(`rewrite`). Its commit records `oltp:<id>` → t in `reads`, and L-Store accepts it only when t is
above the cursor. A re-seed replaces the rows with a snapshot at t under the same rule.

- `rewrite_apply` / `rewrite_keyed`: the keyed rewrite of a batch's net changes reads as applying
  the batch's writes in order, and keeps keys unique.
- `batch_from_older`: a batch from any f at or below the mirror's version c, cut at t ≥ c, gives
  the state at t, so a batch built from a stale cursor is still correct.
- `mirror_at_cursor` / `mirror_reads_as_replica`: under any sequence of batches and re-seeds the
  subscriber may attempt (stale, duplicate, and retried ones included), the mirror equals
  `stateAt log cursor`, the snapshot a replica reads at that version (`replica_reads_prefix`).
- `retry_noop`: an attempt that landed is rejected when retried, so a retry after an unknown
  result changes nothing.
- `step_cursor` / `batch_progress`: the cursor only grows, and a batch cut after it lands.
-/
import WvletFormal.Oltp.Commit
import WvletFormal.Oltp.Replica

namespace Wvlet.Oltp.Mirror

open Wvlet.Oltp

variable {K V : Type} [DecidableEq K]

/-- The last entry of k, starting from d. -/
def lookD {α : Type} (d : Option α) (r : List (K × α)) (k : K) : Option α :=
  r.foldl (fun acc x => if x.1 = k then some x.2 else acc) d

/-- The value of k in a row set. -/
def look {α : Type} (r : List (K × α)) (k : K) : Option α := lookD none r k

/-- Keys are unique. -/
def Keyed {α : Type} (r : List (K × α)) : Prop := (r.map (·.1)).Nodup

/-- The last write of each key, in a list with unique keys. -/
def net (ws : Writes K V) : List (K × Option V) :=
  ws.foldl (fun acc w => acc.filter (fun e => e.1 ≠ w.1) ++ [w]) []

/-- The keyed rewrite: drop the rows of changed keys, then add the changed keys that exist. -/
def rewrite (rows : List (K × V)) (ws : Writes K V) : List (K × V) :=
  rows.filter (fun r => !writesKey ws r.1) ++ (net ws).filterMap (fun e => e.2.map (e.1, ·))

/-- The write sets of versions f+1..t. -/
def slice (log : List (Writes K V)) (f t : Nat) : List (Writes K V) := (log.drop f).take (t - f)

/-! ### Lookups -/

theorem lookD_append {α : Type} (d : Option α) (a b : List (K × α)) (k : K) :
    lookD d (a ++ b) k = lookD (lookD d a k) b k := by
  simp [lookD, List.foldl_append]

theorem lookD_cons {α : Type} (d : Option α) (x : K × α) (r : List (K × α)) (k : K) :
    lookD d (x :: r) k = lookD (if x.1 = k then some x.2 else d) r k := rfl

theorem lookD_nokey {α : Type} (d : Option α) (r : List (K × α)) (k : K)
    (h : ∀ x ∈ r, x.1 ≠ k) : lookD d r k = d := by
  induction r generalizing d with
  | nil => rfl
  | cons x r ih =>
    rw [lookD_cons, ite_eq_right (h x (by simp))]
    exact ih d (fun y hy => h y (by simp [hy]))

theorem lookD_some {α : Type} (d : Option α) (r : List (K × α)) (k : K) :
    lookD d r k = (look r k).or d := by
  induction r generalizing d with
  | nil => simp [lookD, look]
  | cons x r ih =>
    simp only [look, lookD, List.foldl_cons] at ih ⊢
    rw [ih, ih (if x.1 = k then some x.2 else none)]
    by_cases hx : x.1 = k <;> simp [hx]

theorem look_mem {α : Type} (r : List (K × α)) (x : K × α) (hx : x ∈ r) : look r x.1 ≠ none := by
  obtain ⟨l1, l2, rfl⟩ := List.append_of_mem hx
  rw [look, lookD_append, lookD_cons, ite_eq_left rfl, lookD_some]
  cases look l2 x.1 <;> simp

theorem look_none_iff {α : Type} (r : List (K × α)) (k : K) :
    look r k = none ↔ ∀ x ∈ r, x.1 ≠ k := by
  constructor
  · intro h x hx hk
    subst hk
    exact look_mem r x hx h
  · exact lookD_nokey none r k

theorem lookD_filter_keep {α : Type} (p : K × α → Bool) (d : Option α) (r : List (K × α)) (k : K)
    (h : ∀ x ∈ r, x.1 = k → p x = true) : lookD d (r.filter p) k = lookD d r k := by
  induction r generalizing d with
  | nil => rfl
  | cons x r ih =>
    have h' : ∀ y ∈ r, y.1 = k → p y = true := fun y hy => h y (by simp [hy])
    by_cases hp : p x = true
    · rw [List.filter_cons_of_pos hp, lookD_cons, lookD_cons]
      exact ih _ h'
    · rw [List.filter_cons_of_neg hp, lookD_cons]
      have : ¬ x.1 = k := fun e => hp (h x (by simp) e)
      rw [ite_eq_right this]
      exact ih d h'

theorem look_filter_ne {α : Type} (r : List (K × α)) (j k : K) :
    look (r.filter (fun e => e.1 ≠ j)) k = if j = k then none else look r k := by
  by_cases hj : j = k
  · subst hj
    rw [ite_eq_left rfl, look_none_iff]
    intro x hx
    simp only [List.mem_filter, decide_eq_true_eq] at hx
    exact hx.2
  · rw [ite_eq_right hj, look, look]
    apply lookD_filter_keep
    intro x _ hx
    simp only [ne_eq, decide_eq_true_eq]
    intro e
    exact hj (e ▸ hx)

theorem look_net (ws : Writes K V) (k : K) : look (net ws) k = look ws k := by
  suffices h : ∀ acc : List (K × Option V), look (ws.foldl
      (fun acc w => acc.filter (fun e => e.1 ≠ w.1) ++ [w]) acc) k = lookD (look acc k) ws k by
    exact h []
  induction ws with
  | nil => intro acc; rfl
  | cons w ws ih =>
    intro acc
    rw [List.foldl_cons, ih, lookD_cons]
    congr 1
    rw [look, lookD_append, ← look, look_filter_ne]
    by_cases hw : w.1 = k
    · simp [hw, lookD]
    · rw [ite_eq_right hw, lookD_cons, ite_eq_right hw]
      rfl

theorem net_keyed (ws : Writes K V) : Keyed (net ws) := by
  suffices h : ∀ acc : List (K × Option V), Keyed acc → Keyed (ws.foldl
      (fun acc w => acc.filter (fun e => e.1 ≠ w.1) ++ [w]) acc) by
    exact h [] List.nodup_nil
  induction ws with
  | nil => intro acc h; exact h
  | cons w ws ih =>
    intro acc h
    apply ih
    unfold Keyed at h ⊢
    rw [List.map_append, List.nodup_append]
    refine ⟨(List.Sublist.map _ List.filter_sublist).nodup h, by simp, ?_⟩
    intro a ha b hb
    simp only [List.mem_map, List.mem_filter, ne_eq, decide_eq_true_eq] at ha
    obtain ⟨x, ⟨_, hx⟩, rfl⟩ := ha
    simp only [List.map_cons, List.map_nil, List.mem_singleton] at hb
    rw [hb]
    exact hx

/-- A state read of k after `ws` is the last write of k, or the state's value. -/
theorem apply_look (s : State K V) (ws : Writes K V) (k : K) :
    apply s ws k = (look ws k).getD (s k) := by
  suffices h : ∀ o : Option (Option V),
      ws.foldl (fun acc w => if w.1 = k then w.2 else acc) (o.getD (s k)) =
        (lookD o ws k).getD (s k) by
    exact h none
  induction ws with
  | nil => intro o; rfl
  | cons w ws ih =>
    intro o
    rw [List.foldl_cons, lookD_cons]
    by_cases hw : w.1 = k
    · rw [ite_eq_left hw, ite_eq_left hw]
      exact ih (some w.2)
    · rw [ite_eq_right hw, ite_eq_right hw]
      exact ih o

theorem look_filterMap (l : List (K × Option V)) (hl : Keyed l) (k : K) :
    look (l.filterMap (fun e => e.2.map (e.1, ·))) k = (look l k).bind id := by
  induction l with
  | nil => rfl
  | cons e l ih =>
    simp only [Keyed, List.map_cons, List.nodup_cons, List.mem_map] at hl
    have hnot : ∀ x ∈ l, x.1 ≠ e.1 := fun x hx h => hl.1 ⟨x, hx, h⟩
    have hfm : ∀ x ∈ l.filterMap (fun e => e.2.map (e.1, ·)), x.1 ≠ e.1 := by
      intro x hx
      simp only [List.mem_filterMap, Option.map_eq_some_iff] at hx
      obtain ⟨y, hy, v, _, rfl⟩ := hx
      exact hnot y hy
    by_cases hk : e.1 = k
    · subst hk
      have h2 : look (e :: l) e.1 = some e.2 := by
        rw [look, lookD_cons, ite_eq_left rfl]
        exact lookD_nokey _ _ _ hnot
      rw [h2]
      cases he : e.2 with
      | none =>
        rw [List.filterMap_cons, he, Option.map_none]
        exact lookD_nokey _ _ _ hfm
      | some v =>
        rw [List.filterMap_cons, he, Option.map_some, look, lookD_cons, ite_eq_left rfl]
        exact lookD_nokey _ _ _ hfm
    · have ih' := ih hl.2
      cases he : e.2 with
      | none =>
        rw [List.filterMap_cons, he, Option.map_none, ih', look, look, lookD_cons, ite_eq_right hk]
      | some v =>
        rw [List.filterMap_cons, he, Option.map_some, look, lookD_cons, ite_eq_right hk, ← look, ih',
          look, look, lookD_cons, ite_eq_right hk]

theorem writesKey_iff (ws : Writes K V) (k : K) : writesKey ws k = true ↔ ∃ w ∈ ws, w.1 = k := by
  simp [writesKey]

/-! ### The keyed rewrite -/

/-- The keyed rewrite of a write set's net changes reads as applying the writes in order. -/
theorem rewrite_apply (rows : List (K × V)) (ws : Writes K V) (k : K) :
    look (rewrite rows ws) k = apply (look rows) ws k := by
  rw [apply_look, rewrite, look, lookD_append, lookD_some, ← look,
    look_filterMap _ (net_keyed ws), look_net]
  cases hl : look ws k with
  | some o =>
    have hw : writesKey ws k = true := by
      rw [writesKey_iff]
      apply Classical.byContradiction
      intro hc
      have : look ws k = none := (look_none_iff ws k).mpr (fun w hw he => hc ⟨w, hw, he⟩)
      rw [hl] at this
      cases this
    have hnone : look (rows.filter (fun r => !writesKey ws r.1)) k = none := by
      rw [look_none_iff]
      intro x hx he
      simp only [List.mem_filter, Bool.not_eq_eq_eq_not, Bool.not_true] at hx
      rw [he, hw] at hx
      exact Bool.noConfusion hx.2
    rw [hnone]
    cases o <;> rfl
  | none =>
    have hn := (look_none_iff ws k).mp hl
    simp only [Option.bind_none, Option.none_or, Option.getD_none]
    rw [look, look]
    apply lookD_filter_keep
    intro x _ hx
    simp only [Bool.not_eq_eq_eq_not, Bool.not_true]
    cases hwx : writesKey ws x.1 with
    | false => rfl
    | true =>
      rw [writesKey_iff] at hwx
      obtain ⟨w, hw, he⟩ := hwx
      exact absurd (he.trans hx) (hn w hw)

/-- The keyed rewrite keeps keys unique. -/
theorem rewrite_keyed (rows : List (K × V)) (ws : Writes K V) (h : Keyed rows) :
    Keyed (rewrite rows ws) := by
  have hn := net_keyed ws
  unfold Keyed rewrite at *
  rw [List.map_append, List.nodup_append]
  refine ⟨(List.Sublist.map _ List.filter_sublist).nodup h, ?_, ?_⟩
  · have : ((net ws).filterMap (fun e => e.2.map (e.1, ·))).map (·.1) =
        ((net ws).filter (fun e => e.2.isSome)).map (·.1) := by
      generalize net ws = l
      induction l with
      | nil => rfl
      | cons e l ih => cases he : e.2 <;> simp [he, ih]
    rw [this]
    exact (List.Sublist.map _ List.filter_sublist).nodup hn
  · intro a ha b hb hab
    subst hab
    simp only [List.mem_map, List.mem_filter, Bool.not_eq_eq_eq_not, Bool.not_true] at ha
    obtain ⟨r, ⟨_, hr⟩, rfl⟩ := ha
    simp only [List.mem_map, List.mem_filterMap, Option.map_eq_some_iff] at hb
    obtain ⟨x, ⟨e, he, v, _, rfl⟩, hx⟩ := hb
    have hl : look ws e.1 ≠ none := by
      rw [← look_net]
      exact look_mem _ e he
    have hw : writesKey ws e.1 = true := by
      rw [writesKey_iff]
      apply Classical.byContradiction
      intro hc
      exact hl ((look_none_iff ws e.1).mpr (fun w hw he => hc ⟨w, hw, he⟩))
    simp only at hx
    rw [← hx, hw] at hr
    exact Bool.noConfusion hr

/-! ### Batches -/

theorem applyAll_flatten (s : State K V) (b : List (Writes K V)) :
    applyAll s b = apply s b.flatten := by
  induction b generalizing s with
  | nil => rfl
  | cons ws b ih =>
    simp only [applyAll, List.foldl_cons, List.flatten_cons] at ih ⊢
    rw [ih, apply_append]

theorem stateAt_slice (log : List (Writes K V)) (f t : Nat) (h : f ≤ t) :
    stateAt log t = applyAll (stateAt log f) (slice log f t) := by
  simp only [stateAt, slice]
  rw [← applyAll_append, ← List.take_add, Nat.add_sub_cancel' h]

omit [DecidableEq K] in
/-- Versions f+1..t split at any c between them. -/
theorem slice_split (log : List (Writes K V)) (f c t : Nat) (h1 : f ≤ c) (h2 : c ≤ t) :
    slice log f t = slice log f c ++ slice log c t := by
  simp only [slice]
  have : t - f = (c - f) + (t - c) := by omega
  rw [this, List.take_add, List.drop_drop, Nat.add_sub_cancel' h1]

/--
A batch that starts at or before the mirror's version c, and cuts at t ≥ c, still gives the state at
t: a key the batch writes takes its last value, and a key it doesn't write is unchanged from f to t.
So a commit built from a stale cursor is correct as long as it doesn't move the mirror back.
-/
theorem batch_from_older (log : List (Writes K V)) (rows : List (K × V)) (f c t : Nat)
    (h1 : f ≤ c) (h2 : c ≤ t) (hm : ∀ k, look rows k = stateAt log c k) (k : K) :
    look (rewrite rows (slice log f t).flatten) k = stateAt log t k := by
  rw [rewrite_apply, stateAt_slice log f t (Nat.le_trans h1 h2), applyAll_flatten, apply_look,
    apply_look]
  have : look rows = stateAt log c := funext hm
  rw [this]
  cases hl : look (slice log f t).flatten k with
  | some o => rfl
  | none =>
    simp only [Option.getD_none]
    rw [stateAt_slice log f c h1, applyAll_flatten, apply_look]
    rw [slice_split log f c t h1 h2, List.flatten_append, look, lookD_append, lookD_some,
      ← look] at hl
    cases hc : look (slice log f c).flatten k with
    | none => rfl
    | some o =>
      rw [hc] at hl
      simp at hl

/-- Rewriting the mirror at f with the net writes of versions f+1..t gives the state at t. -/
theorem batch_mirror (log : List (Writes K V)) (rows : List (K × V)) (f t : Nat) (h : f ≤ t)
    (hm : ∀ k, look rows k = stateAt log f k) (k : K) :
    look (rewrite rows (slice log f t).flatten) k = stateAt log t k :=
  batch_from_older log rows f f t (Nat.le_refl f) h hm k

/-! ### Subscription -/

/-- The mirror in L-Store: its rows and its cursor (`wvlet.oltp.version`). -/
structure Mirror (K V : Type) where
  rows : List (K × V)
  cursor : Nat

/-- A commit the subscriber attempts; its `reads` record `oltp:<id>` → t. -/
inductive Attempt (K V : Type) where
  /-- Versions f+1..t as a keyed rewrite. -/
  | batch (f t : Nat)
  /-- Replace the rows with a snapshot `rows` at t. -/
  | reseed (t : Nat) (rows : List (K × V))

def Attempt.cut : Attempt K V → Nat
  | .batch _ t => t
  | .reseed t _ => t

def Mirror.init : Mirror K V := ⟨[], 0⟩

/--
L-Store's commit rule (writer feature `oltp_mirror`): a commit recording `oltp:<id>` → t lands only
when t is above the version the mirrored tables it changes are at. The keyed rewrite applies to the
rows at the commit, which L-Store's `NoMatchingFileSince` check guarantees
(`WvletFormal/LogCatalog/Rewrite.lean`).
-/
def step (log : List (Writes K V)) (m : Mirror K V) : Attempt K V → Option (Mirror K V)
  | .batch f t => if t ≤ m.cursor then none else some ⟨rewrite m.rows (slice log f t).flatten, t⟩
  | .reseed t r => if t ≤ m.cursor then none else some ⟨r, t⟩

/--
What the subscriber may attempt: a batch from a cursor it read at some L-Store version (cursors
only grow, so it is at most the current one) to a committed OLTP version, or a re-seed with the
snapshot at a committed version.
-/
def Valid (log : List (Writes K V)) (m : Mirror K V) : Attempt K V → Prop
  | .batch f t => f ≤ m.cursor ∧ t ≤ log.length
  | .reseed t r => t ≤ log.length ∧ (∀ k, look r k = stateAt log t k) ∧ Keyed r

/-- The mirror states reachable by valid attempts. -/
inductive Reachable (log : List (Writes K V)) : Mirror K V → Prop where
  | init : Reachable log Mirror.init
  | step {m m' : Mirror K V} (a : Attempt K V) :
      Reachable log m → Valid log m a → step log m a = some m' → Reachable log m'

/-- The invariant: the mirror is the snapshot at its cursor. -/
structure Inv (log : List (Writes K V)) (m : Mirror K V) : Prop where
  mirror : ∀ k, look m.rows k = stateAt log m.cursor k
  keyed : Keyed m.rows
  committed : m.cursor ≤ log.length

theorem step_inv (log : List (Writes K V)) (m m' : Mirror K V) (a : Attempt K V)
    (hi : Inv log m) (hv : Valid log m a) (hs : step log m a = some m') : Inv log m' := by
  cases a with
  | batch f t =>
    simp only [step] at hs
    split at hs
    · cases hs
    · next hc =>
      cases hs
      obtain ⟨hf, ht⟩ := hv
      exact ⟨batch_from_older log m.rows f m.cursor t hf (by omega) hi.mirror,
        rewrite_keyed _ _ hi.keyed, ht⟩
  | reseed t r =>
    simp only [step] at hs
    split at hs
    · cases hs
    · cases hs
      obtain ⟨ht, hr, hk⟩ := hv
      exact ⟨hr, hk, ht⟩

theorem reachable_inv (log : List (Writes K V)) (m : Mirror K V) (h : Reachable log m) :
    Inv log m := by
  induction h with
  | init => exact ⟨fun _ => rfl, List.nodup_nil, Nat.zero_le _⟩
  | step a _ hv hs ih => exact step_inv log _ _ a ih hv hs

/-- Every reachable mirror equals the OLTP snapshot at its cursor. -/
theorem mirror_at_cursor (log : List (Writes K V)) (m : Mirror K V) (h : Reachable log m)
    (k : K) : look m.rows k = stateAt log m.cursor k :=
  (reachable_inv log m h).mirror k

/-- A mirror's rows read as a replica of the OLTP log at the mirror's cursor. -/
theorem mirror_reads_as_replica (log : List (Writes K V)) (m : Mirror K V)
    (h : Reachable log m) (a : Nat) (ha : m.cursor ≤ a) (k : K) :
    look m.rows k = readAt (replica log a) m.cursor k := by
  rw [replica_reads_prefix log a m.cursor k ha]
  exact mirror_at_cursor log m h k

/-- The cursor never moves back. -/
theorem step_cursor (log : List (Writes K V)) (m m' : Mirror K V) (a : Attempt K V)
    (hs : step log m a = some m') : m.cursor < m'.cursor ∧ m'.cursor = a.cut := by
  cases a with
  | batch f t =>
    simp only [step] at hs
    split at hs
    · cases hs
    · next hc => cases hs; exact ⟨show m.cursor < t by omega, rfl⟩
  | reseed t r =>
    simp only [step] at hs
    split at hs
    · cases hs
    · next hc => cases hs; exact ⟨show m.cursor < t by omega, rfl⟩

/-- A retry of an attempt that landed is rejected, so it changes nothing. -/
theorem retry_noop (log : List (Writes K V)) (m m' : Mirror K V) (a : Attempt K V)
    (hs : step log m a = some m') : step log m' a = none := by
  have := (step_cursor log m m' a hs).2
  cases a with
  | batch f t => simp [step, this, Attempt.cut]
  | reseed t r => simp [step, this, Attempt.cut]

/-- A batch from the current cursor to a later committed version lands. -/
theorem batch_progress (log : List (Writes K V)) (m : Mirror K V) (f t : Nat)
    (h : m.cursor < t) : (step log m (.batch f t)).isSome := by
  simp [step, Nat.not_le.mpr h]

end Wvlet.Oltp.Mirror
