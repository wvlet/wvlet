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

The mirror over files (plans/2026-12-13-oltp-mirror-mor-archive.md) refines the row set into data
files and delete files: merge-on-read cuts, compactions, retired delete files, and cuts read from
the log and then the archive keep `lmirror_at_cursor` and `lretry_noop`.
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

/-! ### Keyed lists in any order -/

theorem lookD_mem {α : Type} (d : Option α) (r : List (K × α)) (k : K) (v : α)
    (h : lookD d r k = some v) : (k, v) ∈ r ∨ d = some v := by
  induction r generalizing d with
  | nil => exact Or.inr h
  | cons x r ih =>
    rw [lookD_cons] at h
    rcases ih _ h with hm | hd
    · exact Or.inl (List.mem_cons_of_mem _ hm)
    · by_cases hx : x.1 = k
      · simp only [hx, ite_true, Option.some.injEq] at hd
        subst hx
        subst hd
        exact Or.inl (List.mem_cons_self ..)
      · simp only [hx, ite_false] at hd
        exact Or.inr hd

theorem look_mem_of_some {α : Type} (r : List (K × α)) (k : K) (v : α) (h : look r k = some v) :
    (k, v) ∈ r := by
  rcases lookD_mem none r k v h with hm | hd
  · exact hm
  · cases hd

omit [DecidableEq K] in
theorem keyed_eq {α : Type} : ∀ (r : List (K × α)), Keyed r → ∀ a ∈ r, ∀ b ∈ r, a.1 = b.1 → a = b
  | [], _, a, ha, _, _, _ => by simp at ha
  | x :: r, h, a, ha, b, hb, hab => by
    simp only [Keyed, List.map_cons, List.nodup_cons, List.mem_map] at h
    rcases List.mem_cons.mp ha with rfl | ha' <;> rcases List.mem_cons.mp hb with rfl | hb'
    · rfl
    · exact absurd ⟨b, hb', hab.symm⟩ h.1
    · exact absurd ⟨a, ha', hab⟩ h.1
    · exact keyed_eq r h.2 a ha' b hb' hab

theorem look_of_mem {α : Type} (r : List (K × α)) (hk : Keyed r) (k : K) (v : α)
    (hm : (k, v) ∈ r) : look r k = some v := by
  cases h : look r k with
  | none => exact absurd rfl ((look_none_iff r k).mp h (k, v) hm)
  | some w =>
    have := keyed_eq r hk _ (look_mem_of_some r k w h) _ hm rfl
    cases this
    rfl

/-- A keyed row set reads the same in any order. -/
theorem look_perm {α : Type} (l l' : List (K × α)) (hk : Keyed l) (hp : l.Perm l') (k : K) :
    look l k = look l' k := by
  have hk' : Keyed l' := ((hp.map _).nodup_iff).mp hk
  cases h : look l k with
  | none =>
    exact ((look_none_iff l' k).mpr fun x hx => (look_none_iff l k).mp h x (hp.mem_iff.mpr hx)).symm
  | some v => exact (look_of_mem l' hk' k v (hp.mem_iff.mp (look_mem_of_some l k v h))).symm

/-! ### Merge-on-read: data files, delete files, and compaction

A cut no longer rewrites the files that hold a changed key. It adds a delete file of the keys it
writes and a data file of their new rows, in one commit at the next seq. A delete file hides the
rows of the data files dated before it (`since` below its seq) whose key it holds, so it hides
the rows the cut replaces but not the cut's own (equality deletes, as Iceberg v2's).

- `morCut_view`: the visible rows after a merge-on-read cut are the keyed rewrite of the visible
  rows before it, so every theorem about `rewrite` carries over.
- `cowCut_view`: a copy-on-write cut, which rewrites only the files whose visible rows hold a
  changed key and keeps the delete files, reads as the keyed rewrite too (as a permutation).
- `compact_view`: a compaction of any data files, built from an older base and committed after
  later cuts, compactions, and retired delete files, keeps the visible rows (as a permutation). It
  writes the sources' visible rows at the base and dates them at the newest of their `since` and
  the deletes it applied, so a later delete still hides them and an applied one doesn't again.
- `retire_view`: a delete file that no live data file is dated before hides nothing, so retiring
  it keeps the visible rows, alone or in a compaction's commit (checked after the compaction).
- `feed_slice` / `feed_expired_iff`: the change feed reads the log after the pin, then the archive.
  It gives the log's writes whatever their source, and it expires only when the archive is empty
  or starts after the version the cut needs; an archive that ends before the log starts is a gap.
- `lmirror_at_cursor` / `lretry_noop`: under any mix of merge-on-read and copy-on-write cuts,
  re-seeds, compactions, retired delete files, and cuts read through the archive (`feed`), the
  visible rows equal the OLTP snapshot at the cursor, and a retried cut is rejected.
-/

section Layers

variable [DecidableEq V]

/-- A data file: its id (the seq of the commit that added it), the seq its rows date from, and its
rows. -/
structure DataFile (K V : Type) where
  id : Nat
  since : Nat
  rows : List (K × V)
deriving DecidableEq

/-- A delete file: the seq of the commit that added it, and the keys it deletes. -/
structure DelFile (K : Type) where
  seq : Nat
  keys : List K
deriving DecidableEq

/-- The live files of a mirrored table, and the seq of the last commit. -/
structure Layers (K V : Type) where
  files : List (DataFile K V)
  dels : List (DelFile K)
  seq : Nat

/-- Whether a delete file hides key k in a data file whose rows date from `since`. -/
def deleted (dels : List (DelFile K)) (since : Nat) (k : K) : Bool :=
  dels.any fun d => decide (since < d.seq ∧ k ∈ d.keys)

/-- The rows of a data file that no delete file hides. -/
def visible (dels : List (DelFile K)) (f : DataFile K V) : List (K × V) :=
  f.rows.filter fun r => !deleted dels f.since r.1

/-- The rows a reader sees. -/
def view (L : Layers K V) : List (K × V) := L.files.flatMap (visible L.dels)

/-- No file is dated after the last commit. -/
def Layers.Dated (L : Layers K V) : Prop :=
  (∀ f ∈ L.files, f.since ≤ L.seq ∧ f.id ≤ L.seq) ∧ ∀ d ∈ L.dels, d.seq ≤ L.seq

/-- The rows a write set leaves for the keys it writes. -/
def upserts (ws : Writes K V) : List (K × V) := (net ws).filterMap (fun e => e.2.map (e.1, ·))

omit [DecidableEq V] in
theorem rewrite_eq (rows : List (K × V)) (ws : Writes K V) :
    rewrite rows ws = rows.filter (fun r => !writesKey ws r.1) ++ upserts ws := rfl

/-- A merge-on-read cut with both of its files, even an empty one. -/
def morCutAll (L : Layers K V) (ws : Writes K V) : Layers K V :=
  ⟨L.files ++ [⟨L.seq + 1, L.seq + 1, upserts ws⟩], L.dels ++ [⟨L.seq + 1, ws.map (·.1)⟩],
    L.seq + 1⟩

/-- A merge-on-read cut: a delete file of every key the writes change and a data file of their
new rows, in one commit. It writes no data file without rows and no delete file without keys. -/
def morCut (L : Layers K V) (ws : Writes K V) : Layers K V :=
  ⟨L.files ++ (if (upserts ws).isEmpty then [] else [⟨L.seq + 1, L.seq + 1, upserts ws⟩]),
    L.dels ++ (if ws.isEmpty then [] else [⟨L.seq + 1, ws.map (·.1)⟩]), L.seq + 1⟩

/-- A re-seed: every file replaced by one file of `rows`. -/
def replaceAll (L : Layers K V) (rows : List (K × V)) : Layers K V :=
  ⟨[⟨L.seq + 1, L.seq + 1, rows⟩], [], L.seq + 1⟩

theorem deleted_false_iff (dels : List (DelFile K)) (s : Nat) (k : K) :
    deleted dels s k = false ↔ ∀ d ∈ dels, s < d.seq → k ∉ d.keys := by
  simp only [deleted, List.any_eq_false, decide_eq_true_eq, not_and]

theorem bool_eq_of_false_iff {a b : Bool} (h : a = false ↔ b = false) : a = b := by
  cases a <;> cases b <;> simp_all

omit [DecidableEq V] in
theorem visible_nil (f : DataFile K V) : visible [] f = f.rows := by
  simp [visible, deleted]

omit [DecidableEq V] in
theorem view_replaceAll (L : Layers K V) (rows : List (K × V)) :
    view (replaceAll L rows) = rows := by
  simp [view, replaceAll, visible_nil]

omit [DecidableEq K] [DecidableEq V] in
theorem replaceAll_dated (L : Layers K V) (rows : List (K × V)) : (replaceAll L rows).Dated := by
  refine ⟨?_, ?_⟩ <;> simp [replaceAll]

omit [DecidableEq V] in
theorem morCutAll_view (L : Layers K V) (ws : Writes K V) (hd : L.Dated) :
    view (morCutAll L ws) = rewrite (view L) ws := by
  have hold : ∀ fs : List (DataFile K V), (∀ f ∈ fs, f.since ≤ L.seq) →
      fs.flatMap (visible (L.dels ++ [⟨L.seq + 1, ws.map (·.1)⟩])) =
        (fs.flatMap (visible L.dels)).filter (fun r => !writesKey ws r.1) := by
    intro fs
    induction fs with
    | nil => intro _; rfl
    | cons f fs ih =>
      intro h
      rw [List.flatMap_cons, List.flatMap_cons, List.filter_append,
        ih (fun g hg => h g (List.mem_cons_of_mem _ hg))]
      congr 1
      simp only [visible, List.filter_filter]
      apply List.filter_congr
      intro r _
      have hs : f.since < L.seq + 1 := Nat.lt_succ_of_le (h f (List.mem_cons_self ..))
      have hw : decide (r.1 ∈ ws.map (·.1)) = writesKey ws r.1 := by
        rw [Bool.eq_iff_iff]
        simp [writesKey, List.mem_map, List.any_eq_true]
      simp only [deleted, List.any_append, List.any_cons, List.any_nil, Bool.or_false]
      rw [← hw]
      simp [hs, Bool.and_comm]
  have hnew : visible (L.dels ++ [⟨L.seq + 1, ws.map (·.1)⟩])
      (⟨L.seq + 1, L.seq + 1, upserts ws⟩ : DataFile K V) = upserts ws := by
    apply List.filter_eq_self.mpr
    intro r _
    have : deleted (L.dels ++ [⟨L.seq + 1, ws.map (·.1)⟩]) (L.seq + 1) r.1 = false := by
      rw [deleted_false_iff]
      intro d hd' hlt
      rcases List.mem_append.mp hd' with hm | hm
      · exact absurd (hd.2 d hm) (by omega)
      · simp at hm
        subst hm
        exact absurd hlt (Nat.lt_irrefl _)
    simp [this]
  simp only [view, morCutAll, List.flatMap_append, List.flatMap_cons, List.flatMap_nil,
    List.append_nil]
  rw [hold L.files (fun f hf => (hd.1 f hf).1), hnew, rewrite_eq]

omit [DecidableEq V] in
theorem visible_empty_del (dels : List (DelFile K)) (s : Nat) :
    (visible (dels ++ [⟨s, []⟩]) : DataFile K V → List (K × V)) = visible dels := by
  funext f
  simp [visible, deleted]

omit [DecidableEq V] in
/-- Dropping an empty file changes no row a reader sees. -/
theorem view_morCut (L : Layers K V) (ws : Writes K V) : view (morCut L ws) = view (morCutAll L ws) := by
  by_cases h2 : ws.isEmpty = true
  · rw [List.isEmpty_iff] at h2
    subst h2
    have h1 : upserts ([] : Writes K V) = [] := rfl
    simp [view, morCut, morCutAll, visible_empty_del, h1, visible]
  · by_cases h1 : (upserts ws).isEmpty = true
    · rw [List.isEmpty_iff] at h1
      simp [view, morCut, morCutAll, h1, h2, visible]
    · simp [view, morCut, morCutAll, h1, h2]

omit [DecidableEq V] in
/-- A merge-on-read cut reads as the keyed rewrite. -/
theorem morCut_view (L : Layers K V) (ws : Writes K V) (hd : L.Dated) :
    view (morCut L ws) = rewrite (view L) ws := by
  rw [view_morCut, morCutAll_view L ws hd]

omit [DecidableEq V] in
theorem morCut_dated (L : Layers K V) (ws : Writes K V) (hd : L.Dated) : (morCut L ws).Dated := by
  refine ⟨?_, ?_⟩
  · intro f hf
    rcases List.mem_append.mp hf with hm | hm
    · have := hd.1 f hm
      exact ⟨by simp only [morCut]; omega, by simp only [morCut]; omega⟩
    · split at hm
      · simp at hm
      · simp at hm
        subst hm
        simp [morCut]
  · intro d hdel
    rcases List.mem_append.mp hdel with hm | hm
    · have := hd.2 d hm
      simp only [morCut]
      omega
    · split at hm
      · simp at hm
      · simp at hm
        subst hm
        simp [morCut]

/-! #### Copy-on-write cuts -/

/-- Whether a data file's visible rows hold a key the writes change. -/
def touches (L : Layers K V) (ws : Writes K V) (f : DataFile K V) : Bool :=
  (visible L.dels f).any fun r => writesKey ws r.1

/-- The rows of a copy-on-write cut's file: the touched files' other visible rows, and the
upserts. -/
def cowRows (L : Layers K V) (ws : Writes K V) : List (K × V) :=
  ((L.files.filter (touches L ws)).flatMap (visible L.dels)).filter (fun r => !writesKey ws r.1) ++
    upserts ws

/-- A copy-on-write cut: it retires the files whose visible rows hold a changed key and adds one
file of `cowRows` at the next seq, so no delete file hides its rows. Delete files stay. -/
def cowCut (L : Layers K V) (ws : Writes K V) : Layers K V :=
  ⟨L.files.filter (fun f => !touches L ws f) ++
      (if (cowRows L ws).isEmpty then [] else [⟨L.seq + 1, L.seq + 1, cowRows L ws⟩]),
    L.dels, L.seq + 1⟩

omit [DecidableEq V] in
/-- A copy-on-write cut reads as the keyed rewrite, in another order. -/
theorem cowCut_view (L : Layers K V) (ws : Writes K V) (hd : L.Dated) :
    (view (cowCut L ws)).Perm (rewrite (view L) ws) := by
  have hnew : visible L.dels (⟨L.seq + 1, L.seq + 1, cowRows L ws⟩ : DataFile K V) =
      cowRows L ws := by
    apply List.filter_eq_self.mpr
    intro r _
    have : deleted L.dels (L.seq + 1) r.1 = false := by
      rw [deleted_false_iff]
      intro d hd' hlt
      exact absurd (hd.2 d hd') (by omega)
    simp [this]
  have hview : view (cowCut L ws) =
      (L.files.filter (fun f => !touches L ws f)).flatMap (visible L.dels) ++ cowRows L ws := by
    by_cases h : (cowRows L ws).isEmpty = true
    · simp only [view, cowCut, h, ite_true, List.append_nil]
      rw [List.isEmpty_iff.mp h, List.append_nil]
    · simp only [view, cowCut, h, Bool.false_eq_true, ite_false, List.flatMap_append,
        List.flatMap_cons, List.flatMap_nil, List.append_nil, hnew]
  have hU : ((L.files.filter (fun f => !touches L ws f)).flatMap (visible L.dels)).filter
      (fun r => !writesKey ws r.1) =
      (L.files.filter (fun f => !touches L ws f)).flatMap (visible L.dels) := by
    apply List.filter_eq_self.mpr
    intro r hr
    simp only [List.mem_flatMap, List.mem_filter] at hr
    obtain ⟨f, ⟨_, hf⟩, hrf⟩ := hr
    have ht : touches L ws f = false := by simpa using hf
    simp only [touches, List.any_eq_false] at ht
    simpa using ht r hrf
  have hp := ((List.filter_append_perm (touches L ws) L.files).flatMap_right
    (visible L.dels)).filter (fun r => !writesKey ws r.1)
  rw [List.flatMap_append, List.filter_append, hU] at hp
  rw [hview, rewrite_eq, cowRows, ← List.append_assoc]
  exact (List.perm_append_comm.trans hp).append_right _

omit [DecidableEq V] in
theorem cowCut_dated (L : Layers K V) (ws : Writes K V) (hd : L.Dated) : (cowCut L ws).Dated := by
  refine ⟨?_, ?_⟩
  · intro f hf
    rcases List.mem_append.mp hf with hm | hm
    · have := hd.1 f (List.mem_filter.mp hm).1
      exact ⟨by simp only [cowCut]; omega, by simp only [cowCut]; omega⟩
    · split at hm
      · simp at hm
      · simp at hm
        subst hm
        simp [cowCut]
  · intro d hdel
    have := hd.2 d hdel
    simp only [cowCut]
    omega

/-! #### Compaction -/

/-- The largest number of a list, or 0. -/
def maxNat : List Nat → Nat
  | [] => 0
  | x :: l => max x (maxNat l)

theorem le_maxNat (l : List Nat) (x : Nat) (h : x ∈ l) : x ≤ maxNat l := by
  induction l with
  | nil => simp at h
  | cons y l ih =>
    rcases List.mem_cons.mp h with rfl | h'
    · simp only [maxNat]
      omega
    · have := ih h'
      simp only [maxNat]
      omega

theorem maxNat_le (l : List Nat) (b : Nat) (h : ∀ x ∈ l, x ≤ b) : maxNat l ≤ b := by
  induction l with
  | nil => simp [maxNat]
  | cons y l ih =>
    have h1 := h y (List.mem_cons_self ..)
    have h2 := ih (fun x hx => h x (List.mem_cons_of_mem _ hx))
    simp only [maxNat]
    omega

/-- The sources of a compaction: the files `pick` selects. -/
def sources (L : Layers K V) (pick : DataFile K V → Bool) : List (DataFile K V) :=
  L.files.filter pick

/-- The seq a compaction dates its rows from: the newest of its sources' `since` and of the delete
files it applies to them. -/
def compactSince (b : Layers K V) (pick : DataFile K V → Bool) : Nat :=
  maxNat ((sources b pick).map (·.since) ++
    ((b.dels.filter fun d => (sources b pick).any fun f => decide (f.since < d.seq)).map (·.seq)))

/--
A data compaction built from base `b` and committed on `L`: it retires the sources and adds one file
of their visible rows at the base, dated at `compactSince`.
-/
def compact (b L : Layers K V) (pick : DataFile K V → Bool) : Layers K V :=
  ⟨L.files.filter (fun f => !pick f) ++
      [⟨L.seq + 1, compactSince b pick, (sources b pick).flatMap (visible b.dels)⟩],
    L.dels, L.seq + 1⟩

/--
L-Store's commit check of a compaction from base `b` on `L`: its sources are still live and no file
added after `b` is one of them, a delete file added after `b` is newer than `b`, and a delete file
retired after `b` hid nothing in a live file.
-/
def Compat (b L : Layers K V) (pick : DataFile K V → Bool) : Prop :=
  sources L pick = sources b pick ∧ b.seq ≤ L.seq ∧
    (∀ d ∈ L.dels, d ∈ b.dels ∨ b.seq < d.seq) ∧
    (∀ d ∈ b.dels, d ∉ L.dels → ∀ f ∈ L.files, d.seq ≤ f.since)

/-- `Compat` as the committer checks it. -/
def compatB (b L : Layers K V) (pick : DataFile K V → Bool) : Bool :=
  decide (sources L pick = sources b pick) && decide (b.seq ≤ L.seq) &&
    L.dels.all (fun d => decide (d ∈ b.dels) || decide (b.seq < d.seq)) &&
    b.dels.all (fun d => decide (d ∈ L.dels) || L.files.all (fun f => decide (d.seq ≤ f.since)))

theorem compatB_compat (b L : Layers K V) (pick : DataFile K V → Bool)
    (h : compatB b L pick = true) : Compat b L pick := by
  simp only [compatB, Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true, Bool.or_eq_true]
    at h
  obtain ⟨⟨⟨h1, h2⟩, h3⟩, h4⟩ := h
  refine ⟨h1, h2, h3, ?_⟩
  intro d hd hn f hf
  rcases h4 d hd with h | h
  · exact absurd h hn
  · exact h f hf

omit [DecidableEq K] [DecidableEq V] in
theorem compactSince_le (b : Layers K V) (pick : DataFile K V → Bool) (hb : b.Dated) :
    compactSince b pick ≤ b.seq := by
  apply maxNat_le
  intro x hx
  simp only [List.mem_append, List.mem_map, sources, List.mem_filter] at hx
  rcases hx with ⟨f, ⟨hf, _⟩, rfl⟩ | ⟨d, ⟨hd, _⟩, rfl⟩
  · exact (hb.1 f hf).1
  · exact hb.2 d hd

omit [DecidableEq K] [DecidableEq V] in
theorem since_le_compactSince (b : Layers K V) (pick : DataFile K V → Bool) (f : DataFile K V)
    (hf : f ∈ sources b pick) : f.since ≤ compactSince b pick :=
  le_maxNat _ _ (List.mem_append_left _ (List.mem_map_of_mem hf))

omit [DecidableEq V] in
/-- The compaction's file shows exactly the sources' rows that `L`'s delete files leave. -/
theorem compact_visible (b L : Layers K V) (pick : DataFile K V → Bool) (hb : b.Dated)
    (hc : Compat b L pick) :
    visible L.dels (⟨L.seq + 1, compactSince b pick, (sources b pick).flatMap (visible b.dels)⟩ :
      DataFile K V) = (sources L pick).flatMap (visible L.dels) := by
  obtain ⟨hsrc, _, hnew, hret⟩ := hc
  rw [hsrc]
  have hs := compactSince_le b pick hb
  have key : ∀ f ∈ sources b pick, ∀ k : K,
      (deleted b.dels f.since k = false ∧ deleted L.dels (compactSince b pick) k = false) ↔
        deleted L.dels f.since k = false := by
    intro f hf k
    have hfs := since_le_compactSince b pick f hf
    have hfl : f ∈ L.files := by
      rw [← hsrc] at hf
      exact (List.mem_filter.mp hf).1
    simp only [deleted_false_iff]
    constructor
    · intro ⟨h1, h2⟩ d hd hlt
      rcases hnew d hd with hm | hm
      · exact h1 d hm hlt
      · exact h2 d hd (by omega)
    · intro h
      refine ⟨?_, ?_⟩
      · intro d hd hlt
        by_cases hm : d ∈ L.dels
        · exact h d hm hlt
        · exact absurd (hret d hd hm f hfl) (by omega)
      · intro d hd hlt
        exact h d hd (by omega)
  generalize hsl : sources b pick = src at key
  clear hsrc hsl
  simp only [visible]
  induction src with
  | nil => rfl
  | cons f fs ih =>
    rw [List.flatMap_cons, List.flatMap_cons, List.filter_append,
      ih (fun g hg => key g (List.mem_cons_of_mem _ hg))]
    congr 1
    simp only [visible, List.filter_filter]
    apply List.filter_congr
    intro r _
    have := key f (List.mem_cons_self ..) r.1
    cases h1 : deleted b.dels f.since r.1 <;> cases h2 : deleted L.dels (compactSince b pick) r.1 <;>
      cases h3 : deleted L.dels f.since r.1 <;> simp_all

omit [DecidableEq V] in
/-- A compaction keeps the visible rows, in another order. -/
theorem compact_view (b L : Layers K V) (pick : DataFile K V → Bool) (hb : b.Dated)
    (hc : Compat b L pick) : (view (compact b L pick)).Perm (view L) := by
  simp only [view, compact, List.flatMap_append, List.flatMap_cons, List.flatMap_nil,
    List.append_nil]
  rw [compact_visible b L pick hb hc, sources]
  have hp : (L.files.filter pick ++ L.files.filter (fun f => !pick f)).Perm L.files :=
    List.filter_append_perm pick L.files
  have := (hp.flatMap_right (visible L.dels))
  rw [List.flatMap_append] at this
  exact List.perm_append_comm.trans this

omit [DecidableEq V] in
theorem compact_dated (b L : Layers K V) (pick : DataFile K V → Bool) (hb : b.Dated)
    (hd : L.Dated) (hc : Compat b L pick) : (compact b L pick).Dated := by
  have hs := compactSince_le b pick hb
  have hbl := hc.2.1
  refine ⟨?_, ?_⟩
  · intro f hf
    rcases List.mem_append.mp hf with hm | hm
    · have := hd.1 f (List.mem_filter.mp hm).1
      exact ⟨by simp [compact]; omega, by simp [compact]; omega⟩
    · simp at hm
      subst hm
      simp only [compact]
      omega
  · intro d hdel
    have := hd.2 d hdel
    simp only [compact]
    omega

omit [DecidableEq V] in
/-- A retried compaction is rejected: its sources are gone. -/
theorem compact_retry (b L : Layers K V) (pick : DataFile K V → Bool)
    (hout : pick ⟨L.seq + 1, compactSince b pick, (sources b pick).flatMap (visible b.dels)⟩ = false)
    (hsrc : sources b pick ≠ []) : ¬ Compat b (compact b L pick) pick := by
  intro hc
  apply hsrc
  rw [← hc.1]
  simp only [sources] at hout
  simp only [sources, compact, List.filter_append, List.filter_filter, List.filter_cons, hout]
  simp

/-! #### Retiring delete files -/

/-- Retires the delete files `rm` selects. It adds no file, so it needs no seq of its own. -/
def retire (L : Layers K V) (rm : DelFile K → Bool) : Layers K V :=
  ⟨L.files, L.dels.filter (fun d => !rm d), L.seq⟩

/-- L-Store's check: no live data file is dated before a retired delete file. -/
def appliedB (L : Layers K V) (rm : DelFile K → Bool) : Bool :=
  L.dels.all fun d => !rm d || L.files.all fun f => decide (d.seq ≤ f.since)

omit [DecidableEq V] in
/-- Retiring delete files that hide nothing keeps the visible rows. -/
theorem retire_view (L : Layers K V) (rm : DelFile K → Bool) (h : appliedB L rm = true) :
    view (retire L rm) = view L := by
  simp only [appliedB, List.all_eq_true, Bool.or_eq_true, Bool.not_eq_eq_eq_not, Bool.not_true,
    decide_eq_true_eq] at h
  simp only [view, retire]
  apply congrArg List.flatten
  apply List.map_congr_left
  intro f hf
  simp only [visible]
  apply List.filter_congr
  intro r _
  congr 1
  apply bool_eq_of_false_iff
  simp only [deleted_false_iff, List.mem_filter, Bool.not_eq_eq_eq_not, Bool.not_true]
  constructor
  · intro h' d hd hlt
    rcases h d hd with hr | hr
    · exact h' d ⟨hd, hr⟩ hlt
    · exact absurd (hr f hf) (by omega)
  · intro h' d hd hlt
    exact h' d hd.1 hlt

omit [DecidableEq K] [DecidableEq V] in
theorem retire_dated (L : Layers K V) (rm : DelFile K → Bool) (hd : L.Dated) :
    (retire L rm).Dated := by
  refine ⟨?_, ?_⟩
  · intro f hf
    have := hd.1 f hf
    simp only [retire]
    omega
  · intro d hdel
    have := hd.2 d (List.mem_filter.mp hdel).1
    simp only [retire]
    omega

/-! #### The change feed: the pinned log and the archive -/

/-- What the change feed gives for versions f+1..t. -/
inductive FeedResult (K V : Type) where
  | ok (ws : List (Writes K V))
  /-- The log starts after f, and the archive is empty or starts after f too (`VERSION_EXPIRED`):
  the subscriber re-seeds. -/
  | expired
  /-- The archive starts at or before f+1 but ends before the log starts (`CORRUPTED_LOG_RECORD`).
  -/
  | gap

/--
The writes of versions f+1..t from the change feed. The local log keeps the versions after `lo`,
and the archive `arch` holds versions `aLo`+1..`aLo` + its length. Versions after `lo` come from the
log, and earlier ones from the archive. An empty archive starts nowhere, so it can't hold f+1.
-/
def feed (log arch : List (Writes K V)) (aLo lo f t : Nat) : FeedResult K V :=
  if lo ≤ f then .ok (slice log f t)
  else if f < aLo ∨ arch.length = 0 then .expired
  else if min lo t ≤ aLo + arch.length then
    .ok (slice arch (f - aLo) (min lo t - aLo) ++ slice log (min lo t) t)
  else .gap

/-- The archive holds the log's versions `aLo`+1..`aLo` + its length. -/
def Archived (log arch : List (Writes K V)) (aLo : Nat) : Prop :=
  arch = slice log aLo (aLo + arch.length)

omit [DecidableEq K] [DecidableEq V] in
theorem slice_archive (log arch : List (Writes K V)) (aLo : Nat) (ha : Archived log arch aLo)
    (f m : Nat) (h1 : aLo ≤ f) (h2 : f ≤ m) (h3 : m ≤ aLo + arch.length) :
    slice arch (f - aLo) (m - aLo) = slice log f m := by
  rw [ha]
  generalize arch.length = n at h3 ⊢
  simp only [slice, List.drop_take, List.take_take, List.drop_drop]
  have e : aLo + (f - aLo) = f := by omega
  rw [e]
  congr 1
  omega

omit [DecidableEq K] [DecidableEq V] in
/-- The feed reads the log's writes, wherever they come from. -/
theorem feed_slice (log arch : List (Writes K V)) (aLo : Nat) (ha : Archived log arch aLo)
    (lo f t : Nat) (h : f ≤ t) (ws : List (Writes K V)) (hf : feed log arch aLo lo f t = .ok ws) :
    ws = slice log f t := by
  simp only [feed] at hf
  split at hf
  · cases hf
    rfl
  · split at hf
    · cases hf
    · split at hf
      · next hlo hlt hm =>
        cases hf
        rw [slice_archive log arch aLo ha f _ (by omega) (by omega) hm,
          ← slice_split log f (min lo t) t (by omega) (by omega)]
      · cases hf

omit [DecidableEq K] [DecidableEq V] in
/-- The feed expires exactly when the log starts after f and the archive is empty or starts after
f too. -/
theorem feed_expired_iff (log arch : List (Writes K V)) (aLo lo f t : Nat) :
    feed log arch aLo lo f t = .expired ↔ f < lo ∧ (f < aLo ∨ arch.length = 0) := by
  simp only [feed]
  split
  · simp only [reduceCtorEq, false_iff]
    omega
  · split
    · simp only [true_iff]
      omega
    · split <;> simp only [reduceCtorEq, false_iff] <;> omega

/-! #### The subscriber over files -/

/-- The mirror in L-Store as files, and its cursor. -/
structure LMirror (K V : Type) where
  layers : Layers K V
  cursor : Nat

def LMirror.init : LMirror K V := ⟨⟨[], [], 0⟩, 0⟩

/-- A commit on a mirrored table: the subscriber's cuts and re-seeds, or any writer's compaction
and retirement of delete files. -/
inductive LAttempt (K V : Type) where
  /-- Versions f+1..t as a merge-on-read cut. -/
  | mor (f t : Nat)
  /-- Versions f+1..t as a copy-on-write cut. -/
  | cow (f t : Nat)
  /-- Replace the rows with a snapshot `rows` at t. -/
  | reseed (t : Nat) (rows : List (K × V))
  /-- A compaction built from base `b` that also retires the delete files `rm` selects. -/
  | compact (b : Layers K V) (pick : DataFile K V → Bool) (rm : DelFile K → Bool)
  /-- Retire the delete files `rm` selects. -/
  | retire (rm : DelFile K → Bool)
  /-- Versions f+1..t read from the feed (the log after `lo`, then the archive of versions
  `aLo`+1..) as a merge-on-read cut. -/
  | feed (arch : List (Writes K V)) (aLo lo f t : Nat)

/-- The commit rule: a cut lands only above the cursor; a compaction or a retirement lands when
L-Store's checks pass, a retirement in a compaction's commit checked against the files after it;
a cut from an expired feed or one with a gap isn't attempted. -/
def lstep (log : List (Writes K V)) (m : LMirror K V) : LAttempt K V → Option (LMirror K V)
  | .mor f t => if t ≤ m.cursor then none else some ⟨morCut m.layers (slice log f t).flatten, t⟩
  | .cow f t =>
    if t ≤ m.cursor then none else some ⟨cowCut m.layers (slice log f t).flatten, t⟩
  | .reseed t r => if t ≤ m.cursor then none else some ⟨replaceAll m.layers r, t⟩
  | .compact b pick rm =>
    if compatB b m.layers pick && appliedB (compact b m.layers pick) rm then
      some ⟨retire (compact b m.layers pick) rm, m.cursor⟩
    else none
  | .retire rm => if appliedB m.layers rm then some ⟨retire m.layers rm, m.cursor⟩ else none
  | .feed arch aLo lo f t =>
    if t ≤ m.cursor then none
    else match feed log arch aLo lo f t with
      | .ok ws => some ⟨morCut m.layers ws.flatten, t⟩
      | _ => none

/-- What the writers may attempt: cuts as in `Valid`, a compaction from a base whose files are
dated, and a feed whose archive holds the log's versions. -/
def LValid (log : List (Writes K V)) (m : LMirror K V) : LAttempt K V → Prop
  | .mor f t => f ≤ m.cursor ∧ t ≤ log.length
  | .cow f t => f ≤ m.cursor ∧ t ≤ log.length
  | .reseed t r => t ≤ log.length ∧ (∀ k, look r k = stateAt log t k) ∧ Keyed r
  | .compact b _ _ => b.Dated
  | .retire _ => True
  | .feed arch aLo _ f t => Archived log arch aLo ∧ f ≤ m.cursor ∧ t ≤ log.length

inductive LReachable (log : List (Writes K V)) : LMirror K V → Prop where
  | init : LReachable log LMirror.init
  | step {m m' : LMirror K V} (a : LAttempt K V) :
      LReachable log m → LValid log m a → lstep log m a = some m' → LReachable log m'

/-- The invariant: the visible rows are the snapshot at the cursor. -/
structure LInv (log : List (Writes K V)) (m : LMirror K V) : Prop where
  mirror : ∀ k, look (view m.layers) k = stateAt log m.cursor k
  keyed : Keyed (view m.layers)
  dated : m.layers.Dated
  committed : m.cursor ≤ log.length

omit [DecidableEq V] in
theorem lstep_cut (log : List (Writes K V)) (m : LMirror K V) (hi : LInv log m) (f t : Nat)
    (hf : f ≤ m.cursor) (ht : t ≤ log.length) (hc : ¬ t ≤ m.cursor) :
    LInv log ⟨morCut m.layers (slice log f t).flatten, t⟩ := by
  refine ⟨?_, ?_, morCut_dated _ _ hi.dated, ht⟩
  · intro k
    rw [morCut_view _ _ hi.dated]
    exact batch_from_older log _ f m.cursor t hf (by omega) hi.mirror k
  · rw [morCut_view _ _ hi.dated]
    exact rewrite_keyed _ _ hi.keyed

omit [DecidableEq V] in
/-- Visible rows that are a permutation of the invariant's keep it. -/
theorem linv_perm (log : List (Writes K V)) (m : LMirror K V) (hi : LInv log m) (L : Layers K V)
    (hp : (view L).Perm (view m.layers)) (hd : L.Dated) : LInv log ⟨L, m.cursor⟩ := by
  refine ⟨?_, ((hp.map _).nodup_iff).mpr hi.keyed, hd, hi.committed⟩
  intro k
  rw [← look_perm _ _ hi.keyed hp.symm k]
  exact hi.mirror k

theorem lstep_inv (log : List (Writes K V)) (m m' : LMirror K V) (a : LAttempt K V)
    (hi : LInv log m) (hv : LValid log m a) (hs : lstep log m a = some m') : LInv log m' := by
  cases a with
  | mor f t =>
    simp only [lstep] at hs
    split at hs
    · cases hs
    · next hc =>
      cases hs
      exact lstep_cut log m hi f t hv.1 hv.2 hc
  | cow f t =>
    simp only [lstep] at hs
    split at hs
    · cases hs
    · next hc =>
      cases hs
      have hp := cowCut_view m.layers (slice log f t).flatten hi.dated
      have hk : Keyed (rewrite (view m.layers) (slice log f t).flatten) :=
        rewrite_keyed _ _ hi.keyed
      refine ⟨?_, ((hp.map _).nodup_iff).mpr hk, cowCut_dated _ _ hi.dated, hv.2⟩
      intro k
      rw [look_perm _ _ (((hp.map _).nodup_iff).mpr hk) hp k]
      exact batch_from_older log _ f m.cursor t hv.1 (by omega) hi.mirror k
  | reseed t r =>
    simp only [lstep] at hs
    split at hs
    · cases hs
    · cases hs
      obtain ⟨ht, hr, hk⟩ := hv
      refine ⟨?_, ?_, replaceAll_dated _ _, ht⟩
      · intro k
        rw [view_replaceAll]
        exact hr k
      · rw [view_replaceAll]
        exact hk
  | compact b pick rm =>
    simp only [lstep] at hs
    split at hs
    · next hb =>
      cases hs
      rw [Bool.and_eq_true] at hb
      have hc := compatB_compat b m.layers pick hb.1
      have hp := compact_view b m.layers pick hv hc
      rw [← retire_view _ _ hb.2] at hp
      exact linv_perm log m hi _ hp (retire_dated _ _ (compact_dated _ _ _ hv hi.dated hc))
    · cases hs
  | retire rm =>
    simp only [lstep] at hs
    split at hs
    · next ha =>
      cases hs
      exact linv_perm log m hi _ (by rw [retire_view _ _ ha]) (retire_dated _ _ hi.dated)
    · cases hs
  | feed arch aLo lo f t =>
    simp only [lstep] at hs
    split at hs
    · cases hs
    · next hc =>
      obtain ⟨ha, hf, ht⟩ := hv
      split at hs
      · next ws hfeed =>
        cases hs
        rw [feed_slice log arch aLo ha lo f t (by omega) ws hfeed]
        exact lstep_cut log m hi f t hf ht hc
      · cases hs

theorem lreachable_inv (log : List (Writes K V)) (m : LMirror K V) (h : LReachable log m) :
    LInv log m := by
  induction h with
  | init =>
    refine ⟨fun _ => rfl, List.nodup_nil, ⟨?_, ?_⟩, Nat.zero_le _⟩ <;> simp [LMirror.init]
  | step a _ hv hs ih => exact lstep_inv log _ _ a ih hv hs

/-- With delete files, compactions, and archive reads, the rows a reader sees are still the OLTP
snapshot at the mirror's cursor. -/
theorem lmirror_at_cursor (log : List (Writes K V)) (m : LMirror K V) (h : LReachable log m)
    (k : K) : look (view m.layers) k = stateAt log m.cursor k :=
  (lreachable_inv log m h).mirror k

/-- A cut that landed is rejected when retried, whichever way it read its changes. -/
theorem lretry_noop (log : List (Writes K V)) (m m' : LMirror K V) (a : LAttempt K V)
    (hcut : ∀ b pick rm, a ≠ .compact b pick rm) (hret : ∀ rm, a ≠ .retire rm)
    (hs : lstep log m a = some m') : lstep log m' a = none := by
  cases a with
  | mor f t =>
    simp only [lstep] at hs ⊢
    split at hs
    · cases hs
    · cases hs; simp
  | cow f t =>
    simp only [lstep] at hs ⊢
    split at hs
    · cases hs
    · cases hs; simp
  | reseed t r =>
    simp only [lstep] at hs ⊢
    split at hs
    · cases hs
    · cases hs; simp
  | compact b pick rm => exact absurd rfl (hcut b pick rm)
  | retire rm => exact absurd rfl (hret rm)
  | feed arch aLo lo f t =>
    simp only [lstep] at hs ⊢
    split at hs
    · cases hs
    · split at hs
      · cases hs; simp
      · cases hs

/-- A cut read from the feed lands when it is above the cursor and the feed gives the writes. -/
theorem feed_progress (log arch : List (Writes K V)) (m : LMirror K V) (aLo lo f t : Nat)
    (ws : List (Writes K V)) (h : m.cursor < t) (hf : feed log arch aLo lo f t = .ok ws) :
    (lstep log m (.feed arch aLo lo f t)).isSome := by
  simp [lstep, Nat.not_le.mpr h, hf]

end Layers

end Wvlet.Oltp.Mirror
