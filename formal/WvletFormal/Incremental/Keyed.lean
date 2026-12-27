/-
Keyed apply: the change of a model with a key (the `primary key` columns of the declarations it
`extends`) is applied by key. A delete removes the table's row of its key, whatever its other
columns hold, and an insert adds a row. The apply fails when a delete finds no row of its key, a
key is deleted twice, two inserts share a key, or an insert's key stays in the table.

`keyed_correct`: when the model's old and new rows are unique by key, applying the change of
`ZSet.lean` (rows only in the new result are inserts, rows only in the old are deletes) by key to
the old rows succeeds and gives the new rows. `keyed_unique`: a successful keyed apply to a table
unique by key leaves it unique by key. `keyed_stale`: rows the change doesn't name may differ from
the old result in their other columns (a value computed at build time), and the apply keeps them
as stored.
-/
import WvletFormal.Incremental.ZSet

namespace Wvlet.Incremental

section Keyed

variable {α κ : Type} [DecidableEq α] [DecidableEq κ]

/-- Applies deletes by key and inserts by row, or fails. -/
def keyedApply (key : α → κ) (t : List α) (dels : List κ) (ins : List α) : Option (List α) :=
  let kept := t.filter fun r => key r ∉ dels
  if dels.Nodup ∧ (∀ k ∈ dels, ∃ r ∈ t, key r = k) ∧ (ins.map key).Nodup ∧
      (∀ p ∈ ins, ∀ r ∈ kept, key p ≠ key r)
  then some (kept ++ ins) else none

/-- The keyed change from `old` to `new`: the keys of rows only in `old`, and rows only in `new`. -/
def keyedChange (key : α → κ) (old new : List α) : List κ × List α :=
  ((old.filter fun r => r ∉ new).map key, new.filter fun r => r ∉ old)

omit [DecidableEq α] [DecidableEq κ] in
theorem nodup_of_key {key : α → κ} {l : List α} (h : (l.map key).Nodup) : l.Nodup :=
  List.Pairwise.imp (fun h e => h (congrArg key e)) (List.pairwise_map.1 h)

omit [DecidableEq α] [DecidableEq κ] in
theorem eq_of_key {key : α → κ} {l : List α} (h : (l.map key).Nodup) {a b : α} (ha : a ∈ l)
    (hb : b ∈ l) (hk : key a = key b) : a = b := by
  induction l with
  | nil => simp at ha
  | cons x l ih =>
    rw [List.map_cons, List.nodup_cons] at h
    simp only [List.mem_cons] at ha hb
    rcases ha with ha | ha <;> rcases hb with hb | hb
    · rw [ha, hb]
    · subst ha; exact absurd (List.mem_map.2 ⟨b, hb, hk.symm⟩) h.1
    · subst hb; exact absurd (List.mem_map.2 ⟨a, ha, hk⟩) h.1
    · exact ih h.2 ha hb

/-- The rows of `old` a keyed change keeps, mapped by `f`, which keeps keys. -/
theorem keyed_kept (key : α → κ) (f : α → α) (hf : ∀ r, key (f r) = key r) (old new : List α)
    (ho : (old.map key).Nodup) :
    ((old.map f).filter fun r => key r ∉ (keyedChange key old new).1) =
      (old.filter fun r => r ∈ new).map f := by
  unfold keyedChange
  rw [List.filter_map]
  congr 1
  apply List.filter_congr
  intro r hr
  simp only [Function.comp_apply, hf, decide_eq_decide]
  constructor
  · intro h
    apply Classical.byContradiction
    intro hn'
    exact h (List.mem_map.2 ⟨r, List.mem_filter.2 ⟨hr, decide_eq_true hn'⟩, rfl⟩)
  · intro hin hk
    obtain ⟨m, hm, hmk⟩ := List.mem_map.1 hk
    have hm' := List.mem_filter.1 hm
    have : m = r := eq_of_key ho hm'.1 hr hmk
    subst this
    exact of_decide_eq_true hm'.2 hin

/--
Applying the keyed change from `old` to `new` (both unique by key) to stored rows that differ
from `old` only in columns other than the key (`f` keeps keys) succeeds, and gives the stored rows
of the keys the change doesn't name and the new rows of the others.
-/
theorem keyed_stale (key : α → κ) (f : α → α) (hf : ∀ r, key (f r) = key r) (old new : List α)
    (ho : (old.map key).Nodup) (hn : (new.map key).Nodup) :
    keyedApply key (old.map f) (keyedChange key old new).1 (keyedChange key old new).2 =
      some (((old.filter fun r => r ∈ new).map f) ++ new.filter fun r => r ∉ old) := by
  have hkept := keyed_kept key f hf old new ho
  have hdn : (keyedChange key old new).1.Nodup :=
    List.Nodup.sublist (List.Sublist.map key List.filter_sublist) ho
  have hin : ((keyedChange key old new).2.map key).Nodup :=
    List.Nodup.sublist (List.Sublist.map key List.filter_sublist) hn
  have hcond : ∀ k ∈ (keyedChange key old new).1, ∃ r ∈ old.map f, key r = k := by
    intro k hk
    obtain ⟨m, hm, rfl⟩ := List.mem_map.1 hk
    exact ⟨f m, List.mem_map.2 ⟨m, (List.mem_filter.1 hm).1, rfl⟩, hf m⟩
  have hdisj : ∀ p ∈ (keyedChange key old new).2,
      ∀ r ∈ (old.map f).filter (fun r => key r ∉ (keyedChange key old new).1),
        key p ≠ key r := by
    intro p hp r hr hk
    rw [hkept] at hr
    obtain ⟨r0, hr0, rfl⟩ := List.mem_map.1 hr
    rw [hf r0] at hk
    have hp' := List.mem_filter.1 hp
    have hr0' := List.mem_filter.1 hr0
    have : p = r0 := eq_of_key hn hp'.1 (of_decide_eq_true hr0'.2) hk
    subst this
    exact of_decide_eq_true hp'.2 hr0'.1
  unfold keyedApply
  simp only
  split
  · rw [hkept]; rfl
  · rename_i h
    exact absurd ⟨hdn, hcond, hin, hdisj⟩ h

/-- Applying the keyed change of a key-unique result to its old rows gives its new rows. -/
theorem keyed_correct (key : α → κ) (old new : List α) (ho : (old.map key).Nodup)
    (hn : (new.map key).Nodup) :
    ∃ t, keyedApply key old (keyedChange key old new).1 (keyedChange key old new).2 = some t ∧
      t.Perm new := by
  have h := keyed_stale key id (fun _ => rfl) old new ho hn
  simp only [List.map_id] at h
  refine ⟨_, h, ?_⟩
  have hnd := nodup_of_key hn
  apply (List.perm_ext_iff_of_nodup ?_ hnd).2
  · intro a
    simp only [List.mem_append, List.mem_filter, decide_eq_true_eq]
    constructor
    · rintro (⟨_, h⟩ | ⟨h, _⟩) <;> exact h
    · intro h
      by_cases ha : a ∈ old
      · exact Or.inl ⟨ha, h⟩
      · exact Or.inr ⟨h, ha⟩
  · refine List.nodup_append.2 ⟨List.Nodup.sublist List.filter_sublist (nodup_of_key ho),
      List.Nodup.sublist List.filter_sublist hnd, ?_⟩
    intro a ha b hb hab
    subst hab
    simp only [List.mem_filter, decide_eq_true_eq] at ha hb
    exact hb.2 ha.1

omit [DecidableEq α] in
/-- A successful keyed apply to a table unique by key leaves it unique by key. -/
theorem keyed_unique (key : α → κ) (t t' : List α) (dels : List κ) (ins : List α)
    (ht : (t.map key).Nodup) (h : keyedApply key t dels ins = some t') : (t'.map key).Nodup := by
  unfold keyedApply at h
  simp only at h
  split at h
  · rename_i hc
    obtain ⟨_, _, hi, hd⟩ := hc
    simp only [Option.some.injEq] at h
    subst h
    rw [List.map_append]
    refine List.nodup_append.2
      ⟨List.Nodup.sublist (List.Sublist.map key List.filter_sublist) ht, hi, ?_⟩
    intro k hk k' hk' hkk
    subst hkk
    obtain ⟨r, hr, rfl⟩ := List.mem_map.1 hk
    obtain ⟨p, hp, hpk⟩ := List.mem_map.1 hk'
    exact hd p hp r hr hpk
  · simp at h

end Keyed

end Wvlet.Incremental
