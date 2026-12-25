/-
Licensed under the Apache License, Version 2.0.

The three-way merge of a workspace, path by path, and its commit rule
(plans/2026-12-17-lstore-workspaces-phase4.md). `B` is the merge base's state, `O` (ours) the
target's, and `T` (theirs) the source's. Entries compare by `key`, as path changes do, and the merge
of two changed contents (`cm`, diff3 for text) stays abstract.

- `merge3 b o t`: the outcome at one path: keep ours, take theirs, write merged contents, or a
  conflict. `merge3_theirs_unchanged`, `merge3_ours_unchanged`: the side that changed wins;
  `merge3_same`: a change made alike on both sides is kept. `merge3_conflict_iff`: a conflict is
  exactly two different changes that `cm` can't combine. `merge3_symm`: swapping the sides gives
  the same result, up to which label the kept side has. Paths are independent here: a file on one
  side at a folder of the other is a conflict the merge adds, not modeled.
- `merged B O T`: the merged state. `touched B T`: the paths the source changed, the only ones a
  merge can write (`untouched_kept`).
- **Commit rule.** A merge computed at the target's version `O` writes `merged B O T` at the touched
  paths, and commits at a later state `H` under `NoPathChangeSince(O, touched paths)`.
  `merge_commit`: the commit then gives `merged B H T`, the merge at the version before it, and it
  has the same conflicts (`merge_commit_conflicts`). `npcs_agree` derives its hypothesis from
  `NoPathChangeSince` over a workspace log. `B` is the base at both versions: the commit also needs
  that no other `MergeFrom` landed on the target in between (`MergeBase.base_commit_stable`).
- `written_paths_not_enough`: naming only the paths the merge writes isn't enough. When both sides
  changed a path alike, the merge doesn't write it; if the target then reverts it, merging at the
  new version would take theirs, while the commit keeps the revert.
- Revert and cherry-pick are the same merge over one changeset's paths: `B` is the state after it
  and `T` the one before it for a revert, and the reverse for a cherry-pick. `revert_undoes`,
  `pick_applies`: on paths the target didn't change since, they undo and apply it.
-/
import WvletFormal.LogCatalog.PathChanges

namespace Wvlet.LogCatalog.Merge

open Wvlet.LogCatalog Wvlet.LogCatalog.Workspace

variable {E I P : Type} [DecidableEq I] (key : E → I) (cm : Option E → E → E → Option E)

inductive Outcome (E : Type) where
  | keep
  | take (theirs : Option E)
  | write (e : E)
  | conflict
  deriving Repr, DecidableEq

/-- The merge of one path, by its entries at the base, ours, and theirs. -/
def merge3 (b o t : Option E) : Outcome E :=
  if t.map key = b.map key then .keep
  else if o.map key = t.map key then .keep
  else if o.map key = b.map key then .take t
  else match o, t with
    | some x, some y => match cm b x y with
      | some e => .write e
      | none => .conflict
    | _, _ => .conflict

/-- The entry an outcome leaves at the path; a conflict leaves ours until it is resolved. -/
def Outcome.entry (o : Option E) : Outcome E → Option E
  | .keep => o
  | .take t => t
  | .write e => some e
  | .conflict => o

theorem merge3_theirs_unchanged (b o t : Option E) (h : t.map key = b.map key) :
    merge3 key cm b o t = .keep := by
  simp [merge3, h]

theorem merge3_ours_unchanged (b o t : Option E) (h : o.map key = b.map key) :
    ((merge3 key cm b o t).entry o).map key = t.map key := by
  unfold merge3
  split
  · rename_i ht
    simp [Outcome.entry, h, ht]
  · split
    · rename_i hot
      simpa [Outcome.entry] using hot
    · simp [Outcome.entry]

theorem merge3_same (b o t : Option E) (h : o.map key = t.map key) :
    merge3 key cm b o t = .keep := by
  unfold merge3
  by_cases ht : t.map key = b.map key
  · rw [ite_eq_left ht]
  · rw [ite_eq_right ht, ite_eq_left h]

/-- A conflict is two different changes whose contents don't merge. -/
theorem merge3_conflict_iff (b o t : Option E) :
    merge3 key cm b o t = .conflict ↔
      t.map key ≠ b.map key ∧ o.map key ≠ t.map key ∧ o.map key ≠ b.map key ∧
        ∀ x y, o = some x → t = some y → cm b x y = none := by
  unfold merge3
  by_cases h1 : t.map key = b.map key
  · simp [h1]
  · by_cases h2 : o.map key = t.map key
    · simp [h1, h2]
    · by_cases h3 : o.map key = b.map key
      · have h2' : ¬ t.map key = o.map key := fun h => h2 h.symm
        rw [ite_eq_right h1, ite_eq_right h2, ite_eq_left h3]
        simp [h3]
      · simp only [h1, h2, h3, ite_false, ne_eq, not_false_eq_true, true_and]
        cases o with
        | none => simp
        | some x => cases t with
          | none => simp
          | some y =>
            cases hc : cm b x y <;> simp [hc]

/-- Swapping the sides gives the same entry up to its key, and the same conflicts, when the content
merge is symmetric. -/
theorem merge3_symm (hcm : ∀ b x y, (cm b x y).map key = (cm b y x).map key) (b o t : Option E) :
    (merge3 key cm b o t = .conflict ↔ merge3 key cm b t o = .conflict) ∧
      (merge3 key cm b o t ≠ .conflict →
        ((merge3 key cm b o t).entry o).map key = ((merge3 key cm b t o).entry t).map key) := by
  have hnone : ∀ x y, cm b x y = none → cm b y x = none := by
    intro x y h
    have := hcm b x y
    rw [h] at this
    simpa using this.symm
  constructor
  · rw [merge3_conflict_iff, merge3_conflict_iff]
    constructor
    · rintro ⟨h1, h2, h3, h4⟩
      exact ⟨h3, Ne.symm h2, h1, fun x y hx hy => hnone y x (h4 y x hy hx)⟩
    · rintro ⟨h1, h2, h3, h4⟩
      exact ⟨h3, Ne.symm h2, h1, fun x y hx hy => hnone y x (h4 y x hy hx)⟩
  · intro hn
    by_cases h1 : t.map key = b.map key
    · rw [merge3_theirs_unchanged key cm b o t h1, merge3_ours_unchanged key cm b t o h1]
      rfl
    · by_cases h3 : o.map key = b.map key
      · rw [merge3_ours_unchanged key cm b o t h3, merge3_theirs_unchanged key cm b t o h3]
        rfl
      · by_cases h2 : o.map key = t.map key
        · rw [merge3_same key cm b o t h2, merge3_same key cm b t o h2.symm]
          exact h2
        · have h2' : ¬ t.map key = o.map key := fun h => h2 h.symm
          unfold merge3 at hn ⊢
          simp only [h1, h2, h2', h3, ite_false] at hn ⊢
          cases o with
          | none => simp at hn
          | some x => cases t with
            | none => simp at hn
            | some y =>
              have := hcm b x y
              cases hc : cm b x y with
              | none => simp [hc] at hn
              | some e =>
                rw [hc] at this
                cases hc' : cm b y x with
                | none => simp [hc'] at this
                | some e' =>
                  rw [hc'] at this
                  simpa [Outcome.entry, hc, hc'] using this

/-! ### A whole workspace -/

/-- The merged state: each path's outcome applied to ours. -/
def merged (B O T : P → Option E) (p : P) : Option E :=
  (merge3 key cm (B p) (O p) (T p)).entry (O p)

/-- The paths the source changed since the base. -/
def touched (B T : P → Option E) (p : P) : Prop := (T p).map key ≠ (B p).map key

theorem untouched_kept (B O T : P → Option E) (p : P) (h : ¬ touched key B T p) :
    merged key cm B O T p = O p := by
  unfold touched at h
  rw [merged, merge3_theirs_unchanged key cm _ _ _ (by simpa using h)]
  rfl

/-- The state after committing a merge computed at `O` on state `H`: the touched paths hold the
merge's entries, and others stay. -/
def commitOn (B T : P → Option E) [DecidablePred (touched key B T)] (O H : P → Option E) (p : P) : Option E :=
  if touched key B T p then merged key cm B O T p else H p

/-- Under the commit rule, with the base unchanged, the commit equals the merge at the version before
it. -/
theorem merge_commit (B O H T : P → Option E) [DecidablePred (touched key B T)]
    (hc : ∀ p, touched key B T p → H p = O p) (p : P) :
    commitOn key cm B T O H p = merged key cm B H T p := by
  unfold commitOn
  split
  · rename_i ht
    simp only [merged, hc p ht]
  · rename_i ht
    exact (untouched_kept key cm B H T p ht).symm

/-- So a merge without conflicts still has none. -/
theorem merge_commit_conflicts (B O H T : P → Option E)
    (hc : ∀ p, touched key B T p → H p = O p) (p : P) :
    merge3 key cm (B p) (H p) (T p) = .conflict ↔ merge3 key cm (B p) (O p) (T p) = .conflict := by
  by_cases ht : touched key B T p
  · rw [hc p ht]
  · unfold touched at ht
    have ht' : (T p).map key = (B p).map key := by simpa using ht
    rw [merge3_theirs_unchanged key cm _ _ _ ht', merge3_theirs_unchanged key cm _ _ _ ht']

omit [DecidableEq I] in
/-- `NoPathChangeSince` over selectors matching `p` gives the hypothesis of `merge_commit`. -/
theorem npcs_agree (s : Snap Path E) (ops : List (WOp E)) (sels : List Sel)
    (h : npcs s ops sels = true) (p : Path) (hp : matchedBy sels p = true) :
    PathChanges.entryAt (applyWs s ops) p = PathChanges.entryAt s p := by
  have hs := npcs_stable s ops sels h p hp
  have head : ∀ x : Snap Path E, x.find? (·.1 == p) = (at_ x p).head? := by
    intro x
    simp only [at_, List.head?_filter]
    congr 1
    funext y
    exact Bool.eq_iff_iff.mpr (by simp)
  simp only [PathChanges.entryAt, head, hs]

/-- Both sides changed a path from 1 to 2; the target then went back to 1. Merging at the target's
new version takes 2, but a commit that names only the paths the merge wrote (none) keeps 1. -/
theorem written_paths_not_enough :
    let cm : Option Nat → Nat → Nat → Option Nat := fun _ _ _ => none
    let B := some 1
    let O := some 2
    let T := some 2
    let H := some 1
    merge3 id cm B O T = .keep ∧ (merge3 id cm B H T).entry H = some 2 := by
  decide

/-! ### Revert and cherry-pick -/

/-- Where the target still has what the changeset (`before` to `after`) left, a revert, merged with
base `after` and theirs `before`, goes back to `before`. -/
theorem revert_undoes (before after O : P → Option E) (p : P)
    (h : (O p).map key = (after p).map key) :
    (merged key cm after O before p).map key = (before p).map key :=
  merge3_ours_unchanged key cm _ _ _ h

/-- Where the target has what the changeset started from, a cherry-pick gives what it left. -/
theorem pick_applies (before after O : P → Option E) (p : P)
    (h : (O p).map key = (before p).map key) :
    (merged key cm before O after p).map key = (after p).map key :=
  merge3_ours_unchanged key cm _ _ _ h

end Wvlet.LogCatalog.Merge
