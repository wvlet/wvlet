/-
Licensed under the Apache License, Version 2.0.

Path changes of a workspace (plans/2026-12-14-lstore-changesets.md, "Path changes of a
workspace"; phase 2 of workspaces in plans/2026-12-16-lstore-workspaces-phase2.md): the change
feed `changes(ws, from: a, to: b)` gives, per transaction, the paths whose entry it changed, each
with its entry before and after.

- An entry's identity is `key e`: the feed compares SHA-256, mode, and metadata, not the object
  path, so a repack or a put of the same bytes changes no path. `get s p` is the key of the entry at
  `p` in state `s`.
- `chg a b p`: the change of path `p` from `a` to `b`, none when its key is the same. `diff a b`:
  the changes of every path of either state (one per path when each state has one entry per path,
  as `WF` states do); `diff_at`: the change it gives a path is `chg`.
- `after f d`: the keys `f` read through the changes `d`, the new key where one names a path.
  `after_diff`: reading `a` through `diff a b` reads `b`.
- `txDiffs s ts`: each transaction's changes against the state the earlier ones left (those of its
  batch included), as table changes are taken.
- `path_changes_compose`: the per-transaction changes, applied in order to the keys at `a`, give
  the keys at `b`.
- `path_changes_net`: netting them per path (the first change's old entry, the last one's new
  entry, dropped when their keys are equal) gives the same keys as `chg a b` path by path. Only the
  keys agree: after a repack, the netted entries name intermediate objects, so `net: true` and
  `show diff` compute the direct diff instead.
-/
import WvletFormal.LogCatalog.Workspace

namespace Wvlet.LogCatalog.PathChanges

open Wvlet.LogCatalog Wvlet.LogCatalog.Workspace

set_option linter.unusedSectionVars false

variable {E I : Type} [DecidableEq I] (key : E → I)

/-- The key of the entry at path `p`. -/
def get (s : Snap Path E) (p : Path) : Option I := ((s.find? (·.1 == p)).map (·.2)).map key

/-- One path's change: its entry before and after. -/
structure Change (E : Type) where
  path : Path
  old : Option E
  new : Option E

/-- The entry at path `p`. -/
def entryAt (s : Snap Path E) (p : Path) : Option E := (s.find? (·.1 == p)).map (·.2)

/-- The change of path `p` from `a` to `b`: none when its key is the same. -/
def chg (a b : Snap Path E) (p : Path) : Option (Change E) :=
  if get key a p = get key b p then none else some ⟨p, entryAt a p, entryAt b p⟩

/-- The paths of either state, each once when each state has one entry per path. -/
def keys (a b : Snap Path E) : List Path :=
  paths a ++ (paths b).filter fun p => !(paths a).contains p

/-- The path changes from `a` to `b`. -/
def diff (a b : Snap Path E) : List (Change E) := (keys a b).filterMap (chg key a b)

/-- The change that names path `p`. -/
def at? (d : List (Change E)) (p : Path) : Option (Change E) := d.find? (·.path == p)

/-- Keys `f` read through changes `d`. -/
def after (f : Path → Option I) (d : List (Change E)) : Path → Option I :=
  fun p => match at? d p with
    | some c => c.new.map key
    | none => f p

/-- Each transaction's changes against the state the earlier ones left. -/
def txDiffs : Snap Path E → List (List (WOp E)) → List (List (Change E))
  | _, [] => []
  | s, t :: ts => diff key s (applyWs s t) :: txDiffs (applyWs s t) ts

/-- The changes that name path `p`, in commit order. -/
def touches (ds : List (List (Change E))) (p : Path) : List (Change E) :=
  ds.filterMap fun d => at? d p

/-- Net change of path `p`: the first change's old entry and the last one's new entry, none when
their keys are equal. -/
def net (ds : List (List (Change E))) (p : Path) : Option (Change E) :=
  match touches ds p with
  | [] => none
  | c :: cs =>
    let n := cs.foldl (fun _ x => x.new) c.new
    if c.old.map key = n.map key then none else some ⟨p, c.old, n⟩

/-! ### One diff -/

theorem get_eq (s : Snap Path E) (p : Path) : get key s p = (entryAt s p).map key := rfl

theorem mem_paths_of_entryAt {s : Snap Path E} {p : Path} {e : E} (h : entryAt s p = some e) :
    p ∈ paths s := by
  unfold entryAt at h
  cases hf : s.find? (·.1 == p) with
  | none => simp [hf] at h
  | some x =>
    have hx := List.mem_of_find?_eq_some hf
    have hp := List.find?_some hf
    simp only [beq_iff_eq] at hp
    unfold paths
    exact List.mem_map.mpr ⟨x, hx, hp⟩

theorem chg_none_of_not_mem {a b : Snap Path E} {p : Path}
    (ha : p ∉ paths a) (hb : p ∉ paths b) : chg key a b p = none := by
  have hea : entryAt a p = none := by
    cases h : entryAt a p with
    | none => rfl
    | some e => exact absurd (mem_paths_of_entryAt h) ha
  have heb : entryAt b p = none := by
    cases h : entryAt b p with
    | none => rfl
    | some e => exact absurd (mem_paths_of_entryAt h) hb
  simp [chg, get_eq, hea, heb]

theorem chg_path {a b : Snap Path E} {q : Path} {c : Change E} (h : chg key a b q = some c) :
    c.path = q := by
  unfold chg at h
  split at h
  · simp at h
  · cases h; rfl

theorem at?_filterMap (a b : Snap Path E) (p : Path) :
    ∀ l : List Path, (p ∈ l ∨ chg key a b p = none) →
      at? (l.filterMap (chg key a b)) p = chg key a b p
  | [], h => by
    simp only [List.not_mem_nil, false_or] at h
    simp [at?, h]
  | q :: l, h => by
    rw [List.filterMap_cons]
    cases hq : chg key a b q with
    | none =>
      have h' : p ∈ l ∨ chg key a b p = none := by
        rcases h with h | h
        · rcases List.mem_cons.mp h with rfl | h
          · exact Or.inr hq
          · exact Or.inl h
        · exact Or.inr h
      exact at?_filterMap a b p l h'
    | some c =>
      have hc := chg_path key hq
      by_cases hpq : q = p
      · subst hpq
        simp [at?, hc, hq]
      · have h' : p ∈ l ∨ chg key a b p = none := by
          rcases h with h | h
          · rcases List.mem_cons.mp h with h | h
            · exact absurd h.symm hpq
            · exact Or.inl h
          · exact Or.inr h
        have hne : (c.path == p) = false := by simp [hc, hpq]
        simp only [at?, List.find?_cons, hne] at *
        exact at?_filterMap a b p l h'

theorem mem_keys (a b : Snap Path E) (p : Path) : p ∈ keys a b ↔ p ∈ paths a ∨ p ∈ paths b := by
  unfold keys
  constructor
  · intro h
    rcases List.mem_append.mp h with h | h
    · exact Or.inl h
    · exact Or.inr (List.mem_filter.mp h).1
  · intro h
    by_cases ha : p ∈ paths a
    · exact List.mem_append.mpr (Or.inl ha)
    · rcases h with h | h
      · exact absurd h ha
      · exact List.mem_append.mpr (Or.inr (List.mem_filter.mpr ⟨h, by simp [ha]⟩))

/-- The change `diff a b` gives a path is its change from `a` to `b`. -/
theorem diff_at (a b : Snap Path E) (p : Path) : at? (diff key a b) p = chg key a b p := by
  apply at?_filterMap
  by_cases h : p ∈ paths a ∨ p ∈ paths b
  · exact Or.inl ((mem_keys a b p).mpr h)
  · rw [not_or] at h
    exact Or.inr (chg_none_of_not_mem key h.1 h.2)

/-- Reading `a` through `diff a b` reads `b`. -/
theorem after_diff (a b : Snap Path E) : after key (get key a) (diff key a b) = get key b := by
  funext p
  simp only [after, diff_at]
  by_cases hk : get key a p = get key b p
  · simp [chg, hk]
  · rw [chg, ite_eq_right hk]
    rfl

/-! ### Transactions in order -/

/-- The per-transaction changes, applied in order to the keys at `a`, give the keys at `b`. -/
theorem path_changes_compose (s : Snap Path E) (ts : List (List (WOp E))) :
    (txDiffs key s ts).foldl (after key) (get key s) = get key (ts.foldl applyWs s) := by
  induction ts generalizing s with
  | nil => rfl
  | cons t ts ih =>
    simp only [txDiffs, List.foldl_cons, after_diff]
    exact ih _

theorem touches_cons (d : List (Change E)) (ds : List (List (Change E))) (p : Path) :
    touches (d :: ds) p = (at? d p).toList ++ touches ds p := by
  unfold touches
  rw [List.filterMap_cons]
  cases at? d p <;> rfl

/-- Folding over a nonempty list of changes ends at its last one, whatever it starts from. -/
theorem fold_key (cs : List (Change E)) (x y : Option E) (h : x.map key = y.map key) :
    (cs.foldl (fun _ c => c.new) x).map key = (cs.foldl (fun _ c => c.new) y).map key := by
  cases cs with
  | nil => simpa using h
  | cons c cs => simp only [List.foldl_cons]

/-- The last change of a path ends at its key at `b`, or none changed it and it stayed. -/
theorem touches_last (s : Snap Path E) (ts : List (List (WOp E))) (p : Path) :
    ((touches (txDiffs key s ts) p).foldl (fun _ x => x.new) (entryAt s p)).map key =
      get key (ts.foldl applyWs s) p := by
  induction ts generalizing s with
  | nil => rfl
  | cons t ts ih =>
    simp only [txDiffs, touches_cons, diff_at, List.foldl_cons]
    rw [← ih (applyWs s t)]
    unfold chg
    split
    · rename_i heq
      simp only [Option.toList, List.nil_append]
      exact fold_key key _ _ _ heq
    · simp

/-- The first change of a path starts at its key at `a`. -/
theorem touches_head (s : Snap Path E) (ts : List (List (WOp E))) (p : Path) (c : Change E)
    (cs : List (Change E)) (h : touches (txDiffs key s ts) p = c :: cs) :
    c.old.map key = get key s p := by
  induction ts generalizing s with
  | nil => simp [txDiffs, touches] at h
  | cons t ts ih =>
    simp only [txDiffs, touches_cons, diff_at] at h
    unfold chg at h
    split at h
    · rename_i heq
      simp only [Option.toList, List.nil_append] at h
      rw [heq]
      exact ih (applyWs s t) h
    · simp only [Option.toList, List.cons_append, List.nil_append, List.cons.injEq] at h
      rw [← h.1]
      rfl

/-- The keys of a change, before and after. -/
def keysOf (c : Change E) : Option I × Option I := (c.old.map key, c.new.map key)

/-- Netting the per-transaction changes of a path gives its change from `a` to `b`. -/
theorem path_changes_net (s : Snap Path E) (ts : List (List (WOp E))) (p : Path) :
    (net key (txDiffs key s ts) p).map (keysOf key) =
      (chg key s (ts.foldl applyWs s) p).map (keysOf key) := by
  have hl := touches_last key s ts p
  unfold net chg
  cases h : touches (txDiffs key s ts) p with
  | nil =>
    rw [h] at hl
    simp only [List.foldl_nil] at hl
    rw [← get_eq] at hl
    simp [hl]
  | cons c cs =>
    have hh := touches_head key s ts p c cs h
    rw [h] at hl
    simp only [List.foldl_cons] at hl
    by_cases hk : get key s p = get key (ts.foldl applyWs s) p
    · simp [hh, hl, hk]
    · dsimp only
      rw [hh, hl, ite_eq_right hk, ite_eq_right hk]
      simp only [Option.map_some, keysOf]
      rw [hh, hl]
      rfl

end Wvlet.LogCatalog.PathChanges
