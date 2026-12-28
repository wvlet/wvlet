/-
Licensed under the Apache License, Version 2.0.

Fresh reads of a mirrored table (plans/2026-12-28-oltp-htap.md): a scan at the statement's version v
reads the mirror's rows at its cursor c ≤ v, and the store's changes of versions c+1..v. A row of the
mirror whose key one of them wrote is dropped, whatever the scan's filter says about its old or new
value; the changed keys that still exist come back with their new values.

- `freshRead_eq`: pushing the filter into the mirror's scan and into the changes gives the filtered
  keyed rewrite, so the mirror's files can be pruned by the filter.
- `fresh_read_snapshot`: the read has exactly the rows of the store's snapshot at v that pass the
  filter, each once. So it equals the scan of the row store at v, for any cuts, re-seeds, and
  retries that made the mirror.
- `filtered_changes_wrong`, `newer_mirror_wrong`: the two shortcuts that break it. Keys must be
  dropped by all changes, not only by those whose new row passes the filter, and a mirror past v
  can't serve v.
-/
import WvletFormal.Oltp.Mirror

namespace Wvlet.Oltp.FreshRead

open Wvlet.Oltp
open Wvlet.Oltp.Mirror

variable {K V : Type} [DecidableEq K]

/-- The rows that pass `p`, of the mirror `m` and the changes after it up to version v. -/
def freshRead (log : List (Writes K V)) (m : Mirror K V) (p : K × V → Bool) (v : Nat) :
    List (K × V) :=
  let ws := (slice log m.cursor v).flatten
  (m.rows.filter p).filter (fun r => !writesKey ws r.1) ++ (upserts ws).filter p

theorem freshRead_eq (log : List (Writes K V)) (m : Mirror K V) (p : K × V → Bool) (v : Nat) :
    freshRead log m p v = (rewrite m.rows (slice log m.cursor v).flatten).filter p := by
  simp only [freshRead, rewrite, upserts, List.filter_append, List.filter_filter]
  congr 1
  apply List.filter_congr
  intro x _
  exact Bool.and_comm _ _

/-- A fresh read at v is the filtered snapshot at v. -/
theorem fresh_read_snapshot (log : List (Writes K V)) (m : Mirror K V) (h : Reachable log m)
    (p : K × V → Bool) (v : Nat) (hv : m.cursor ≤ v) :
    (∀ k x, (k, x) ∈ freshRead log m p v ↔ stateAt log v k = some x ∧ p (k, x) = true) ∧
      Keyed (freshRead log m p v) := by
  have hi := reachable_inv log m h
  have hk := rewrite_keyed m.rows (slice log m.cursor v).flatten hi.keyed
  have hs := batch_mirror log m.rows m.cursor v hv hi.mirror
  rw [freshRead_eq]
  refine ⟨?_, (List.Sublist.map _ List.filter_sublist).nodup hk⟩
  intro k x
  rw [List.mem_filter, ← hs k]
  constructor
  · intro ⟨hm, hp⟩
    exact ⟨look_of_mem _ hk k x hm, hp⟩
  · intro ⟨hl, hp⟩
    exact ⟨look_mem_of_some _ k x hl, hp⟩

/-- Dropping only the mirror's rows whose new row passes the filter leaves an old row behind. -/
theorem filtered_changes_wrong :
    let log : List (Writes Nat Nat) := [[(0, some 1)], [(0, some 5)]]
    let m : Mirror Nat Nat := ⟨[(0, 1)], 1⟩
    let p : Nat × Nat → Bool := fun r => r.2 < 3
    let changed := (upserts (slice log 1 2).flatten).filter p
    (m.rows.filter p).filter (fun r => !changed.any (fun c => c.1 = r.1)) ++ changed = [(0, 1)] ∧
      freshRead log m p 2 = [] := by
  decide

/-- A mirror past v shows rows of versions the statement must not see. -/
theorem newer_mirror_wrong :
    let log : List (Writes Nat Nat) := [[(0, some 1)], [(0, some 5)]]
    freshRead log ⟨[(0, 5)], 2⟩ (fun _ => true) 1 = [(0, 5)] ∧ stateAt log 1 0 = some 1 := by
  decide

end Wvlet.Oltp.FreshRead
