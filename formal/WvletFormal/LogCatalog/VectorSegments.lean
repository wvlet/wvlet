/-
Licensed under the Apache License, Version 2.0.

What a nearest-neighbour search through vector index segments keeps although it is approximate.
A segment puts every row of its data file in one cluster. A search visits some of the clusters,
drops the rows that a delete file hides or the filter rejects, keeps some of the rest by an
estimate of their distance, and ranks those by the exact distance. With fewer than k rows left it
ranks every live row that passes the filter, as the scan does.

The rows of the model are those of a table with a vector (a scan returns no other), and its clusters
those of all chunks of all segments. A data file without a segment is one more cluster, as are the
rows of a chunk that no cluster holds: a search always visits the first kind and the rows that it
must rank exactly, and the rows that rank last only with every cluster.

- `search_mem`: only live rows that pass the filter are returned, whatever the index offers.
- `search_length`: k rows, or all there are, exactly as many as the scan.
- `search_all_eq_scan`: visiting every cluster and keeping every row gives the rows of the scan, in
  its order.
-/
namespace Wvlet.LogCatalog.VectorSegments

variable {Row : Type}

/-- The k first rows by exact distance; `le` breaks ties by the position of the row. -/
def top (le : Row → Row → Bool) (k : Nat) (rows : List Row) : List Row :=
  (rows.mergeSort le).take k

theorem top_mem (le : Row → Row → Bool) (k : Nat) (rows : List Row) (x : Row)
    (h : x ∈ top le k rows) : x ∈ rows :=
  (List.mergeSort_perm rows le).mem_iff.mp (List.mem_of_mem_take h)

theorem top_length (le : Row → Row → Bool) (k : Nat) (rows : List Row) :
    (top le k rows).length = min k rows.length := by
  simp [top, List.length_take, List.length_mergeSort]

theorem top_perm (le : Row → Row → Bool) (trans : ∀ a b c, le a b → le b c → le a c)
    (total : ∀ a b, le a b || le b a) (antisymm : ∀ a b, le a b → le b a → a = b)
    (k : Nat) (xs ys : List Row) (h : xs.Perm ys) : top le k xs = top le k ys := by
  unfold top
  congr 1
  exact List.Perm.eq_of_pairwise (fun a b _ _ => antisymm a b)
    (List.pairwise_mergeSort trans total xs) (List.pairwise_mergeSort trans total ys)
    (((List.mergeSort_perm xs le).trans h).trans (List.mergeSort_perm ys le).symm)

/-- The rows of the visited clusters. -/
def visit {C : Type} [DecidableEq C] (cluster : Row → C) (clusters : List C) (rows : List Row) :
    List Row :=
  clusters.flatMap (fun c => rows.filter (fun r => cluster r = c))

theorem visit_mem {C : Type} [DecidableEq C] (cluster : Row → C) (clusters : List C)
    (rows : List Row) (x : Row) (h : x ∈ visit cluster clusters rows) : x ∈ rows := by
  simp only [visit, List.mem_flatMap, List.mem_filter] at h
  obtain ⟨_, _, h, _⟩ := h
  exact h

theorem visit_all {C : Type} [DecidableEq C] (cluster : Row → C) (clusters : List C)
    (nodup : clusters.Nodup) (rows : List Row) (all : ∀ r ∈ rows, cluster r ∈ clusters) :
    (visit cluster clusters rows).Perm rows := by
  induction clusters generalizing rows with
  | nil =>
    cases rows with
    | nil => simp [visit]
    | cons r _ => exact absurd (all r (by simp)) (by simp)
  | cons c cs ih =>
    have hc := List.nodup_cons.mp nodup
    have rest : visit cluster cs rows = visit cluster cs (rows.filter (fun r => !(cluster r = c))) := by
      unfold visit
      simp only [List.filter_filter]
      rw [List.flatMap_def, List.flatMap_def]
      congr 1
      apply List.map_congr_left
      intro d hd
      apply List.filter_congr
      intro r _
      have : d ≠ c := fun e => hc.1 (e ▸ hd)
      by_cases e : cluster r = d <;> simp [e, this]
    have step : visit cluster (c :: cs) rows
        = rows.filter (fun r => cluster r = c) ++ visit cluster cs rows := by simp [visit]
    rw [step, rest]
    refine (List.Perm.append_left _ (ih hc.2 _ ?_)).trans (List.filter_append_perm _ rows)
    intro r hr
    have h := List.mem_filter.mp hr
    have := all r h.1
    simp at h this
    exact this.resolve_left h.2

theorem visit_sublist {C : Type} [DecidableEq C] (cluster : Row → C) (rows : List Row)
    (some all : List C) (h : some.Sublist all) :
    (visit cluster some rows).Sublist (visit cluster all rows) := by
  induction h with
  | slnil => exact List.Sublist.refl _
  | cons c _ ih =>
    simp only [visit, List.flatMap_cons] at ih ⊢
    exact ih.trans (List.sublist_append_right _ _)
  | cons_cons c _ ih =>
    simp only [visit, List.flatMap_cons] at ih ⊢
    exact (List.Sublist.refl _).append ih

/-- A search: `keep` picks candidates among the visited rows that are live and pass (`ok`). -/
def search {C : Type} [DecidableEq C] (le : Row → Row → Bool) (cluster : Row → C) (ok : Row → Bool)
    (keep : List Row → List Row) (clusters : List C) (k : Nat) (rows : List Row) : List Row :=
  let candidates := keep ((visit cluster clusters rows).filter ok)
  if k ≤ candidates.length then top le k candidates else top le k (rows.filter ok)

section Contract

variable {C : Type} [DecidableEq C] (le : Row → Row → Bool) (cluster : Row → C) (ok : Row → Bool)
  (keep : List Row → List Row) (clusters : List C) (k : Nat) (rows : List Row)

theorem search_mem (sub : ∀ xs, ∀ x ∈ keep xs, x ∈ xs) (x : Row)
    (h : x ∈ search le cluster ok keep clusters k rows) : x ∈ rows ∧ ok x = true := by
  simp only [search] at h
  split at h
  · have := List.mem_filter.mp (sub _ x (top_mem le k _ x h))
    exact ⟨visit_mem cluster clusters rows x this.1, this.2⟩
  · exact List.mem_filter.mp (top_mem le k _ x h)

/-- `candidates ≤ live` holds as each row is in one cluster and `keep` repeats none. -/
theorem search_length (nodup : clusters.Nodup) (all : ∀ r ∈ rows, cluster r ∈ clusters)
    (sub : ∀ xs, (keep xs).length ≤ xs.length) (visited : List C) (hv : visited.Sublist clusters) :
    (search le cluster ok keep visited k rows).length = min k (rows.filter ok).length := by
  have h1 : ((visit cluster visited rows).filter ok).length ≤ (rows.filter ok).length := by
    have s : (visit cluster visited rows).Sublist (visit cluster clusters rows) :=
      visit_sublist cluster rows visited clusters hv
    calc ((visit cluster visited rows).filter ok).length
        ≤ ((visit cluster clusters rows).filter ok).length := (s.filter ok).length_le
      _ = (rows.filter ok).length := ((visit_all cluster clusters nodup rows all).filter ok).length_eq
  have h2 := sub ((visit cluster visited rows).filter ok)
  simp only [search]
  split <;> rw [top_length] <;> omega

theorem search_all_eq_scan (trans : ∀ a b c, le a b → le b c → le a c)
    (total : ∀ a b, le a b || le b a) (antisymm : ∀ a b, le a b → le b a → a = b)
    (nodup : clusters.Nodup) (all : ∀ r ∈ rows, cluster r ∈ clusters) :
    search le cluster ok id clusters k rows = top le k (rows.filter ok) := by
  simp only [search, id]
  split
  · exact top_perm le trans total antisymm k _ _
      ((visit_all cluster clusters nodup rows all).filter ok)
  · rfl

end Contract

end Wvlet.LogCatalog.VectorSegments
