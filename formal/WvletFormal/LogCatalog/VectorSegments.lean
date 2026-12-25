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

On a cluster each task searches some of the files on its own, and the k nearest of what the tasks
return are the result (`searchTasks`). The three hold for it too (`searchTasks_mem`,
`searchTasks_length`, `searchTasks_all_eq_scan`), as long as every file goes to one task.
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

/-! ## A search by the tasks of a cluster -/

/-- Rows of `xs` after its k first are never among the k first with others. -/
theorem top_append_top (le : Row → Row → Bool) (trans : ∀ a b c, le a b → le b c → le a c)
    (total : ∀ a b, le a b || le b a) (antisymm : ∀ a b, le a b → le b a → a = b)
    (k : Nat) (xs ys : List Row) : top le k (top le k xs ++ ys) = top le k (xs ++ ys) := by
  have hs : (xs.mergeSort le).Pairwise (fun a b => le a b) := List.pairwise_mergeSort trans total xs
  have hp : (xs.mergeSort le).Perm xs := List.mergeSort_perm xs le
  unfold top
  generalize xs.mergeSort le = s at hs hp
  rcases Nat.lt_or_ge k s.length with hlt | hge
  · have hW : ((s.take k ++ ys).mergeSort le).Perm (s.take k ++ ys) := List.mergeSort_perm _ le
    have hWs : ((s.take k ++ ys).mergeSort le).Pairwise (fun a b => le a b) :=
      List.pairwise_mergeSort trans total _
    generalize (s.take k ++ ys).mergeSort le = W at hW hWs
    have hT : (s.take k).length = k := by rw [List.length_take]; omega
    have hWl : k ≤ W.length := by rw [hW.length_eq, List.length_append]; omega
    have hTR : ∀ t ∈ s.take k, ∀ r ∈ s.drop k, le t r = true :=
      (List.pairwise_append.mp (by rw [List.take_append_drop]; exact hs)).2.2
    have hWs' := List.pairwise_append.mp (by rw [List.take_append_drop k W]; exact hWs)
    have hXR : ∀ x ∈ W.take k, ∀ r ∈ s.drop k, le x r = true := by
      intro x hx r hr
      cases h : le x r with
      | true => rfl
      | false =>
        exfalso
        have c1 : (s.take k).countP (le · r) = (s.take k).length :=
          List.countP_eq_length.mpr (fun t ht => hTR t ht r hr)
        have c2 : (W.take k).countP (le · r) ≠ (W.take k).length := by
          intro e
          have := List.countP_eq_length.mp e x hx
          simp [h] at this
        have c3 : (W.take k).countP (le · r) ≤ (W.take k).length := List.countP_le_length
        have c4 : (W.take k).length = k := by rw [List.length_take]; omega
        have c5 := hW.countP_eq (le · r)
        rw [← List.take_append_drop k W, List.countP_append, List.countP_append] at c5
        obtain ⟨d, hd, hdr⟩ := List.countP_pos_iff.mp
          (show 0 < (W.drop k).countP (le · r) by omega)
        have := trans x d r (hWs'.2.2 x hx d hd) hdr
        simp [h] at this
    have key : (xs ++ ys).mergeSort le = W.take k ++ (W.drop k ++ s.drop k).mergeSort le := by
      apply List.Perm.eq_of_pairwise (fun a b _ _ => antisymm a b)
      · exact List.pairwise_mergeSort trans total _
      · refine List.pairwise_append.mpr ⟨hWs'.1, List.pairwise_mergeSort trans total _, ?_⟩
        intro x hx y hy
        rcases List.mem_append.mp ((List.mergeSort_perm _ le).mem_iff.mp hy) with h | h
        · exact hWs'.2.2 x hx y h
        · exact hXR x hx y h
      · refine (List.mergeSort_perm _ le).trans ?_
        refine List.Perm.trans ?_ (List.Perm.append_left _ (List.mergeSort_perm _ le).symm)
        rw [← List.append_assoc, List.take_append_drop]
        refine List.Perm.trans ?_ (hW.append_right _).symm
        refine (hp.symm.append_right ys).trans ?_
        conv => lhs; rw [← List.take_append_drop k s]
        rw [List.append_assoc, List.append_assoc]
        exact List.Perm.append_left _ List.perm_append_comm
    rw [key, List.take_append_of_le_length (by rw [List.length_take]; omega), List.take_take,
      Nat.min_self]
  · rw [List.take_of_length_le hge]
    exact top_perm le trans total antisymm k _ _ (hp.append_right ys)

/-- The k first of the k first of each part are the k first of all. -/
theorem top_flatMap_top (le : Row → Row → Bool) (trans : ∀ a b c, le a b → le b c → le a c)
    (total : ∀ a b, le a b || le b a) (antisymm : ∀ a b, le a b → le b a → a = b)
    (k : Nat) (parts : List (List Row)) :
    top le k (parts.flatMap (top le k)) = top le k parts.flatten := by
  induction parts with
  | nil => rfl
  | cons p ps ih =>
    have cut (xs ys : List Row) : top le k (top le k xs ++ ys) = top le k (xs ++ ys) :=
      top_append_top le trans total antisymm k xs ys
    simp only [List.flatMap_cons, List.flatten_cons]
    rw [cut]
    have comm (xs ys : List Row) : top le k (xs ++ ys) = top le k (ys ++ xs) :=
      top_perm le trans total antisymm k _ _ List.perm_append_comm
    rw [comm p, ← cut, ih, cut, comm]

/-- What the tasks find, each in its own rows, then the k nearest of that. -/
def searchTasks (le : Row → Row → Bool) (k : Nat) (find : List Row → List Row)
    (tasks : List (List Row)) : List Row :=
  top le k (tasks.flatMap find)

theorem searchTasks_mem (le : Row → Row → Bool) (ok : Row → Bool) (k : Nat)
    (find : List Row → List Row) (tasks : List (List Row))
    (h : ∀ rows ∈ tasks, ∀ x ∈ find rows, x ∈ rows ∧ ok x = true) (x : Row)
    (hx : x ∈ searchTasks le k find tasks) : x ∈ tasks.flatten ∧ ok x = true := by
  obtain ⟨rows, hr, hf⟩ := List.mem_flatMap.mp (top_mem le k _ x hx)
  have := h rows hr x hf
  exact ⟨List.mem_flatten.mpr ⟨rows, hr, this.1⟩, this.2⟩

theorem searchTasks_length (le : Row → Row → Bool) (ok : Row → Bool) (k : Nat)
    (find : List Row → List Row) (tasks : List (List Row))
    (h : ∀ rows ∈ tasks, (find rows).length = min k (rows.filter ok).length) :
    (searchTasks le k find tasks).length = min k (tasks.flatten.filter ok).length := by
  have sums : min k (tasks.flatMap find).length = min k (tasks.flatten.filter ok).length := by
    induction tasks with
    | nil => simp
    | cons t ts ih =>
      have h1 := h t (by simp)
      have h2 := ih (fun rows hr => h rows (by simp [hr]))
      simp only [List.flatMap_cons, List.flatten_cons, List.filter_append, List.length_append]
      omega
  simp only [searchTasks, top_length, sums]

theorem searchTasks_all_eq_scan (le : Row → Row → Bool) (ok : Row → Bool)
    (trans : ∀ a b c, le a b → le b c → le a c) (total : ∀ a b, le a b || le b a)
    (antisymm : ∀ a b, le a b → le b a → a = b) (k : Nat) (find : List Row → List Row)
    (tasks : List (List Row)) (h : ∀ rows ∈ tasks, find rows = top le k (rows.filter ok)) :
    searchTasks le k find tasks = top le k (tasks.flatten.filter ok) := by
  have same : tasks.flatMap find = (tasks.map (List.filter ok)).flatMap (top le k) := by
    induction tasks with
    | nil => rfl
    | cons t ts ih =>
      simp only [List.flatMap_cons, List.map_cons]
      rw [h t (by simp), ih (fun rows hr => h rows (by simp [hr]))]
  rw [searchTasks, same, top_flatMap_top le trans total antisymm, List.filter_flatten]

end Wvlet.LogCatalog.VectorSegments
