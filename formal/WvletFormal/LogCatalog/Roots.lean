/-
Licensed under the Apache License, Version 2.0.

Roots of the L-Store catalog (plans/2026-12-04-lstore-stats-compaction.md): compaction moves the
statistics of every file that operations before a bound added into root partition sets, so replay
can keep a file's identity and liveness without its statistics. Compaction is not a commit: the
files a read sees, and their statistics, are the same with or without a root.

The model uses the plain partition-set semantics `PartitionSets.runS` (proved equal to the pointer
bookkeeping by `run_vis`), with a file's payload `α` standing for its statistics.

- `rootAt`: the root of the operations before `bound`: every file they added (`added`), split into
  the files visible at the bound (`live`) and the others (`hist`).
- `added_append`: a later root is the earlier root's files plus those of the operations between,
  which is how compaction builds it incrementally.
- `read_root`: a read after any number of operations, at, before, or after the root's bound, whose
  in-memory payloads of covered files were replaced by anything (`strip`), gets every payload back
  from the root's files: from `live` alone when it reads at or after the bound, else from both.
- `delete_after_root`: a delete committed after appends whose statistics moved into root partition
  sets, checked by the sets' merged statistics (what `NoMatchingFileSince` does for a file whose
  statistics are in the root), equals appending first.
-/
import WvletFormal.LogCatalog.PartitionSets

namespace Wvlet.LogCatalog.Roots

open Wvlet.LogCatalog.Pruning
open Wvlet.LogCatalog.PartitionSets

variable {α : Type}

/-! ### Files the operations add -/

/-- Every file the operations from `n` add, with its payload. Adds and attaches always apply. -/
def added : Nat → List (Op α) → List (FileId × α)
  | _, [] => []
  | n, .add fs :: ops => enumFrom n 0 fs ++ added (n + 1) ops
  | n, .attach fs :: ops => enumFrom n 0 fs ++ added (n + 1) ops
  | n, _ :: ops => added (n + 1) ops

theorem enumFrom_snd (o m : Nat) (as : List α) : ∀ e ∈ enumFrom o m as, m ≤ e.1.2 := by
  induction as generalizing m with
  | nil => simp [enumFrom]
  | cons a as ih =>
    intro e he
    simp only [enumFrom, List.mem_cons] at he
    rcases he with he | he
    · subst he; exact Nat.le_refl _
    · exact Nat.le_of_succ_le (ih (m + 1) e he)

theorem enumFrom_nodup (o m : Nat) (as : List α) : ((enumFrom o m as).map (·.1)).Nodup := by
  induction as generalizing m with
  | nil => simp [enumFrom]
  | cons a as ih =>
    simp only [enumFrom, List.map_cons, List.nodup_cons]
    refine ⟨?_, ih (m + 1)⟩
    intro h
    obtain ⟨e, he, hid⟩ := List.mem_map.mp h
    have := enumFrom_snd o (m + 1) as e he
    rw [hid] at this
    simp at this
    omega

theorem added_op (ops : List (Op α)) :
    ∀ (n : Nat), ∀ e ∈ added n ops, n ≤ e.1.1 ∧ e.1.1 < n + ops.length := by
  induction ops with
  | nil => intro n e he; simp [added] at he
  | cons op ops ih =>
    intro n e he
    have tail : e ∈ added (n + 1) ops → n ≤ e.1.1 ∧ e.1.1 < n + (op :: ops).length := by
      intro h
      have := ih (n + 1) e h
      simp only [List.length_cons]
      omega
    cases op with
    | add fs =>
      simp only [added, List.mem_append] at he
      rcases he with he | he
      · have := enumFrom_op n 0 fs e he
        simp only [List.length_cons]
        omega
      · exact tail he
    | attach fs =>
      simp only [added, List.mem_append] at he
      rcases he with he | he
      · have := enumFrom_op n 0 fs e he
        simp only [List.length_cons]
        omega
      · exact tail he
    | retire i => exact tail he
    | retireAll => exact tail he
    | clone => exact tail he

theorem added_nodup (ops : List (Op α)) : ∀ (n : Nat), ((added n ops).map (·.1)).Nodup := by
  induction ops with
  | nil => intro n; simp [added]
  | cons op ops ih =>
    intro n
    have disjoint : ∀ (fs : List α), ((enumFrom n 0 fs ++ added (n + 1) ops).map (·.1)).Nodup := by
      intro fs
      rw [List.map_append, List.nodup_append]
      refine ⟨enumFrom_nodup n 0 fs, ih (n + 1), ?_⟩
      intro a ha b hb hab
      obtain ⟨x, hx, rfl⟩ := List.mem_map.mp ha
      obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hb
      have h1 := enumFrom_op n 0 fs x hx
      have h2 := (added_op ops (n + 1) y hy).1
      have : x.1.1 = y.1.1 := by rw [hab]
      omega
    cases op with
    | add fs => exact disjoint fs
    | attach fs => exact disjoint fs
    | retire i => exact ih (n + 1)
    | retireAll => exact ih (n + 1)
    | clone => exact ih (n + 1)

theorem added_append (a b : List (Op α)) :
    ∀ (n : Nat), added n (a ++ b) = added n a ++ added (n + a.length) b := by
  induction a with
  | nil => intro n; simp [added]
  | cons op a ih =>
    intro n
    have e : n + 1 + a.length = n + (op :: a).length := by simp only [List.length_cons]; omega
    cases op <;> simp only [List.cons_append, added, ih, e, List.append_assoc]

/-! ### Visible files come from the operations -/

theorem runS_append (a b : List (Op α)) :
    ∀ (s : List (FileId × α)) (n : Nat), runS s n (a ++ b) = runS (runS s n a) (n + a.length) b := by
  induction a with
  | nil => intro s n; simp [runS]
  | cons op a ih =>
    intro s n
    simp only [List.cons_append, runS, ih, List.length_cons]
    congr 1
    omega

/-- A visible file was there at the start or was added by one of the operations. -/
theorem runS_sub (ops : List (Op α)) :
    ∀ (s : List (FileId × α)) (n : Nat), ∀ e ∈ runS s n ops, e ∈ s ∨ e ∈ added n ops := by
  induction ops with
  | nil => intro s n e he; exact Or.inl he
  | cons op ops ih =>
    intro s n e he
    simp only [runS] at he
    rcases ih _ _ e he with h | h
    · cases hv : op.valid s with
      | false =>
        simp only [hv, Bool.false_eq_true, ite_false] at h
        exact Or.inl h
      | true =>
        simp only [hv, ite_true] at h
        cases op with
        | add fs =>
          simp only [stepS, List.mem_append] at h
          rcases h with h | h
          · exact Or.inl h
          · exact Or.inr (by simp only [added, List.mem_append]; exact Or.inl h)
        | attach fs =>
          simp only [stepS, List.mem_append] at h
          rcases h with h | h
          · exact Or.inl h
          · exact Or.inr (by simp only [added, List.mem_append]; exact Or.inl h)
        | retire i =>
          simp only [stepS, List.mem_filter] at h
          exact Or.inl h.1
        | retireAll => simp [stepS] at h
        | clone => exact Or.inl h
    · right
      cases op <;> simp only [added, List.mem_append] <;> first | exact Or.inr h | exact h

/-- A file of an operation before `n` visible after the operations from `n` was visible before. -/
theorem runS_old (ops : List (Op α)) (s : List (FileId × α)) (n : Nat) (e : FileId × α)
    (he : e ∈ runS s n ops) (hlt : e.1.1 < n) : e ∈ s := by
  rcases runS_sub ops s n e he with h | h
  · exact h
  · have := (added_op ops n e h).1
    omega

/-! ### Roots -/

/-- Payloads by file id. -/
def lookup (r : List (FileId × α)) (i : FileId) : Option α := (r.find? (·.1 == i)).map (·.2)

theorem lookup_mem (r : List (FileId × α)) (hn : (r.map (·.1)).Nodup) (e : FileId × α)
    (he : e ∈ r) : lookup r e.1 = some e.2 := by
  induction r with
  | nil => simp at he
  | cons x xs ih =>
    simp only [List.map_cons, List.nodup_cons] at hn
    simp only [lookup, List.find?_cons]
    by_cases hx : x.1 = e.1
    · have hxe : x = e := by
        rcases List.mem_cons.mp he with h | h
        · exact h.symm
        · exact absurd (hx ▸ List.mem_map_of_mem (f := (·.1)) h) hn.1
      subst hxe
      simp
    · have hb : (x.1 == e.1) = false := by simpa using hx
      have he' : e ∈ xs := by
        rcases List.mem_cons.mp he with h | h
        · exact absurd (by rw [h]) hx
        · exact h
      simp only [hb]
      exact ih hn.2 he'

/-- A root covering the operations from `n` to before `bound`: their files, live or not at `bound`. -/
structure Root (α : Type) where
  bound : Nat
  live : List (FileId × α)
  hist : List (FileId × α)

def visibleAt (s : List (FileId × α)) (e : FileId × α) : Bool := (s.map (·.1)).contains e.1

/-- The root of operations `pre`, the first of which is operation `n`. -/
def rootAt (n : Nat) (pre : List (Op α)) : Root α :=
  let vis := runS [] n pre
  let all := added n pre
  ⟨n + pre.length, all.filter (visibleAt vis), all.filter fun e => !visibleAt vis e⟩

/-- The root files a read at `N` (operations before `N` applied) looks in. -/
def source (r : Root α) (N : Nat) : List (FileId × α) :=
  if r.bound ≤ N then r.live else r.live ++ r.hist

/-- The in-memory row of a file the root covers keeps its id, not its payload. -/
def stripped (r : Root α) (strip : α → α) (e : FileId × α) : FileId × α :=
  if e.1.1 < r.bound then (e.1, strip e.2) else e

/-- A read fills the payload of a covered file from the root. -/
def fill (r : Root α) (N : Nat) (e : FileId × α) : FileId × α :=
  if e.1.1 < r.bound then (e.1, (lookup (source r N) e.1).getD e.2) else e

theorem sublist_nodup {l r : List (FileId × α)} (h : l.Sublist r) (hn : (r.map (·.1)).Nodup) :
    (l.map (·.1)).Nodup := (h.map _).nodup hn

/--
A read after the first `N` operations, with a root over the first `S`, sees the files and payloads
of full replay.
-/
theorem read_root (strip : α → α) (all : List (Op α)) (n S N : Nat) (hS : S ≤ all.length) :
    ((runS [] n (all.take N)).map (stripped (rootAt n (all.take S)) strip)).map
        (fill (rootAt n (all.take S)) (n + N)) =
      runS [] n (all.take N) := by
  rw [List.map_map]
  conv => rhs; rw [← List.map_id (runS [] n (all.take N))]
  apply List.map_congr_left
  intro e he
  have hlenS : (all.take S).length = S := List.length_take_of_le hS
  simp only [Function.comp, id]
  by_cases hc : e.1.1 < n + S
  · have hb : (rootAt n (all.take S)).bound = n + S := by simp [rootAt, hlenS]
    have hc' : e.1.1 < (rootAt n (all.take S)).bound := by rw [hb]; exact hc
    simp only [stripped, fill, hc', ite_true]
    -- e was added by the first S operations
    have hadd : e ∈ added n (all.take S) := by
      rcases runS_sub _ [] n e he with h | h
      · simp at h
      · by_cases hNS : N ≤ S
        · have hpre : all.take S = all.take N ++ (all.take S).drop N := by
            have := List.take_append_drop N (all.take S)
            rw [List.take_take, Nat.min_eq_left hNS] at this
            exact this.symm
          rw [hpre, added_append]
          exact List.mem_append_left _ h
        · have hpre : all.take N = all.take S ++ (all.take N).drop S := by
            have := List.take_append_drop S (all.take N)
            rw [List.take_take, Nat.min_eq_left (Nat.le_of_not_le hNS)] at this
            exact this.symm
          rw [hpre, added_append, List.mem_append] at h
          rcases h with h | h
          · exact h
          · have := (added_op _ _ e h).1
            rw [hlenS] at this
            omega
    have hnd := added_nodup (all.take S) n
    by_cases hNS : n + S ≤ n + N
    · -- at or after the bound, the file was visible at the bound: it is in `live`
      have hpre : all.take N = all.take S ++ (all.take N).drop S := by
        have := List.take_append_drop S (all.take N)
        rw [List.take_take, Nat.min_eq_left (by omega)] at this
        exact this.symm
      have hvis : e ∈ runS [] n (all.take S) := by
        rw [hpre, runS_append, hlenS] at he
        exact runS_old _ _ _ e he hc
      have hlive : e ∈ (rootAt n (all.take S)).live := by
        simp only [rootAt, List.mem_filter, visibleAt]
        exact ⟨hadd, List.contains_iff_mem.mpr (List.mem_map_of_mem hvis)⟩
      have hsrc : source (rootAt n (all.take S)) (n + N) = (rootAt n (all.take S)).live := by
        simp only [source, hb, hNS, ite_true]
      have hl : lookup (rootAt n (all.take S)).live e.1 = some e.2 :=
        lookup_mem _ (sublist_nodup List.filter_sublist hnd) e hlive
      rw [hsrc, hl]
      rfl
    · have hsrc : source (rootAt n (all.take S)) (n + N) =
          (rootAt n (all.take S)).live ++ (rootAt n (all.take S)).hist := by
        simp only [source, hb, hNS, ite_false]
      have hperm : ((rootAt n (all.take S)).live ++ (rootAt n (all.take S)).hist).Perm
          (added n (all.take S)) := by
        simp only [rootAt]
        exact List.filter_append_perm _ _
      have hmem : e ∈ (rootAt n (all.take S)).live ++ (rootAt n (all.take S)).hist :=
        hperm.mem_iff.mpr hadd
      rw [hsrc, lookup_mem _ ((hperm.map _).nodup_iff.mpr hnd) e hmem]
      rfl
  · have hb : (rootAt n (all.take S)).bound = n + S := by simp [rootAt, hlenS]
    have hc' : ¬ e.1.1 < (rootAt n (all.take S)).bound := by rw [hb]; exact hc
    simp only [stripped, fill, hc', ite_false]

/-! ### The delete's condition over root partition sets -/

/--
Appends whose files are all in root partition sets that fail `mayMatch` by their merged statistics
hold no row of the delete's predicate, so the delete commutes with them.
-/
theorem delete_after_root (cols : List Nat) (p : List Range) (base adds : List File)
    (sets : List (List File)) (hh : ∀ fs ∈ sets, ∀ f ∈ fs, Honest f)
    (hsub : ∀ f ∈ adds, ∃ fs ∈ sets, f ∈ fs)
    (hc : sets.all fun fs => !mayMatch (pointerFile cols fs) p) :
    deleteRows p base ++ rowsOf adds = deleteRows p (base ++ adds) := by
  simp only [deleteRows, rowsOf, List.flatMap_append, List.filter_append]
  congr 1
  symm
  apply List.filter_eq_self.mpr
  intro row hrow
  simp only [List.mem_flatMap] at hrow
  obtain ⟨f, hf, hr⟩ := hrow
  obtain ⟨fs, hfs, hin⟩ := hsub f hf
  simp only [List.all_eq_true] at hc
  have hn := hc fs hfs
  cases hm : rowMatches row p
  · rfl
  · have := pointer_prune_sound cols fs p f row (hh fs hfs) hin hr hm
    simp [this] at hn

end Wvlet.LogCatalog.Roots
