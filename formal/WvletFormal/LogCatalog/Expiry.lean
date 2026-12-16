/-
Licensed under the Apache License, Version 2.0.

File expiry of the L-Store catalog (plans/2026-12-05-lstore-expiry.md): a branch retains every
version at or after its floor, plus pinned versions (named snapshots), and expiry deletes the data
files and partition sets no retained version reads. Expiry is not a commit, and the log keeps its
records.

The model is one table's run of the partition-set model, operation `n` first, where reading at `N`
applies the first `N` operations. A database's kept set is the union of the kept sets of its runs
(each table, a clone continuing its parent's run, a branch continuing its parent's log), so a file
another run keeps is never deleted, and each run's theorems hold for the union.

- `keepIds`: the files visible at the floor, every file the operations after it add, and the files
  visible at each pin: a named snapshot's version, or an Iceberg export's (`export_keeps`).
- `expire_keeps`: every file a read at a retained version sees is kept, so `read_after_expire`: the
  read over the files left after expiry equals the read without expiry, with pointers too
  (`expire_keeps_tbl`, by `run_vis`).
- `keep_mono`: a later floor keeps a subset of an earlier floor's files, so expirers racing with an
  older floor never need a file a newer floor deleted.
- `keepPtrs` / `expire_keeps_ptr`: a partition set whose pointer no retained version holds live
  (an item not retired as a whole) can be deleted: no retained read opens it.

Dropped tables (plans/2026-12-05-lstore-gc-and-undrop.md): a table dropped after its `d`-th
operation is restored from the read at `d`, the version before the drop. While the drop is the
latest of its name and younger than `dropped_days` (`protectedDrops`), the table's floor is at most
`d` (`dropFloor`), whatever the branch floor.
- `dropped_keeps` / `restore_after_expire`: expiry keeps every file of that read, so a restore
  reads the same files as before the drop.
- `dropFloor_mono`: when the protection ends, the table's floor moves forward, never back, so
  `keep_mono` applies.
- `protected_one_per_name`: at most one drop of each name is protected, so a name dropped and
  re-created over and over keeps one dropped copy.

Restored tables: a history interleaves the file operations with drops and restores (`Ev`), and a
read sees nothing while the table is dropped (`readV`). A restore whose files are unchanged adds no
file, so when the floor falls between a drop and a restore, a read at the floor and the files added
after it miss the restored files.
- `keepVis`: also reads at each restore after the floor, as the implementation reads wherever a
  table becomes visible after its floor (a create, a clone, or a restore).
- `expire_keeps_vis` / `read_after_expire_vis`: every file a read at a retained version sees is
  kept, dropped or not at the floor.
-/
import WvletFormal.LogCatalog.Roots

namespace Wvlet.LogCatalog.Expiry

open Wvlet.LogCatalog.PartitionSets
open Wvlet.LogCatalog.Roots

variable {α : Type}

/-- The ids of some files. -/
def ids (s : List (FileId × α)) : List FileId := s.map (·.1)

/-- The files kept by expiry with floor `f` and pinned versions `pins`. -/
def keepIds (n : Nat) (ops : List (Op α)) (f : Nat) (pins : List Nat) : List FileId :=
  ids (runS [] n (ops.take f)) ++ ids (added (n + f) (ops.drop f)) ++
    pins.flatMap fun p => ids (runS [] n (ops.take p))

/-- A version a read may still use: at or after the floor, or pinned. -/
def Retained (f : Nat) (pins : List Nat) (N : Nat) : Prop := f ≤ N ∨ N ∈ pins

theorem take_split (ops : List (Op α)) (f N : Nat) (h : f ≤ N) :
    ops.take N = ops.take f ++ (ops.drop f).take (N - f) := by
  conv => lhs; rw [← List.take_append_drop f ops]
  rw [List.take_append]
  have hl : (ops.take f).length = min f ops.length := List.length_take
  by_cases hf : f ≤ ops.length
  · rw [hl, Nat.min_eq_left hf, List.take_take, Nat.min_eq_right h]
  · have hlen : ops.length < f := Nat.lt_of_not_le hf
    rw [List.take_of_length_le (by omega), List.take_of_length_le (by omega),
      List.drop_eq_nil_of_le (by omega)]
    simp

theorem added_prefix (ops : List (Op α)) (m k : Nat) (e : FileId × α)
    (h : e ∈ added m (ops.take k)) : e ∈ added m ops := by
  have := added_append (ops.take k) (ops.drop k) m
  rw [List.take_append_drop] at this
  rw [this]
  exact List.mem_append_left _ h

/-- Every file a read at a retained version sees is kept. -/
theorem expire_keeps (n : Nat) (ops : List (Op α)) (f : Nat) (pins : List Nat) (N : Nat)
    (hr : Retained f pins N) : ∀ e ∈ runS [] n (ops.take N), e.1 ∈ keepIds n ops f pins := by
  intro e he
  rcases hr with hf | hp
  · rw [take_split ops f N hf, runS_append] at he
    rcases runS_sub _ _ _ e he with h | h
    · simp only [keepIds, ids, List.mem_append]
      exact Or.inl (Or.inl (List.mem_map_of_mem h))
    · have hlen : n + (ops.take f).length = n + f ∨ ops.length < f := by
        by_cases hf' : f ≤ ops.length
        · left; rw [List.length_take, Nat.min_eq_left hf']
        · right; omega
      rcases hlen with hl | hl
      · rw [hl] at h
        simp only [keepIds, ids, List.mem_append]
        exact Or.inl (Or.inr (List.mem_map_of_mem (added_prefix _ _ _ e h)))
      · rw [List.drop_eq_nil_of_le (by omega)] at h
        simp [added] at h
  · simp only [keepIds, List.mem_append, List.mem_flatMap]
    exact Or.inr ⟨N, hp, List.mem_map_of_mem he⟩

/-- A read at a retained version over the files expiry leaves equals the read without expiry. -/
theorem read_after_expire (n : Nat) (ops : List (Op α)) (f : Nat) (pins : List Nat) (N : Nat)
    (hr : Retained f pins N) :
    (runS [] n (ops.take N)).filter (fun e => (keepIds n ops f pins).contains e.1) =
      runS [] n (ops.take N) := by
  apply List.filter_eq_self.mpr
  intro e he
  exact List.contains_iff_mem.mpr (expire_keeps n ops f pins N hr e he)

/-- An Iceberg export of version `p` is a pin: expiry keeps every file the read at `p` sees, at any
floor, so the export reads the same files until it is replaced. The implementation records the
read's paths, which stay valid after the log below the floor is truncated. -/
theorem export_keeps (n : Nat) (ops : List (Op α)) (f p : Nat) (pins : List Nat) :
    ∀ e ∈ runS [] n (ops.take p), e.1 ∈ keepIds n ops f (p :: pins) :=
  expire_keeps n ops f (p :: pins) p (Or.inr List.mem_cons_self)

/-- The same with partition-set pointers: the visible files of the pointer bookkeeping are kept. -/
theorem expire_keeps_tbl (ops : List (Op α)) (f : Nat) (pins : List Nat) (N : Nat)
    (hr : Retained f pins N) :
    ∀ e ∈ (runT Tbl.empty 1 (ops.take N)).vis, e.1 ∈ keepIds 1 ops f pins := by
  have hb : Bounded (Tbl.empty : Tbl α) 1 := by simp [Bounded, Tbl.empty]
  rw [run_vis _ _ _ hb]
  exact expire_keeps 1 ops f pins N hr

/-- A later floor keeps a subset of what an earlier floor keeps. -/
theorem keep_mono (n : Nat) (ops : List (Op α)) (f1 f2 : Nat) (pins : List Nat) (h : f1 ≤ f2) :
    ∀ i ∈ keepIds n ops f2 pins, i ∈ keepIds n ops f1 pins := by
  intro i hi
  simp only [keepIds, List.mem_append, List.mem_flatMap] at hi
  rcases hi with (hi | hi) | ⟨p, hp, hi⟩
  · obtain ⟨e, he, rfl⟩ := List.mem_map.mp hi
    exact expire_keeps n ops f1 pins f2 (Or.inl h) e he
  · obtain ⟨e, he, rfl⟩ := List.mem_map.mp hi
    by_cases hf : f2 ≤ ops.length
    · have hd : ops.drop f1 = (ops.drop f1).take (f2 - f1) ++ ops.drop f2 := by
        have := List.take_append_drop (f2 - f1) (ops.drop f1)
        rw [List.drop_drop, Nat.add_sub_cancel' h] at this
        exact this.symm
      have hlen : ((ops.drop f1).take (f2 - f1)).length = f2 - f1 := by
        rw [List.length_take, List.length_drop]; omega
      have hmem : e ∈ added (n + f1) (ops.drop f1) := by
        rw [hd, added_append, hlen, List.mem_append]
        right
        have : n + f1 + (f2 - f1) = n + f2 := by omega
        rw [this]
        exact he
      simp only [keepIds, ids, List.mem_append]
      exact Or.inl (Or.inr (List.mem_map_of_mem hmem))
    · rw [List.drop_eq_nil_of_le (by omega)] at he
      simp [added] at he
  · simp only [keepIds, List.mem_append, List.mem_flatMap]
    exact Or.inr ⟨p, hp, hi⟩

/-! ### Partition sets -/

/-- The pointers of the table's items. -/
def ptrsOf (t : Tbl α) : List Nat := t.items.flatMap ptrOps

/-- A pointer a read opens: an item of the table not retired as a whole. -/
def Live (t : Tbl α) (o : Nat) : Prop := o ∈ ptrsOf t ∧ o ∉ t.ptomb

/-- The attach operations among `ops`, operation `m` first. -/
def attaches : Nat → List (Op α) → List Nat
  | _, [] => []
  | m, .attach _ :: ops => m :: attaches (m + 1) ops
  | m, _ :: ops => attaches (m + 1) ops

theorem attaches_prefix (ops : List (Op α)) :
    ∀ (m k : Nat), ∀ o ∈ attaches m (ops.take k), o ∈ attaches m ops := by
  induction ops with
  | nil => intro m k o h; simp [attaches] at h
  | cons op ops ih =>
    intro m k o h
    cases k with
    | zero => simp [attaches] at h
    | succ k =>
      simp only [List.take_succ_cons] at h
      cases op with
      | attach fs =>
        simp only [attaches, List.mem_cons] at h ⊢
        rcases h with h | h
        · exact Or.inl h
        · exact Or.inr (ih _ _ _ h)
      | add fs => exact ih _ _ _ h
      | retire i => exact ih _ _ _ h
      | retireAll => exact ih _ _ _ h
      | clone => exact ih _ _ _ h

theorem ptrOps_inherit (it : Item α) : ptrOps it.inherit = ptrOps it := by cases it <;> rfl

theorem step_ptrs (t : Tbl α) (m : Nat) (op : Op α) :
    ∀ o ∈ ptrsOf (t.step m op), o ∈ ptrsOf t ∨ o ∈ attaches m [op] := by
  intro o h
  cases op with
  | add fs =>
    simp only [ptrsOf, Tbl.step, List.flatMap_append, List.mem_append] at h
    rcases h with h | h
    · exact Or.inl h
    · exfalso
      obtain ⟨it, hit, ho⟩ := List.mem_flatMap.mp h
      obtain ⟨e, _, rfl⟩ := List.mem_map.mp hit
      simp [ptrOps] at ho
  | attach fs =>
    simp only [ptrsOf, Tbl.step, List.flatMap_append, List.mem_append] at h
    rcases h with h | h
    · exact Or.inl h
    · simp [ptrOps] at h; subst h; simp [attaches]
  | retire i => exact Or.inl h
  | retireAll =>
    left
    simp only [ptrsOf, Tbl.step, List.mem_flatMap, List.mem_filter] at h ⊢
    obtain ⟨it, ⟨hit, _⟩, ho⟩ := h
    exact ⟨it, hit, ho⟩
  | clone =>
    left
    simp only [ptrsOf, Tbl.step, List.flatMap_map, List.mem_flatMap] at h ⊢
    obtain ⟨it, hit, ho⟩ := h
    exact ⟨it, hit, by rw [ptrOps_inherit] at ho; exact ho⟩

theorem step_ptomb (t : Tbl α) (m : Nat) (op : Op α) : ∀ o ∈ t.ptomb, o ∈ (t.step m op).ptomb := by
  intro o h
  cases op <;> simp [Tbl.step, h]

theorem run_ptomb (ops : List (Op α)) :
    ∀ (t : Tbl α) (m : Nat), ∀ o ∈ t.ptomb, o ∈ (runT t m ops).ptomb := by
  induction ops with
  | nil => intro t m o h; exact h
  | cons op ops ih =>
    intro t m o h
    simp only [runT]
    apply ih
    split
    · exact step_ptomb t m op o h
    · exact h

/-- A pointer live after the operations was live before them, or one of them attached it. -/
theorem run_live (ops : List (Op α)) :
    ∀ (t : Tbl α) (m : Nat) (o : Nat), Live (runT t m ops) o → Live t o ∨ o ∈ attaches m ops := by
  induction ops with
  | nil => intro t m o h; exact Or.inl h
  | cons op ops ih =>
    intro t m o h
    simp only [runT] at h
    rcases ih _ _ o h with h' | h'
    · split at h'
      · rcases step_ptrs t m op o h'.1 with hp | hp
        · left
          exact ⟨hp, fun hn => h'.2 (step_ptomb t m op o hn)⟩
        · right
          cases op <;> simp_all [attaches]
      · exact Or.inl h'
    · right
      cases op <;> simp only [attaches, List.mem_cons] <;> first | exact Or.inr h' | exact h'

theorem runT_append (a b : List (Op α)) :
    ∀ (t : Tbl α) (n : Nat), runT t n (a ++ b) = runT (runT t n a) (n + a.length) b := by
  induction a with
  | nil => intro t n; simp [runT]
  | cons op a ih =>
    intro t n
    simp only [List.cons_append, runT, ih, List.length_cons]
    congr 1
    omega

/-- The partition sets kept by expiry with floor `f` and pinned versions `pins`. -/
def keepPtrs (ops : List (Op α)) (f : Nat) (pins : List Nat) : List Nat :=
  (ptrsOf (runT Tbl.empty 1 (ops.take f))).filter
      (fun o => !(runT Tbl.empty 1 (ops.take f)).ptomb.contains o) ++
    attaches (1 + f) (ops.drop f) ++
    pins.flatMap fun p => ptrsOf (runT Tbl.empty 1 (ops.take p))

/-- A read at a retained version opens only kept partition sets. -/
theorem expire_keeps_ptr (ops : List (Op α)) (f : Nat) (pins : List Nat) (N : Nat)
    (hr : Retained f pins N) (o : Nat) (hl : Live (runT Tbl.empty 1 (ops.take N)) o) :
    o ∈ keepPtrs ops f pins := by
  rcases hr with hf | hp
  · rw [take_split ops f N hf, runT_append] at hl
    rcases run_live _ _ _ o hl with h | h
    · simp only [keepPtrs, List.mem_append, List.mem_filter]
      refine Or.inl (Or.inl ⟨h.1, ?_⟩)
      simpa using h.2
    · by_cases hf' : f ≤ ops.length
      · rw [List.length_take, Nat.min_eq_left hf'] at h
        simp only [keepPtrs, List.mem_append]
        exact Or.inl (Or.inr (attaches_prefix _ _ _ o h))
      · rw [List.drop_eq_nil_of_le (by omega)] at h
        simp [attaches] at h
  · simp only [keepPtrs, List.mem_append, List.mem_flatMap]
    exact Or.inr ⟨N, hp, hl.1⟩

/-! ### Dropped tables -/

/-- The floor of a table dropped after operation `d`: the branch floor `f`, at most `d` while the
drop is protected. -/
def dropFloor (f d : Nat) (protect : Bool) : Nat := if protect then min f d else f

theorem dropFloor_retained (f d : Nat) (pins : List Nat) : Retained (dropFloor f d true) pins d :=
  Or.inl (Nat.min_le_right f d)

/-- A protected dropped table keeps every file a read before its drop sees. -/
theorem dropped_keeps (n : Nat) (ops : List (Op α)) (f d : Nat) (pins : List Nat) :
    ∀ e ∈ runS [] n (ops.take d), e.1 ∈ keepIds n ops (dropFloor f d true) pins :=
  expire_keeps n ops _ pins d (dropFloor_retained f d pins)

/-- A restore re-adds the files of the read before the drop; every one survives expiry. -/
theorem restore_after_expire (n : Nat) (ops : List (Op α)) (f d : Nat) (pins : List Nat) :
    (runS [] n (ops.take d)).filter
        (fun e => (keepIds n ops (dropFloor f d true) pins).contains e.1) =
      runS [] n (ops.take d) :=
  read_after_expire n ops _ pins d (dropFloor_retained f d pins)

/-- A later branch floor never moves a dropped table's floor back, also when the protection ends. -/
theorem dropFloor_mono (f1 f2 d : Nat) (p q : Bool) (h : f1 ≤ f2) (hpq : q = true → p = true) :
    dropFloor f1 d p ≤ dropFloor f2 d q := by
  cases p <;> cases q <;> simp_all [dropFloor] <;> omega

/--
A drop: the table's name (in L-Store, its schema id and its name ignoring case, which tables and
workspaces share, so a workspace's drop is a `Drop` too), its id, the version that dropped it, and
the drop's time.
-/
structure Drop where
  name : String
  table : Nat
  seq : Nat
  time : Nat

/-- Whether drop `y` comes no later than `x`: by version, then by table id within a version. -/
def Drop.le (y x : Drop) : Bool := y.seq < x.seq || (y.seq == x.seq && y.table ≤ x.table)

/-- The drops protected at time `now` with window `w`: the latest drop of each name, while recent. -/
def protectedDrops (drops : List Drop) (now w : Nat) : List Drop :=
  drops.filter fun x => decide (now < x.time + w) && drops.all fun y => y.name != x.name || y.le x

/-- At most one drop of each name is protected. -/
theorem protected_one_per_name (drops : List Drop) (now w : Nat) (x y : Drop)
    (hx : x ∈ protectedDrops drops now w) (hy : y ∈ protectedDrops drops now w)
    (hn : x.name = y.name) : x.seq = y.seq ∧ x.table = y.table := by
  simp only [protectedDrops, List.mem_filter, Bool.and_eq_true, List.all_eq_true] at hx hy
  have hyx := hx.2.2 y hy.1
  have hxy := hy.2.2 x hx.1
  simp [Drop.le, hn] at hyx hxy
  omega

/-! ### Restored tables -/

/-- A step of one table's history: a file operation, the table's drop, or its restore. -/
inductive Ev (α : Type) where
  | op (o : Op α)
  | drop
  | restore

/-- The file operations of a history; a drop or a restore changes no file. -/
def opsOf : List (Ev α) → List (Op α)
  | [] => []
  | .op o :: es => o :: opsOf es
  | _ :: es => opsOf es

/-- Whether the table is visible after a history, `b` before it. -/
def shown : Bool → List (Ev α) → Bool
  | b, [] => b
  | _, .drop :: es => shown false es
  | _, .restore :: es => shown true es
  | b, .op _ :: es => shown b es

/-- What a read of the table at version `N` sees: nothing while it is dropped. -/
def readV (n : Nat) (hs : List (Ev α)) (N : Nat) : List (FileId × α) :=
  if shown true (hs.take N) then runS [] n (opsOf (hs.take N)) else []

/-- The versions whose step restores the table. -/
def restores (hs : List (Ev α)) : List Nat :=
  (List.range hs.length).filterMap fun i =>
    match hs[i]? with
    | some Ev.restore => some (i + 1)
    | _ => none

/-- The files expiry keeps for a history: a read at the floor (nothing when the table is dropped
there), every file added after it, and a read at each restore after the floor and at each pin. -/
def keepVis (n : Nat) (hs : List (Ev α)) (f : Nat) (pins : List Nat) : List FileId :=
  ids (readV n hs f) ++ ids (added (n + (opsOf (hs.take f)).length) (opsOf (hs.drop f))) ++
    ((restores hs).filter (f < ·) ++ pins).flatMap fun p => ids (readV n hs p)

theorem opsOf_append (a b : List (Ev α)) : opsOf (a ++ b) = opsOf a ++ opsOf b := by
  induction a with
  | nil => rfl
  | cons ev a ih => cases ev <;> simp [opsOf, ih]

theorem shown_append (a c : List (Ev α)) :
    ∀ (b : Bool), shown b (a ++ c) = shown (shown b a) c := by
  induction a with
  | nil => intro b; rfl
  | cons ev a ih => intro b; cases ev <;> simp [shown, ih]

/-- A file added after version `M ≥ f` is added after `f`. -/
theorem added_later (n : Nat) (hs : List (Ev α)) (f M : Nat) (h : f ≤ M) :
    ∀ e ∈ added (n + (opsOf (hs.take M)).length) (opsOf (hs.drop M)),
      e ∈ added (n + (opsOf (hs.take f)).length) (opsOf (hs.drop f)) := by
  intro e he
  have hd : hs.drop f = (hs.drop f).take (M - f) ++ hs.drop M := by
    conv => lhs; rw [← List.take_append_drop (M - f) (hs.drop f)]
    rw [List.drop_drop, Nat.add_sub_cancel' h]
  have ht : hs.take M = hs.take f ++ (hs.drop f).take (M - f) := by
    rw [← List.take_add, Nat.add_sub_cancel' h]
  rw [hd, opsOf_append, added_append, List.mem_append]
  right
  rw [ht, opsOf_append, List.length_append, ← Nat.add_assoc] at he
  exact he

/-- Every file a read at a retained version sees is kept, also when the table was dropped at the
floor and restored after it. -/
theorem expire_keeps_vis (n : Nat) (hs : List (Ev α)) (f : Nat) (pins : List Nat) (N : Nat)
    (hr : Retained f pins N) : ∀ e ∈ readV n hs N, e.1 ∈ keepVis n hs f pins := by
  rcases hr with hf | hp
  · obtain ⟨k, rfl⟩ : ∃ k, N = f + k := ⟨N - f, by omega⟩
    have hfN : f ≤ f + k := Nat.le_add_right f k
    clear hf
    induction k with
    | zero =>
      intro e he
      simp only [keepVis, ids, List.mem_append]
      exact Or.inl (Or.inl (List.mem_map_of_mem he))
    | succ k ih =>
      have ih := ih (Nat.le_add_right f k)
      rw [← Nat.add_assoc]
      generalize hNdef : f + k = N at ih hfN ⊢
      have hfN : f ≤ N := by omega
      intro e he
      rw [readV, List.take_add_one] at he
      rcases hget : hs[N]? with _ | ev
      · rw [hget] at he
        simp only [Option.toList, List.append_nil] at he
        exact ih e he
      · rw [hget] at he
        cases ev with
        | op o =>
          simp only [Option.toList, shown_append, opsOf_append, shown, opsOf] at he
          split at he
          · rename_i hs1
            rw [runS_append] at he
            rcases runS_sub _ _ _ e he with h | h
            · exact ih e (by simp only [readV, hs1, ite_true]; exact h)
            · have hm : e ∈ added (n + (opsOf (hs.take N)).length) (opsOf (hs.drop N)) := by
                obtain ⟨hlt, hv⟩ := List.getElem?_eq_some_iff.mp hget
                rw [List.drop_eq_getElem_cons hlt, hv, opsOf]
                cases o <;> simp_all [added]
              simp only [keepVis, ids, List.mem_append]
              exact Or.inl (Or.inr (List.mem_map_of_mem (added_later n hs f N hfN e hm)))
          · simp at he
        | drop =>
          simp [Option.toList, shown_append, shown] at he
        | restore =>
          have hN : N + 1 ∈ restores hs := by
            have hlt : N < hs.length := by
              rcases List.getElem?_eq_some_iff.mp hget with ⟨hl, _⟩
              exact hl
            simp only [restores, List.mem_filterMap, List.mem_range]
            exact ⟨N, hlt, by simp [hget]⟩
          simp only [keepVis, List.mem_append, List.mem_flatMap, List.mem_filter]
          refine Or.inr ⟨N + 1, Or.inl ⟨hN, by simp; omega⟩, ?_⟩
          rw [readV, List.take_add_one, hget]
          exact List.mem_map_of_mem he
  · intro e he
    simp only [keepVis, List.mem_append, List.mem_flatMap]
    exact Or.inr ⟨N, Or.inr hp, List.mem_map_of_mem he⟩

/-- A read at a retained version over the files expiry leaves equals the read without expiry. -/
theorem read_after_expire_vis (n : Nat) (hs : List (Ev α)) (f : Nat) (pins : List Nat) (N : Nat)
    (hr : Retained f pins N) :
    (readV n hs N).filter (fun e => (keepVis n hs f pins).contains e.1) = readV n hs N := by
  apply List.filter_eq_self.mpr
  intro e he
  exact List.contains_iff_mem.mpr (expire_keeps_vis n hs f pins N hr e he)

end Wvlet.LogCatalog.Expiry
