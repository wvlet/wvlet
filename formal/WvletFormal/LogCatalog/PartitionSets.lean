/-
Licensed under the Apache License, Version 2.0.

Partition sets of the L-Store catalog (plans/2026-12-04-lstore-partition-sets.md): a table's data files
are either inline rows of `AddFiles`, or rows of a Parquet partition set that one `AttachPartitionSet`
pointer names. A pointer carries statistics merged over its files, and file `n` of pointer `o` has
the id `(o, n)`, as file `n` of an `AddFiles` operation `o` does.

Statistics:
- `merged`: the pointer's statistics of a column: the least min, the greatest max, and the sum of
  nulls, unknown when a file's is unknown.
- `pointer_honest`: when the files' statistics are honest, so are the pointer's for all their rows.
- `pointer_prune_sound`: a pointer holding a file with a row in a predicate is never skipped.
- `delete_after_attach`: a delete committed after an attach whose pointer fails `mayMatch` (what
  `NoMatchingFileSince` checks without reading the partition set) equals attaching first.

Visibility (`Tbl`): a table keeps items, inline files or pointers, own or inherited from a clone's
parent, plus removal rows (`tomb`, a file id) and retired inherited pointers (`ptomb`). Retiring a
file adds a removal row; retiring all drops the own items and retires each inherited one, a pointer
as a whole; a clone inherits the items and removals.
- `run_vis`: after any sequence of operations, the visible files equal the plain semantics on the
  list of files (`runS`), where an attach is an append of its files.
- `attach_as_add`: so the same operations with every attach made an inline add give the same
  visible files and accept the same operations.
-/
import WvletFormal.LogCatalog.Pruning

namespace Wvlet.LogCatalog.PartitionSets

open Wvlet.LogCatalog.Pruning

/-! ### Merged statistics of a pointer -/

def statOf (f : File) (c : Nat) : Option Stat := f.stats.find? (·.col == c)

def lo2 : Option Int → Option Int → Option Int
  | some a, some b => some (min a b)
  | _, _ => none

def hi2 : Option Int → Option Int → Option Int
  | some a, some b => some (max a b)
  | _, _ => none

/-- The pointer's statistics of column `c` over `fs`; none when a file has none, or no files. -/
def merged (c : Nat) : List File → Option Stat
  | [] => none
  | [f] => (statOf f c).map fun s => { s with col := c }
  | f :: g :: gs =>
    match statOf f c, merged c (g :: gs) with
    | some s, some m =>
      some { col := c, min := lo2 s.min m.min, max := hi2 s.max m.max, nulls := s.nulls + m.nulls }
    | _, _ => none

/-- The pointer as one file: every row of its files, and the merged statistics of `cols`. -/
def pointerFile (cols : List Nat) (fs : List File) : File :=
  { rows := rowsOf fs, stats := cols.filterMap (merged · fs) }

def nullsIn (rows : List Row) (c : Nat) : Nat := rows.countP (fun row => value row c == none)

/-- What `Honest` asks of one statistic over some rows. -/
def Bounds (rows : List Row) (s : Stat) : Prop :=
  (∀ row ∈ rows, ∀ x, value row s.col = some x → s.min.all (· ≤ x) ∧ s.max.all (x ≤ ·)) ∧
    s.nulls ≤ nullsIn rows s.col

theorem statOf_bounds (f : File) (c : Nat) (s : Stat) (hf : Honest f) (h : statOf f c = some s) :
    s.col = c ∧ Bounds f.rows s := by
  have hmem := List.mem_of_find?_eq_some h
  have hcol : s.col = c := by simpa using List.find?_some h
  exact ⟨hcol, hf s hmem⟩

theorem lo2_le {a m : Option Int} {x : Int} (ha : a.all (· ≤ x)) :
    (lo2 a m).all (· ≤ x) := by
  cases a <;> cases m <;> simp_all [lo2, Option.all] <;> omega

theorem lo2_le' {a m : Option Int} {x : Int} (hm : m.all (· ≤ x)) :
    (lo2 a m).all (· ≤ x) := by
  cases a <;> cases m <;> simp_all [lo2, Option.all] <;> omega

theorem hi2_ge {a m : Option Int} {x : Int} (ha : a.all (x ≤ ·)) :
    (hi2 a m).all (x ≤ ·) := by
  cases a <;> cases m <;> simp_all [hi2, Option.all] <;> omega

theorem hi2_ge' {a m : Option Int} {x : Int} (hm : m.all (x ≤ ·)) :
    (hi2 a m).all (x ≤ ·) := by
  cases a <;> cases m <;> simp_all [hi2, Option.all] <;> omega

theorem merged_bounds (c : Nat) :
    ∀ (fs : List File) (m : Stat), (∀ f ∈ fs, Honest f) → merged c fs = some m →
      m.col = c ∧ Bounds (rowsOf fs) m
  | [], m, _, h => by simp [merged] at h
  | [f], m, hh, h => by
    have hf : Honest f := hh f (by simp)
    cases hs : statOf f c with
    | none => simp [merged, hs] at h
    | some s =>
      obtain ⟨hcol, hb, hn⟩ := statOf_bounds f c s hf hs
      simp only [merged, hs, Option.map_some, Option.some.injEq] at h
      subst h
      refine ⟨rfl, ?_, ?_⟩
      · intro row hr x hv
        simp only [rowsOf, List.flatMap_cons, List.flatMap_nil, List.append_nil] at hr
        exact hb row hr x (by simpa [hcol] using hv)
      · simpa [nullsIn, rowsOf, hcol] using hn
  | f :: g :: gs, m, hh, h => by
    have hf : Honest f := hh f (by simp)
    cases hs : statOf f c with
    | none => simp [merged, hs] at h
    | some s =>
      obtain ⟨hcol, hb, hn⟩ := statOf_bounds f c s hf hs
      cases hm : merged c (g :: gs) with
      | none => simp [merged, hs, hm] at h
      | some m' =>
        simp only [merged, hs, hm, Option.some.injEq] at h
        subst h
        have ih := merged_bounds c (g :: gs) m' (fun f hf => hh f (by simp [hf])) hm
        obtain ⟨hcol', hb', hn'⟩ := ih
        refine ⟨rfl, ?_, ?_⟩
        · intro row hr x hv
          simp only [rowsOf, List.flatMap_cons, List.mem_append] at hr
          rcases hr with hr | hr
          · obtain ⟨h1, h2⟩ := hb row hr x (by simpa [hcol] using hv)
            exact ⟨lo2_le h1, hi2_ge h2⟩
          · obtain ⟨h1, h2⟩ := hb' row (by simpa [rowsOf] using hr) x (by simpa [hcol'] using hv)
            exact ⟨lo2_le' h1, hi2_ge' h2⟩
        · simp only [nullsIn, rowsOf, List.flatMap_cons, List.countP_append] at hn hn' ⊢
          rw [hcol] at hn
          rw [hcol'] at hn'
          omega

theorem pointer_honest (cols : List Nat) (fs : List File) (hh : ∀ f ∈ fs, Honest f) :
    Honest (pointerFile cols fs) := by
  intro s hs
  simp only [pointerFile, List.mem_filterMap] at hs
  obtain ⟨c, _, hm⟩ := hs
  obtain ⟨_, hb, hn⟩ := merged_bounds c fs s hh hm
  exact ⟨hb, hn⟩

theorem pointer_prune_sound (cols : List Nat) (fs : List File) (p : List Range) (f : File)
    (row : Row) (hh : ∀ f ∈ fs, Honest f) (hf : f ∈ fs) (hr : row ∈ f.rows)
    (hm : rowMatches row p = true) : mayMatch (pointerFile cols fs) p = true :=
  mayMatch_sound _ p row (pointer_honest cols fs hh)
    (by simp only [pointerFile, rowsOf, List.mem_flatMap]; exact ⟨f, hf, hr⟩) hm

theorem delete_after_attach (cols : List Nat) (p : List Range) (base fs : List File)
    (hh : ∀ f ∈ fs, Honest f) (hc : mayMatch (pointerFile cols fs) p = false) :
    deleteRows p base ++ rowsOf fs = deleteRows p (base ++ fs) := by
  have h := delete_after_append p base [pointerFile cols fs]
    (by simp only [List.mem_singleton]; intro f hf; subst hf; exact pointer_honest cols fs hh)
    (by simp [noMatchingFile, hc])
  have e1 : rowsOf [pointerFile cols fs] = rowsOf fs := by simp [rowsOf, pointerFile]
  have e2 : deleteRows p (base ++ [pointerFile cols fs]) = deleteRows p (base ++ fs) := by
    simp only [deleteRows, rowsOf, List.flatMap_append] at e1 ⊢
    rw [show List.flatMap (·.rows) [pointerFile cols fs] = List.flatMap (·.rows) fs from e1]
  rw [e1, e2] at h
  exact h

/-! ### Visibility of inline and pointer files -/

/-- A file id: file `n` of operation `o`, an `AddFiles` or an `AttachPartitionSet`. -/
abbrev FileId := Nat × Nat

variable {α : Type}

def enumFrom (o : Nat) : Nat → List α → List (FileId × α)
  | _, [] => []
  | n, a :: as => ((o, n), a) :: enumFrom o (n + 1) as

theorem enumFrom_op (o n : Nat) (as : List α) : ∀ e ∈ enumFrom o n as, e.1.1 = o := by
  induction as generalizing n with
  | nil => simp [enumFrom]
  | cons a as ih =>
    intro e he
    simp only [enumFrom, List.mem_cons] at he
    rcases he with he | he
    · subst he; rfl
    · exact ih (n + 1) e he

/-- An inline file, or a pointer to a partition set; `inh` marks one a clone inherited. -/
inductive Item (α : Type) where
  | inl (id : FileId) (f : α) (inh : Bool)
  | ptr (o : Nat) (fs : List α) (inh : Bool)

def Item.inh : Item α → Bool
  | .inl _ _ h => h
  | .ptr _ _ h => h

def Item.op : Item α → Nat
  | .inl i _ _ => i.1
  | .ptr o _ _ => o

def Item.inherit : Item α → Item α
  | .inl i f _ => .inl i f true
  | .ptr o fs _ => .ptr o fs true

def Item.expand : Item α → List (FileId × α)
  | .inl i f _ => [(i, f)]
  | .ptr o fs _ => enumFrom o 0 fs

theorem Item.expand_op (it : Item α) : ∀ e ∈ it.expand, e.1.1 = it.op := by
  cases it with
  | inl i f h => simp [Item.expand, Item.op]
  | ptr o fs h => exact enumFrom_op o 0 fs

theorem Item.op_inherit (it : Item α) : it.inherit.op = it.op := by
  cases it <;> rfl

theorem Item.expand_inherit (it : Item α) : it.inherit.expand = it.expand := by
  cases it <;> rfl

/-- A table: its items, removal rows, and inherited pointers retired as a whole. -/
structure Tbl (α : Type) where
  items : List (Item α)
  tomb : List FileId
  ptomb : List Nat

def Tbl.keep (t : Tbl α) (e : FileId × α) : Bool :=
  !(t.tomb.contains e.1) && !(t.ptomb.contains e.1.1)

/-- The visible files: every item's files, minus removals and retired pointers. -/
def Tbl.vis (t : Tbl α) : List (FileId × α) := (t.items.flatMap Item.expand).filter t.keep

def Tbl.empty : Tbl α := ⟨[], [], []⟩

def inlineIds : Item α → List FileId
  | .inl i _ _ => [i]
  | .ptr _ _ _ => []

def ptrOps : Item α → List Nat
  | .inl _ _ _ => []
  | .ptr o _ _ => [o]

/-- An operation; operation k of a run has the id k. -/
inductive Op (α : Type) where
  | add (fs : List α)
  | attach (fs : List α)
  | retire (i : FileId)
  | retireAll
  | clone

def Tbl.step (t : Tbl α) (n : Nat) : Op α → Tbl α
  | .add fs => { t with items := t.items ++ (enumFrom n 0 fs).map fun e => .inl e.1 e.2 false }
  | .attach fs => { t with items := t.items ++ [.ptr n fs false] }
  | .retire i => { t with tomb := i :: t.tomb }
  | .retireAll =>
    let inh := t.items.filter (·.inh)
    { items := inh, tomb := t.tomb ++ inh.flatMap inlineIds, ptomb := t.ptomb ++ inh.flatMap ptrOps }
  | .clone => { t with items := t.items.map Item.inherit }

/-- Retire needs a visible file; the other operations always apply. -/
def Op.valid (s : List (FileId × α)) : Op α → Bool
  | .retire i => (s.map (·.1)).contains i
  | _ => true

/-- The plain semantics on the list of visible files. -/
def stepS (s : List (FileId × α)) (n : Nat) : Op α → List (FileId × α)
  | .add fs => s ++ enumFrom n 0 fs
  | .attach fs => s ++ enumFrom n 0 fs
  | .retire i => s.filter (·.1 != i)
  | .retireAll => []
  | .clone => s

def runS : List (FileId × α) → Nat → List (Op α) → List (FileId × α)
  | s, _, [] => s
  | s, n, op :: ops => runS (if op.valid s then stepS s n op else s) (n + 1) ops

def runT : Tbl α → Nat → List (Op α) → Tbl α
  | t, _, [] => t
  | t, n, op :: ops => runT (if op.valid t.vis then t.step n op else t) (n + 1) ops

/-- Every id the table holds is of an operation before `n`. -/
def Bounded (t : Tbl α) (n : Nat) : Prop :=
  (∀ it ∈ t.items, it.op < n) ∧ (∀ i ∈ t.tomb, i.1 < n) ∧ (∀ o ∈ t.ptomb, o < n)

theorem keep_fresh (t : Tbl α) (n : Nat) (hb : Bounded t n) (e : FileId × α) (he : e.1.1 = n) :
    t.keep e = true := by
  obtain ⟨_, ht, hp⟩ := hb
  have h1 : t.tomb.contains e.1 = false := by
    cases h : t.tomb.contains e.1 with
    | false => rfl
    | true =>
      have := ht e.1 (List.contains_iff_mem.mp h)
      omega
  have h2 : t.ptomb.contains e.1.1 = false := by
    cases h : t.ptomb.contains e.1.1 with
    | false => rfl
    | true =>
      have := hp e.1.1 (List.contains_iff_mem.mp h)
      omega
  simp only [Tbl.keep, h1, h2, Bool.not_false, Bool.and_self]

theorem flatMap_inl (l : List (FileId × α)) :
    (l.map fun e => (Item.inl e.1 e.2 false : Item α)).flatMap Item.expand = l := by
  induction l with
  | nil => rfl
  | cons e l ih => simp [Item.expand, ih]

theorem step_vis (t : Tbl α) (n : Nat) (op : Op α) (hb : Bounded t n) :
    (t.step n op).vis = stepS t.vis n op := by
  cases op with
  | add fs =>
    simp only [Tbl.step, Tbl.vis, stepS, List.flatMap_append, List.filter_append, flatMap_inl]
    congr 1
    apply List.filter_eq_self.mpr
    intro e he
    exact keep_fresh t n hb e (enumFrom_op n 0 fs e he)
  | attach fs =>
    simp only [Tbl.step, Tbl.vis, stepS, List.flatMap_append, List.filter_append,
      List.flatMap_cons, List.flatMap_nil, List.append_nil, Item.expand]
    congr 1
    apply List.filter_eq_self.mpr
    intro e he
    exact keep_fresh t n hb e (enumFrom_op n 0 fs e he)
  | retire i =>
    simp only [Tbl.step, Tbl.vis, stepS, List.filter_filter]
    apply List.filter_congr
    intro e _
    simp only [Tbl.keep, List.contains_cons]
    cases h1 : e.1 == i <;> cases h2 : t.tomb.contains e.1 <;>
      cases h3 : t.ptomb.contains e.1.1 <;> simp_all [bne]
  | retireAll =>
    simp only [Tbl.step, Tbl.vis, stepS]
    apply List.filter_eq_nil_iff.mpr
    intro e he
    simp only [List.mem_flatMap, List.mem_filter] at he
    obtain ⟨it, ⟨hit, hinh⟩, he⟩ := he
    have hin : it ∈ t.items.filter (·.inh) := List.mem_filter.mpr ⟨hit, hinh⟩
    cases it with
    | inl i f h =>
      simp only [Item.expand, List.mem_singleton] at he
      subst he
      have hc : (t.tomb ++ (t.items.filter (·.inh)).flatMap inlineIds).contains i = true :=
        List.contains_iff_mem.mpr
          (List.mem_append_right _ (List.mem_flatMap.mpr ⟨_, hin, by simp [inlineIds]⟩))
      simp only [Tbl.keep]
      rw [hc]
      simp
    | ptr o fs h =>
      have hop := enumFrom_op o 0 fs e he
      have hc : (t.ptomb ++ (t.items.filter (·.inh)).flatMap ptrOps).contains e.1.1 = true :=
        List.contains_iff_mem.mpr
          (List.mem_append_right _ (List.mem_flatMap.mpr ⟨_, hin, by simp [ptrOps, hop]⟩))
      simp only [Tbl.keep]
      rw [hc]
      simp
  | clone =>
    simp only [Tbl.step, Tbl.vis, stepS]
    congr 1
    induction t.items with
    | nil => rfl
    | cons it its ih => simp [Item.expand_inherit, ih]

theorem vis_op_lt (t : Tbl α) (n : Nat) (hb : Bounded t n) : ∀ e ∈ t.vis, e.1.1 < n := by
  intro e he
  simp only [Tbl.vis, List.mem_filter, List.mem_flatMap] at he
  obtain ⟨⟨it, hit, he⟩, _⟩ := he
  rw [Item.expand_op it e he]
  exact hb.1 it hit

theorem step_bounded (t : Tbl α) (n : Nat) (op : Op α) (hb : Bounded t n)
    (hv : op.valid t.vis = true) : Bounded (t.step n op) (n + 1) := by
  obtain ⟨hi, ht, hp⟩ := hb
  cases op with
  | add fs =>
    refine ⟨?_, fun i h => Nat.lt_succ_of_lt (ht i h), fun o h => Nat.lt_succ_of_lt (hp o h)⟩
    intro it hit
    simp only [Tbl.step, List.mem_append, List.mem_map] at hit
    rcases hit with hit | ⟨e, he, rfl⟩
    · exact Nat.lt_succ_of_lt (hi it hit)
    · simp [Item.op, enumFrom_op n 0 fs e he]
  | attach fs =>
    refine ⟨?_, fun i h => Nat.lt_succ_of_lt (ht i h), fun o h => Nat.lt_succ_of_lt (hp o h)⟩
    intro it hit
    simp only [Tbl.step, List.mem_append, List.mem_singleton] at hit
    rcases hit with hit | rfl
    · exact Nat.lt_succ_of_lt (hi it hit)
    · simp [Item.op]
  | retire i =>
    refine ⟨fun it h => Nat.lt_succ_of_lt (hi it h), ?_, fun o h => Nat.lt_succ_of_lt (hp o h)⟩
    intro j hj
    simp only [Tbl.step, List.mem_cons] at hj
    rcases hj with rfl | hj
    · simp only [Op.valid, List.contains_iff_mem, List.mem_map] at hv
      obtain ⟨e, he, rfl⟩ := hv
      exact Nat.lt_succ_of_lt (vis_op_lt t n ⟨hi, ht, hp⟩ e he)
    · exact Nat.lt_succ_of_lt (ht j hj)
  | retireAll =>
    refine ⟨?_, ?_, ?_⟩
    · intro it hit
      simp only [Tbl.step, List.mem_filter] at hit
      exact Nat.lt_succ_of_lt (hi it hit.1)
    · intro j hj
      simp only [Tbl.step, List.mem_append, List.mem_flatMap, List.mem_filter] at hj
      rcases hj with hj | ⟨it, ⟨hit, _⟩, hj⟩
      · exact Nat.lt_succ_of_lt (ht j hj)
      · cases it with
        | inl i f h =>
          simp only [inlineIds, List.mem_singleton] at hj
          subst hj
          exact Nat.lt_succ_of_lt (hi _ hit)
        | ptr o fs h => simp [inlineIds] at hj
    · intro o ho
      simp only [Tbl.step, List.mem_append, List.mem_flatMap, List.mem_filter] at ho
      rcases ho with ho | ⟨it, ⟨hit, _⟩, ho⟩
      · exact Nat.lt_succ_of_lt (hp o ho)
      · cases it with
        | inl i f h => simp [ptrOps] at ho
        | ptr o' fs h =>
          simp only [ptrOps, List.mem_singleton] at ho
          subst ho
          exact Nat.lt_succ_of_lt (hi _ hit)
  | clone =>
    refine ⟨?_, fun i h => Nat.lt_succ_of_lt (ht i h), fun o h => Nat.lt_succ_of_lt (hp o h)⟩
    intro it hit
    simp only [Tbl.step, List.mem_map] at hit
    obtain ⟨it', hit', rfl⟩ := hit
    rw [Item.op_inherit]
    exact Nat.lt_succ_of_lt (hi _ hit')

theorem bounded_succ (t : Tbl α) (n : Nat) (hb : Bounded t n) : Bounded t (n + 1) :=
  ⟨fun it h => Nat.lt_succ_of_lt (hb.1 it h), fun i h => Nat.lt_succ_of_lt (hb.2.1 i h),
    fun o h => Nat.lt_succ_of_lt (hb.2.2 o h)⟩

theorem run_vis (ops : List (Op α)) :
    ∀ (t : Tbl α) (n : Nat), Bounded t n → (runT t n ops).vis = runS t.vis n ops := by
  induction ops with
  | nil => intro t n _; rfl
  | cons op ops ih =>
    intro t n hb
    simp only [runT, runS]
    cases hv : op.valid t.vis with
    | true =>
      simp only [ite_true]
      rw [ih _ _ (step_bounded t n op hb hv), step_vis t n op hb]
    | false =>
      simp only [Bool.false_eq_true, ite_false]
      exact ih t (n + 1) (bounded_succ t n hb)

/-- Every attach made an inline add. -/
def Op.inline : Op α → Op α
  | .attach fs => .add fs
  | op => op

theorem stepS_inline (s : List (FileId × α)) (n : Nat) (op : Op α) :
    stepS s n op.inline = stepS s n op ∧ op.inline.valid s = op.valid s := by
  cases op <;> simp [Op.inline, stepS, Op.valid]

theorem runS_inline (ops : List (Op α)) :
    ∀ (s : List (FileId × α)) (n : Nat), runS s n (ops.map Op.inline) = runS s n ops := by
  induction ops with
  | nil => intro s n; rfl
  | cons op ops ih =>
    intro s n
    simp only [List.map_cons, runS, (stepS_inline s n op).1, (stepS_inline s n op).2]
    exact ih _ _

theorem attach_as_add (ops : List (Op α)) :
    (runT Tbl.empty 1 (ops.map Op.inline)).vis = (runT Tbl.empty 1 ops).vis := by
  have hb : Bounded (Tbl.empty : Tbl α) 1 := by simp [Bounded, Tbl.empty]
  rw [run_vis _ _ _ hb, run_vis _ _ _ hb, runS_inline]

end Wvlet.LogCatalog.PartitionSets
