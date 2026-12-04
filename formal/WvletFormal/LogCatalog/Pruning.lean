/-
Licensed under the Apache License, Version 2.0.

Pruning of L-Store data files by the column statistics the catalog keeps
(plans/2026-12-04-lstore-column-stats.md), and the conflict check of a copy-on-write delete,
`NoMatchingFileSince` (plans/2026-12-01-log-structured-catalog.md, "Conditions").

A file has rows and statistics per column: a lower and an upper bound (none when unknown) and a
null count. Values are integers; strings, dates, and timestamps map to an order. A truncated
string max is rounded up, so it is still an upper bound, and a float column with NaN gets no
statistics: both are covered by `Honest`, which asks only that the bounds hold and that the null
count is at most the number of nulls.

- `mayMatch_sound`: a file holding a row in every range of a predicate is never pruned. No
  statistics keep a file, and a file is pruned for nulls only when all its rows are null.
- `delete_after_append`: a delete that rewrote the files of its base, committed after an append
  whose files all fail `mayMatch` (the condition `NoMatchingFileSince` checks), leaves the rows of
  appending first and deleting after, so the commit is serializable.
-/

namespace Wvlet.LogCatalog.Pruning

/-- A column value; none is null. -/
abbrev Val := Option Int

/-- Statistics of one column of a file. -/
structure Stat where
  col : Nat
  min : Option Int
  max : Option Int
  nulls : Nat
  deriving Repr, DecidableEq

/-- Values of column `col` between `lo` and `hi`, both inclusive; none leaves a side open. -/
structure Range where
  col : Nat
  lo : Option Int
  hi : Option Int
  deriving Repr, DecidableEq

/-- A row holds a value per column; a missing column reads as null. -/
abbrev Row := List Val

structure File where
  rows : List Row
  stats : List Stat
  deriving Repr

def value (r : Row) (c : Nat) : Val := r.getD c none

/-- A non-null value inside the range. Null never matches. -/
def inRange (v : Val) (r : Range) : Bool :=
  match v with
  | none => false
  | some x => r.lo.all (· ≤ x) && r.hi.all (x ≤ ·)

/-- The row is in every range of the predicate. -/
def rowMatches (row : Row) (p : List Range) : Bool := p.all fun r => inRange (value row r.col) r

/-- `a < b` is known; an open or unknown side is never below. -/
def below : Option Int → Option Int → Bool
  | some x, some y => decide (x < y)
  | _, _ => false

/-- The catalog's check (`CatalogSemantics.mayMatch`): the file may hold a row in `p`. -/
def mayMatch (f : File) (p : List Range) : Bool :=
  p.all fun r =>
    match f.stats.find? (·.col == r.col) with
    | none => true
    | some s =>
      if 0 < f.rows.length && f.rows.length ≤ s.nulls then false
      else !(below s.max r.lo || below r.hi s.min)

/-- The statistics bound the file's values, and the null count is at most the nulls. -/
def Honest (f : File) : Prop :=
  ∀ s ∈ f.stats,
    (∀ row ∈ f.rows, ∀ x, value row s.col = some x → s.min.all (· ≤ x) ∧ s.max.all (x ≤ ·)) ∧
      s.nulls ≤ f.rows.countP (fun row => value row s.col == none)

theorem mayMatch_sound (f : File) (p : List Range) (row : Row) (hf : Honest f)
    (hr : row ∈ f.rows) (hm : rowMatches row p = true) : mayMatch f p = true := by
  simp only [mayMatch, List.all_eq_true]
  intro r hp
  simp only [rowMatches, List.all_eq_true] at hm
  have hin := hm r hp
  cases hv : value row r.col with
  | none => simp [hv, inRange] at hin
  | some x =>
    simp only [hv, inRange, Bool.and_eq_true] at hin
    obtain ⟨hlo, hhi⟩ := hin
    cases hs : f.stats.find? (·.col == r.col) with
    | none => rfl
    | some s =>
      have hmem := List.mem_of_find?_eq_some hs
      have hcol : s.col = r.col := by simpa using List.find?_some hs
      obtain ⟨hb, hn⟩ := hf s hmem
      obtain ⟨hmin, hmax⟩ := hb row hr x (hcol ▸ hv)
      -- the row's value is not null, so not every row is null
      have hlt : f.rows.countP (fun row => value row s.col == none) < f.rows.length := by
        have hle := List.countP_le_length (p := fun row => value row s.col == none) (l := f.rows)
        have hne : f.rows.countP (fun row => value row s.col == none) ≠ f.rows.length := by
          intro h
          have := List.countP_eq_length.mp h row hr
          simp [hcol, hv] at this
        omega
      simp only []
      split
      · rename_i h
        simp only [Bool.and_eq_true, decide_eq_true_eq] at h
        omega
      · simp only [Bool.not_eq_true', Bool.or_eq_false_iff]
        refine ⟨?_, ?_⟩
        · cases hM : s.max <;> cases hL : r.lo <;> simp_all [below, Option.all] <;> omega
        · cases hH : r.hi <;> cases hm' : s.min <;> simp_all [below, Option.all] <;> omega

/-! ### The delete's condition -/

def rowsOf (t : List File) : List Row := t.flatMap (·.rows)

/-- The rows a delete of `p` keeps. -/
def deleteRows (p : List Range) (t : List File) : List Row :=
  (rowsOf t).filter fun row => !rowMatches row p

/-- `NoMatchingFileSince`: no file added since the base may match the delete's predicate. -/
def noMatchingFile (p : List Range) (added : List File) : Bool :=
  added.all fun f => !mayMatch f p

theorem delete_after_append (p : List Range) (base added : List File)
    (hh : ∀ f ∈ added, Honest f) (hc : noMatchingFile p added = true) :
    deleteRows p base ++ rowsOf added = deleteRows p (base ++ added) := by
  simp only [deleteRows, rowsOf, List.flatMap_append, List.filter_append]
  congr 1
  symm
  apply List.filter_eq_self.mpr
  intro row hrow
  simp only [List.mem_flatMap] at hrow
  obtain ⟨f, hf, hr⟩ := hrow
  simp only [noMatchingFile, List.all_eq_true] at hc
  have hn := hc f hf
  cases hm : rowMatches row p
  · rfl
  · have := mayMatch_sound f p row (hh f hf) hr hm
    simp [this] at hn

end Wvlet.LogCatalog.Pruning
