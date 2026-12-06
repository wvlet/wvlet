/-
Licensed under the Apache License, Version 2.0.

Column ids and metadata-only schema changes of an L-Store table
(plans/2026-12-05-lstore-column-ids.md). A table's schema versions list columns with ids, names,
and types; `SetSchema` keeps a column's id across a rename or a widening, drops a column by leaving
its id out, and gives an added column the next id, never one used before. A data file holds the
columns of the version it was written at, each field with its column id (its Parquet `field_id`).

Before column ids, every schema change rewrote all the table's files in the new shape (`eager`).
Now files stay as written (`lazy`) and a read maps each current column to the file's field with
the same id; a column the file lacks reads as null. A widening changes only the type, and a read
casts the value, so the model tracks values by id alone.

- `lookup`: the value of column id `i` in a file's row: the field whose id is `i`, or null.
- `run_inv` / `read_lazy_eq_eager`: after any run of writes and schema changes, every file read
  by id at the current schema gives the rows of the same file rewritten at every schema change
  since it was written.
- `ids_by_name`: a file without field ids, read by the names of the version it was written at
  (names are unique in a version), maps its fields to the same ids as field ids would, so older
  files read the same as files with field ids.
-/

namespace Wvlet.LogCatalog.Schema

/-- Column types; a widening keeps every value (`CatalogSemantics.widens`). -/
inductive Ty where
  | int | long | double | str
  deriving Repr, DecidableEq, BEq

def widens : Ty → Ty → Bool
  | .int, .long | .int, .double | .long, .double => true
  | _, _ => false

structure Col where
  id : Nat
  name : String
  ty : Ty
  deriving Repr, DecidableEq

abbrev Schema := List Col

/-- A value; none is null. -/
abbrev Val := Option Int

/-- A schema change, as `alter` makes it. -/
inductive Change where
  | add (name : String) (ty : Ty)
  | drop (name : String)
  | rename (src dst : String)
  | widen (name : String) (ty : Ty)
  deriving Repr

def hasName (s : Schema) (n : String) : Bool := s.any (·.name == n)

/-- The schema after a change, and the next column id; none when the change doesn't apply. -/
def apply (n : Nat) (s : Schema) : Change → Option (Schema × Nat)
  | .add nm t => if hasName s nm then none else some (s ++ [⟨n, nm, t⟩], n + 1)
  | .drop nm =>
    if hasName s nm && 1 < s.length then some (s.filter (·.name != nm), n) else none
  | .rename src dst =>
    if hasName s src && !hasName s dst then
      some (s.map fun c => if c.name == src then { c with name := dst } else c, n)
    else none
  | .widen nm t =>
    if s.any (fun c => c.name == nm && widens c.ty t) then
      some (s.map fun c => if c.name == nm then { c with ty := t } else c, n)
    else none

/-- A data file's row: each field's column id and value. -/
structure FileRow where
  ids : List (Option Nat)
  row : List Val
  deriving Repr

/-- The value of column id `i` in a row: the first field whose id is `i`, or null. -/
def lookup : List (Option Nat) → List Val → Nat → Val
  | some j :: is, v :: vs, i => if j = i then v else lookup is vs i
  | none :: is, _ :: vs, i => lookup is vs i
  | _, _, _ => none

def ids (s : Schema) : List Nat := s.map (·.id)

/-- A file row read at schema `s`: one value per column, by id. -/
def read (f : FileRow) (s : Schema) : List Val := (ids s).map (lookup f.ids f.row)

/-- The file row rewritten at schema `s`, as a rewriting `alter` writes it. -/
def rewrite (s : Schema) (f : FileRow) : FileRow :=
  { ids := (ids s).map some, row := (ids s).map (lookup f.ids f.row) }

theorem lookup_none (is : List (Option Nat)) (vs : List Val) (i : Nat)
    (h : ∀ j, some j ∈ is → j ≠ i) : lookup is vs i = none := by
  induction is generalizing vs with
  | nil => cases vs <;> simp [lookup]
  | cons x is ih =>
    cases vs with
    | nil => cases x <;> simp [lookup]
    | cons v vs =>
      cases x with
      | none =>
        simp only [lookup]
        exact ih vs fun j hj => h j (List.mem_cons_of_mem _ hj)
      | some j =>
        have hj : j ≠ i := h j (List.mem_cons_self ..)
        simp only [lookup, hj, ite_false]
        exact ih vs fun k hk => h k (List.mem_cons_of_mem _ hk)

theorem lookup_rewrite (s : List Nat) (f : Nat → Val) (i : Nat) (h : i ∈ s) :
    lookup (s.map some) (s.map f) i = f i := by
  induction s with
  | nil => simp at h
  | cons j s ih =>
    simp only [List.map_cons, lookup]
    by_cases hj : j = i
    · subst hj; simp
    · simp only [hj, ite_false]
      exact ih (by
        rcases List.mem_cons.mp h with h | h
        · exact absurd h.symm hj
        · exact h)

theorem lookup_absent (s : List Nat) (vs : List Val) (i : Nat) (h : i ∉ s) :
    lookup (s.map some) vs i = none :=
  lookup_none _ _ _ fun j hj => by
    rcases List.mem_map.mp hj with ⟨k, hk, he⟩
    cases he
    intro hji; subst hji; exact h hk

/-- A table's state: its schema, next column id, and each file as written and as rewritten. -/
structure St where
  cur : Schema
  next : Nat
  files : List (FileRow × FileRow)
  writes : Nat

inductive Step where
  | write
  | change (c : Change)
  deriving Repr

/-- The row a write puts in a file: column id `i` of write `k` holds `100 * k + i`. -/
def rowOf (k : Nat) (s : Schema) : List Val := (ids s).map fun i => some (Int.ofNat (100 * k + i))

def step (st : St) : Step → St
  | .write =>
    let f : FileRow := { ids := (ids st.cur).map some, row := rowOf st.writes st.cur }
    { st with files := st.files ++ [(f, f)], writes := st.writes + 1 }
  | .change c =>
    match apply st.next st.cur c with
    | some (s, n) => { st with cur := s, next := n, files := st.files.map fun p => (p.1, rewrite s p.2) }
    | none => st

def start (s : Schema) : St := { cur := s, next := s.length, files := [], writes := 0 }

def run (st : St) (steps : List Step) : St := steps.foldl step st

/-- Lazy files' ids are below `next`, eager files hold the current columns, and both read alike. -/
def Inv (st : St) : Prop :=
  (∀ i ∈ ids st.cur, i < st.next) ∧
    ∀ p ∈ st.files, (∀ j, some j ∈ p.1.ids → j < st.next) ∧ p.2.ids = (ids st.cur).map some ∧
      ∀ i ∈ ids st.cur, lookup p.1.ids p.1.row i = lookup p.2.ids p.2.row i

theorem apply_ids (n : Nat) (s s' : Schema) (n' : Nat) (c : Change)
    (h : apply n s c = some (s', n')) :
    n ≤ n' ∧ ∀ i ∈ ids s', i ∈ ids s ∨ (i = n ∧ n' = n + 1) := by
  cases c with
  | add nm t =>
    simp only [apply] at h
    split at h
    · cases h
    · cases h
      refine ⟨by omega, fun i hi => ?_⟩
      simp only [ids, List.map_append, List.map_cons, List.map_nil, List.mem_append,
        List.mem_singleton] at hi
      rcases hi with hi | hi
      · exact Or.inl hi
      · exact Or.inr ⟨hi, rfl⟩
  | drop nm =>
    simp only [apply] at h
    split at h
    · cases h
      refine ⟨Nat.le_refl _, fun i hi => Or.inl ?_⟩
      rcases List.mem_map.mp hi with ⟨c, hc, he⟩
      exact List.mem_map.mpr ⟨c, (List.mem_filter.mp hc).1, he⟩
    · cases h
  | rename src dst =>
    simp only [apply] at h
    split at h
    · cases h
      refine ⟨Nat.le_refl _, fun i hi => Or.inl ?_⟩
      rcases List.mem_map.mp hi with ⟨c, hc, he⟩
      rcases List.mem_map.mp hc with ⟨d, hd, hde⟩
      refine List.mem_map.mpr ⟨d, hd, ?_⟩
      rw [← he, ← hde]
      split <;> rfl
    · cases h
  | widen nm t =>
    simp only [apply] at h
    split at h
    · cases h
      refine ⟨Nat.le_refl _, fun i hi => Or.inl ?_⟩
      rcases List.mem_map.mp hi with ⟨c, hc, he⟩
      rcases List.mem_map.mp hc with ⟨d, hd, hde⟩
      refine List.mem_map.mpr ⟨d, hd, ?_⟩
      rw [← he, ← hde]
      split <;> rfl
    · cases h

theorem step_inv (st : St) (x : Step) (h : Inv st) : Inv (step st x) := by
  obtain ⟨hcur, hfiles⟩ := h
  cases x with
  | write =>
    refine ⟨hcur, fun p hp => ?_⟩
    rcases List.mem_append.mp hp with hp | hp
    · exact hfiles p hp
    · simp only [List.mem_singleton] at hp
      subst hp
      refine ⟨fun j hj => ?_, rfl, fun _ _ => rfl⟩
      rcases List.mem_map.mp hj with ⟨k, hk, he⟩
      cases he
      exact hcur j hk
  | change c =>
    simp only [step]
    split
    · rename_i s n hap
      obtain ⟨hle, hnew⟩ := apply_ids _ _ _ _ _ hap
      refine ⟨fun i hi => ?_, fun p hp => ?_⟩
      · rcases hnew i hi with hi | ⟨hi, hn⟩
        · exact Nat.lt_of_lt_of_le (hcur i hi) hle
        · show i < n
          omega
      · rcases List.mem_map.mp hp with ⟨q, hq, he⟩
        subst he
        obtain ⟨hlazy, heager, hread⟩ := hfiles q hq
        refine ⟨fun j hj => Nat.lt_of_lt_of_le (hlazy j hj) hle, rfl, fun i hi => ?_⟩
        simp only [rewrite]
        rw [lookup_rewrite _ _ _ hi]
        rcases hnew i hi with hold | ⟨hi', _⟩
        · exact hread i hold
        · subst hi'
          have hnot : st.next ∉ ids st.cur := fun hm => Nat.lt_irrefl _ (hcur _ hm)
          rw [heager, lookup_absent _ _ _ hnot]
          exact lookup_none _ _ _ fun j hj => Nat.ne_of_lt (hlazy j hj)
    · exact ⟨hcur, hfiles⟩

theorem run_inv (st : St) (steps : List Step) (h : Inv st) : Inv (run st steps) := by
  induction steps generalizing st with
  | nil => exact h
  | cons x xs ih => exact ih (step st x) (step_inv st x h)

theorem start_inv (s : Schema) (h : ∀ i ∈ ids s, i < s.length) : Inv (start s) :=
  ⟨h, fun _ hp => by simp [start] at hp⟩

/-- Every file read by id gives the rows of the file rewritten at every change since its write. -/
theorem read_lazy_eq_eager (s : Schema) (h : ∀ i ∈ ids s, i < s.length) (steps : List Step) :
    ∀ p ∈ (run (start s) steps).files,
      read p.1 (run (start s) steps).cur = read p.2 (run (start s) steps).cur := by
  intro p hp
  obtain ⟨_, hfiles⟩ := run_inv (start s) steps (start_inv s h)
  exact List.map_congr_left fun i hi => (hfiles p hp).2.2 i hi

/-- The ids a file without field ids holds: each field's column at its version, by name. -/
def idsByName (v : Schema) (names : List String) : List (Option Nat) :=
  names.map fun n => (v.find? (·.name == n)).map (·.id)

/-- A file written at version `v` without field ids maps to the ids field ids would give. -/
theorem ids_by_name (v : Schema) (h : (v.map (·.name)).Nodup) :
    idsByName v (v.map (·.name)) = (ids v).map some := by
  induction v with
  | nil => rfl
  | cons c v ih =>
    have hc : c.name ∉ v.map (·.name) := (List.nodup_cons.mp h).1
    have hv : (v.map (·.name)).Nodup := (List.nodup_cons.mp h).2
    simp only [idsByName, ids, List.map_cons, List.find?_cons, beq_self_eq_true,
      Option.map_some] at ih ⊢
    congr 1
    rw [← ih hv]
    apply List.map_congr_left
    intro n hn
    have hne : (c.name == n) = false := by
      rcases List.mem_map.mp hn with ⟨d, hd, hdn⟩
      subst hdn
      apply beq_false_of_ne
      intro he
      exact hc (he ▸ List.mem_map.mpr ⟨d, hd, rfl⟩)
    simp [hne]

end Wvlet.LogCatalog.Schema
