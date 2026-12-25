/-
Licensed under the Apache License, Version 2.0.

Equality delete files in L-Store (reader feature `delete_files`,
plans/2026-12-13-oltp-mirror-mor-archive.md). A table's state is the layered mirror model of
`WvletFormal/Oltp/Mirror.lean`: live data files, each with the seq its rows date from (`since`), and
live delete files, each with the seq that added it and the keys it deletes. A delete file hides the
rows of a data file dated before it whose key is one of its keys (`Mirror.deleted`, `visible`); a
null key matches nothing. Rows are `(key, value)` pairs, column 0 and column 1 of the catalog's
rows.

Every operation is one transaction, committed at its own seq, as L-Store's committer checks it:

- `append rows` adds a data file (`AddFiles`).
- `cut keys rows` adds a delete file of `keys`, then a data file of `rows`, in one commit
  (`AddDeletes` before `AddFiles`): the delete hides older rows, not the cut's own.
- `compact b ids rm`, a compaction that read at `b`, retires the data files `ids` and adds one file
  of their rows that `b`'s delete files leave, dated at `Mirror.compactSince` (`RewriteFiles` with
  the seq it dates its rows from), and retires the delete files `rm`. It is accepted when its
  sources are live and, after it, no live data file is dated before a retired delete file
  (`Mirror.appliedB`).
- `retire rm` retires delete files only, under the same check.
- `delete b lo hi ids`, a copy-on-write delete of the keys in `[lo, hi]` that read at `b`, retires
  `ids` and adds a file of their visible rows outside the range, under
  `NoMatchingFileSince(b, [lo, hi])`: a data file added after `b` that a compaction of files at
  `b` didn't add must not match by its key statistics, and a delete file added after `b` must
  match neither the range nor the key range of a file the delete retires. The kept rows are dated
  at the delete's seq, so a delete file older than that no longer hides them.
- `guarded b rows` appends under `NoFileChangeSince(b)`: adding or retiring a delete file is a file
  change.

The view after each operation is what `Mirror.lean` proves of the layered mirror: a merge-on-read cut
shows the copy-on-write rewrite (`morCut_view`), a compaction keeps the rows (`compact_view`, under
`Compat`), and retiring applied delete files keeps them (`retire_view`). This file proves what the
catalog adds:

- `later_delete_applies`: a delete file committed after a compaction's base hides its keys in the
  compaction's output, so a compaction never conflicts with a cut.
- `cond_dels`: under `NoMatchingFileSince(b, p)`, no delete file added after `b` deletes a key in
  `p`, and `cond_kept`: none hides a row of a file the transaction retires, so a copy-on-write
  delete or merge that read at `b` can't write a deleted row back.
- `visible_pruned`: `lstore_delete_pruning`, which skips a delete file for a data file when their
  key ranges don't overlap, gives the same rows.
- `visible_file_pruned`: `lstore_delete_file_scans` skips a data file whose statistics can't match a
  scan's filter, though they describe the hidden rows too: no visible row matches. `filter_first`:
  the filter may run before the delete files hide rows. `visible_length_le`: row counts are upper
  bounds, so no exact count may come from them.
- `remembered_rows`: `lstore_hidden_rows` remembers which rows of a data file one set of delete files
  hides, by position. A later scan of any columns that drops those positions returns the visible rows.
-/
import WvletFormal.LogCatalog.Pruning
import WvletFormal.Oltp.Mirror
import WvletFormal.Incremental.ZSet

namespace Wvlet.LogCatalog.DeleteFiles

open Wvlet.LogCatalog.Pruning
open Wvlet.Oltp.Mirror

/-- Statistics of column 0 holding exactly `ks`. -/
def keyStats (ks : List Int) : List Stat :=
  match ks.min?, ks.max? with
  | some a, some b => [⟨0, some a, some b, 0⟩]
  | _, _ => []

/-- A data file as the pruning model sees it: rows `[key, value]`, with statistics of the key. -/
def dataFile (f : DataFile Int Int) : File :=
  { rows := f.rows.map fun r => [some r.1, some r.2], stats := keyStats (f.rows.map (·.1)) }

/-- A delete file as the pruning model sees it: rows `[key]`, with statistics of the key. -/
def delFile (d : DelFile Int) : File :=
  { rows := d.keys.map fun k => [some k], stats := keyStats d.keys }

/-- A predicate on the key: keys in `[lo, hi]`. -/
def keyRange (lo hi : Int) : List Range := [⟨0, some lo, some hi⟩]

/-- A table: its layers, and the seq of its last file change. -/
structure State where
  L : Layers Int Int
  last : Nat

/-- The table created at seq 1. -/
def State.init : State := ⟨⟨[], [], 1⟩, 1⟩

inductive Op where
  | append (rows : List (Int × Int))
  | cut (keys : List Int) (rows : List (Int × Int))
  | compact (base : Nat) (ids : List Nat) (rm : List Nat)
  | retire (rm : List Nat)
  | delete (base : Nat) (lo hi : Int) (ids : List Nat)
  | guarded (base : Nat) (rows : List (Int × Int))

/-- The data files `ids` select. -/
def pickIds (ids : List Nat) (f : DataFile Int Int) : Bool := ids.contains f.id

/-- The delete files `rm` select. -/
def rmSeqs (rm : List Nat) (d : DelFile Int) : Bool := rm.contains d.seq

/-- Every one of `ids` is a live data file. -/
def liveIds (L : Layers Int Int) (ids : List Nat) : Bool := ids.all fun i => L.files.any (·.id == i)

/-- Every one of `rm` is a live delete file. -/
def liveDels (L : Layers Int Int) (rm : List Nat) : Bool := rm.all fun j => L.dels.any (·.seq == j)

/-- A data file of `rows` added at `q`, unless it has no rows. -/
def addData (q : Nat) (rows : List (Int × Int)) : List (DataFile Int Int) :=
  if rows.isEmpty then [] else [⟨q, q, rows⟩]

/-- Whether delete file `d` may hide a row of data file `f`, by their key statistics. -/
def overlaps (d : DelFile Int) (f : DataFile Int Int) : Bool :=
  match (f.rows.map (·.1)).min?, (f.rows.map (·.1)).max? with
  | some a, some c => mayMatch (delFile d) (keyRange a c)
  | _, _ => false

/--
`NoMatchingFileSince(b, [lo, hi])` of a transaction that retires the data files `ids`: every data
file added after `b`, except one whose rows all date from `b` or before (a compaction of files live
at `b`), can't match by its key statistics, and every delete file added after `b` can't match the
range or overlap a retired file.
-/
def cond (b : Nat) (lo hi : Int) (ids : List Nat) (L : Layers Int Int) : Bool :=
  (L.files.all fun f => !decide (b < f.id) || decide (f.since ≤ b) ||
    !mayMatch (dataFile f) (keyRange lo hi)) &&
  (L.dels.all fun d => !decide (b < d.seq) ||
    (!mayMatch (delFile d) (keyRange lo hi) && (sources L (pickIds ids)).all fun f => !overlaps d f))

/-- The rows a copy-on-write delete of `[lo, hi]` that read at `b` keeps of the files `ids`. -/
def keptRows (b : Layers Int Int) (lo hi : Int) (ids : List Nat) : List (Int × Int) :=
  ((sources b (pickIds ids)).flatMap (visible b.dels)).filter
    fun r => !(decide (lo ≤ r.1) && decide (r.1 ≤ hi))

/-- The state after seq `b`, from the states after seqs 1, 2, ... -/
def stateAt (hist : List State) (b : Nat) : State := hist.getD (b - 1) State.init

/-- Whether the committer accepts `op` at seq `q` on `s`; `hist` holds the states of earlier seqs. -/
def valid (hist : List State) (s : State) (q : Nat) : Op → Bool
  | .append _ => true
  | .cut _ _ => true
  | .compact b ids rm =>
    let L : Layers Int Int := ⟨s.L.files, s.L.dels, q - 1⟩
    liveIds s.L ids && liveDels s.L rm &&
      appliedB (compact (stateAt hist b).L L (pickIds ids)) (rmSeqs rm)
  | .retire rm => liveDels s.L rm && appliedB s.L (rmSeqs rm)
  | .delete b lo hi ids => liveIds s.L ids && cond b lo hi ids s.L
  | .guarded b _ => decide (s.last ≤ b)

/-- The table after `op` commits at seq `q`. -/
def apply (hist : List State) (s : State) (q : Nat) : Op → State
  | .append rows => ⟨⟨s.L.files ++ addData q rows, s.L.dels, q⟩, q⟩
  | .cut keys rows =>
    ⟨⟨s.L.files ++ addData q rows,
      s.L.dels ++ (if keys.isEmpty then [] else [⟨q, keys⟩]), q⟩, q⟩
  | .compact b ids rm =>
    let L : Layers Int Int := ⟨s.L.files, s.L.dels, q - 1⟩
    ⟨retire (compact (stateAt hist b).L L (pickIds ids)) (rmSeqs rm), q⟩
  | .retire rm => ⟨⟨s.L.files, s.L.dels.filter (fun d => !rmSeqs rm d), q⟩, q⟩
  | .delete b lo hi ids =>
    ⟨⟨s.L.files.filter (fun f => !pickIds ids f) ++ addData q (keptRows (stateAt hist b).L lo hi ids),
      s.L.dels, q⟩, q⟩
  | .guarded _ rows => ⟨⟨s.L.files ++ addData q rows, s.L.dels, q⟩, q⟩

/-- Commit `op` at seq `q`: applied when valid; a rejected one leaves the files. -/
def step (hist : List State) (s : State) (q : Nat) (op : Op) : Bool × State :=
  if valid hist s q op then (true, apply hist s q op) else (false, ⟨⟨s.L.files, s.L.dels, q⟩, s.last⟩)

/-- Each operation in turn from seq 2, with whether it is accepted and the state after it. -/
def runFrom (hist : List State) (s : State) (q : Nat) : List Op → List (Bool × State)
  | [] => []
  | op :: ops =>
    let (ok, s') := step hist s q op
    (ok, s') :: runFrom (hist ++ [s']) s' (q + 1) ops

def run (ops : List Op) : List (Bool × State) := runFrom [State.init] State.init 2 ops

/-! ### A later delete file applies to a compaction's output -/

/--
A delete file committed after a compaction's base `b` hides its keys in the compaction's output: the
output dates its rows from `b` or before, so no cut conflicts with a compaction.
-/
theorem later_delete_applies (b : Layers Int Int) (pick : DataFile Int Int → Bool) (hb : b.Dated)
    (d : DelFile Int) (k : Int) (hd : b.seq < d.seq) (hk : k ∈ d.keys) :
    deleted [d] (compactSince b pick) k = true := by
  have := compactSince_le b pick hb
  simp only [deleted, List.any_cons, List.any_nil, Bool.or_false, decide_eq_true_eq]
  exact ⟨by omega, hk⟩

/-! ### `NoMatchingFileSince` with delete files -/

/--
Under `NoMatchingFileSince(b, [lo, hi])`, a delete file added after `b` whose statistics bound its
keys deletes no key in `[lo, hi]`: a copy-on-write delete or merge that read at `b` and rewrites a
row with such a key would otherwise write a deleted row back.
-/
theorem cond_dels (b : Nat) (lo hi : Int) (ids : List Nat) (L : Layers Int Int)
    (h : cond b lo hi ids L = true)
    (d : DelFile Int) (hd : d ∈ L.dels) (hb : b < d.seq) (hh : Honest (delFile d)) (k : Int)
    (hk : k ∈ d.keys) : ¬(lo ≤ k ∧ k ≤ hi) := by
  intro ⟨hlo, hhi⟩
  simp only [cond, Bool.and_eq_true, List.all_eq_true] at h
  have hd' := h.2 d hd
  have hm : mayMatch (delFile d) (keyRange lo hi) = true :=
    mayMatch_sound (delFile d) (keyRange lo hi) [some k] hh
      (by simp only [delFile, List.mem_map]; exact ⟨k, hk, rfl⟩)
      (by simp [rowMatches, keyRange, inRange, value, hlo, hhi])
  simp [hb, hm] at hd'

/--
Under the same condition, a delete file added after `b` whose statistics bound its keys hides no
row of a file the transaction retires, given the key range `[a, c]` of that file: the transaction
may date the rows it keeps at its own seq.
-/
theorem cond_kept (b : Nat) (lo hi : Int) (ids : List Nat) (L : Layers Int Int)
    (h : cond b lo hi ids L = true) (d : DelFile Int) (hd : d ∈ L.dels) (hb : b < d.seq)
    (hh : Honest (delFile d)) (f : DataFile Int Int) (hf : f ∈ L.files) (hi : pickIds ids f = true)
    (a c : Int) (ha : (f.rows.map (·.1)).min? = some a) (hc : (f.rows.map (·.1)).max? = some c)
    (hr : ∀ r ∈ f.rows, a ≤ r.1 ∧ r.1 ≤ c) (s : Nat) (r : Int × Int) (hrm : r ∈ f.rows) :
    deleted [d] s r.1 = false := by
  simp only [cond, Bool.and_eq_true, List.all_eq_true] at h
  have hd' := h.2 d hd
  have hfs : f ∈ sources L (pickIds ids) := List.mem_filter.mpr ⟨hf, hi⟩
  simp only [hb, decide_true, Bool.not_true, Bool.false_or, Bool.and_eq_true,
    Bool.not_eq_eq_eq_not, Bool.not_true, List.all_eq_true] at hd'
  have ho := hd'.2 f hfs
  simp only [overlaps, ha, hc] at ho
  simp only [deleted, List.any_cons, List.any_nil, Bool.or_false, decide_eq_false_iff_not, not_and]
  intro _ hk
  obtain ⟨h1, h2⟩ := hr r hrm
  have hm : mayMatch (delFile d) (keyRange a c) = true :=
    mayMatch_sound (delFile d) (keyRange a c) [some r.1] hh
      (by simp only [delFile, List.mem_map]; exact ⟨r.1, hk, rfl⟩)
      (by simp [rowMatches, keyRange, inRange, value, h1, h2])
  simp [hm] at ho

/-! ### Pruning delete files by key ranges (`lstore_delete_pruning`) -/

/-- Leaving out delete files that hold none of the key keeps `deleted`. -/
theorem deleted_filter (dels : List (DelFile Int)) (keep : DelFile Int → Bool) (s : Nat) (k : Int)
    (h : ∀ d ∈ dels, keep d = false → k ∉ d.keys) :
    deleted (dels.filter keep) s k = deleted dels s k := by
  simp only [deleted, List.any_filter]
  apply Bool.eq_iff_iff.mpr
  simp only [List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq]
  constructor
  · rintro ⟨d, hd, _, h2⟩
    exact ⟨d, hd, h2⟩
  · rintro ⟨d, hd, h2⟩
    refine ⟨d, hd, ?_, h2⟩
    cases hk : keep d
    · exact absurd h2.2 (h d hd hk)
    · rfl

/--
Leaving out, for data file `f`, the delete files that hold none of its keys gives the same visible
rows.
-/
theorem visible_pruned (dels : List (DelFile Int)) (keep : DelFile Int → Bool) (f : DataFile Int Int)
    (h : ∀ d ∈ dels, keep d = false → ∀ r ∈ f.rows, r.1 ∉ d.keys) :
    visible (dels.filter keep) f = visible dels f := by
  unfold visible
  apply List.filter_congr
  intro r hr
  rw [deleted_filter dels keep f.since r.1 (fun d hd hk => h d hd hk r hr)]

/-- Key ranges `[lo, hi]` and `[dlo, dhi]` that don't overlap. -/
def disjoint (lo hi dlo dhi : Int) : Bool := decide (dhi < lo) || decide (hi < dlo)

/--
The pruning rule: with statistics that bound the keys of the data file (`[lo, hi]`) and of each
delete file (`dlo d`, `dhi d`), skipping the delete files whose range doesn't overlap the data file's
gives the same visible rows.
-/
theorem prune_sound (dels : List (DelFile Int)) (f : DataFile Int Int) (lo hi : Int)
    (dlo dhi : DelFile Int → Int) (hf : ∀ r ∈ f.rows, lo ≤ r.1 ∧ r.1 ≤ hi)
    (hd : ∀ d ∈ dels, ∀ k ∈ d.keys, dlo d ≤ k ∧ k ≤ dhi d) :
    visible (dels.filter fun d => !disjoint lo hi (dlo d) (dhi d)) f = visible dels f := by
  apply visible_pruned
  intro d hdm hk r hr hmem
  have h1 := hf r hr
  have h2 := hd d hdm r.1 hmem
  simp only [disjoint, Bool.not_eq_false', Bool.or_eq_true, decide_eq_true_eq] at hk
  omega

/-! ### Scans that skip data files by their statistics (`lstore_delete_file_scans`) -/

/--
A data file that a predicate prunes has no visible row matching it. `g` holds the rows of `f` as
the pruning model sees them (`row`), with statistics that bound all of them, hidden ones too.
-/
theorem visible_file_pruned {K V : Type} [DecidableEq K] (dels : List (DelFile K))
    (f : DataFile K V) (row : K × V → Row) (g : File) (p : List Range)
    (hg : g.rows = f.rows.map row) (hh : Honest g) (hm : mayMatch g p = false) :
    (visible dels f).filter (fun r => rowMatches (row r) p) = [] := by
  apply List.filter_eq_nil_iff.mpr
  intro r hr hp
  have hr' : r ∈ f.rows := (List.mem_filter.mp hr).1
  have := mayMatch_sound g p (row r) hh (hg ▸ List.mem_map_of_mem hr') hp
  simp [this] at hm

/-- Filtering a file's rows before its delete files hide some gives the same rows as after. -/
theorem filter_first {K V : Type} [DecidableEq K] (dels : List (DelFile K)) (f : DataFile K V)
    (q : K × V → Bool) :
    visible dels { f with rows := f.rows.filter q } = (visible dels f).filter q := by
  simp only [visible, List.filter_filter, Bool.and_comm]

/-- A file's row count bounds its visible rows from above. -/
theorem visible_length_le {K V : Type} [DecidableEq K] (dels : List (DelFile K))
    (f : DataFile K V) : (visible dels f).length ≤ f.rows.length :=
  List.length_filter_le _ _

/-- Whether the delete files hide each row of a data file, by its position. -/
def hiddenAt {K V : Type} [DecidableEq K] (dels : List (DelFile K)) (f : DataFile K V) : List Bool :=
  f.rows.map fun r => deleted dels f.since r.1

/-- Dropping the positions in `hiddenAt` from any columns `g` of the rows leaves the visible ones. -/
theorem remembered_rows {K V A : Type} [DecidableEq K] (dels : List (DelFile K)) (f : DataFile K V)
    (g : K × V → A) :
    (((f.rows.map g).zip (hiddenAt dels f)).filter (fun x => !x.2)).map (·.1) =
      (visible dels f).map g := by
  simp only [hiddenAt, visible]
  induction f.rows with
  | nil => rfl
  | cons r rs ih =>
    cases h : deleted dels f.since r.1 <;> simp [h, ih]

/-! ### The changes of a transaction on a table with delete files (`changes`, phase 2) -/

section Changes

open Wvlet.Incremental (ZSet weight ofBag neg weight_append weight_neg weight_ofBag)

variable {K V : Type} [DecidableEq K] [DecidableEq V]

/-- The rows of data file `f` that the delete files `after` hide and `before` don't. -/
def hiddenBy (before after : List (DelFile K)) (f : DataFile K V) : List (K × V) :=
  f.rows.filter fun r => !deleted before f.since r.1 && deleted after f.since r.1

/--
The change of a data file live both before and after a transaction, whose delete files change
from `before` to `after`: the rows `after` newly hides with −1, and the rows it un-hides with +1.
-/
def keptChange (before after : List (DelFile K)) (f : DataFile K V) : ZSet (K × V) :=
  neg (ofBag (hiddenBy before after f)) ++ ofBag (hiddenBy after before f)

/--
The change of one transaction on a table with delete files: the visible rows of the data files it
added with +1, those of the data files it retired with −1 (each under the delete files live on its
side), and the change of each data file it kept (`keptChange`).
-/
def layerChange (before after : List (DelFile K)) (kept added retired : List (DataFile K V)) :
    ZSet (K × V) :=
  ofBag (added.flatMap (visible after)) ++ neg (ofBag (retired.flatMap (visible before))) ++
    kept.flatMap (keptChange before after)

/-- A kept file's change carries its visible rows before the transaction to those after it. -/
theorem keptChange_correct (before after : List (DelFile K)) (f : DataFile K V) (b : K × V) :
    ((visible after f).count b : Int) =
      (visible before f).count b + weight b (keptChange before after f) := by
  obtain ⟨i, s, rows⟩ := f
  simp only [visible, keptChange, hiddenBy, weight_append, weight_neg, weight_ofBag]
  induction rows with
  | nil => simp
  | cons r rs ih =>
    rw [List.filter_cons, List.filter_cons, List.filter_cons, List.filter_cons]
    cases hb : deleted before s r.1 <;> cases ha : deleted after s r.1 <;>
      by_cases hr : r = b <;> simp [hr] at ih ⊢ <;> omega

theorem kept_flatMap (before after : List (DelFile K)) (fs : List (DataFile K V)) (b : K × V) :
    ((fs.flatMap (visible after)).count b : Int) =
      (fs.flatMap (visible before)).count b + weight b (fs.flatMap (keptChange before after)) := by
  induction fs with
  | nil => simp [weight]
  | cons f fs ih =>
    have := keptChange_correct before after f b
    simp only [List.flatMap_cons, List.count_append, weight_append, Int.natCast_add]
    omega

/--
A transaction's change carries the rows a reader sees before it to those after it, given the data
files it kept, added, and retired.
-/
theorem layerChange_correct (before after : List (DelFile K))
    (fs fs' kept added retired : List (DataFile K V))
    (hb : fs.Perm (kept ++ retired)) (ha : fs'.Perm (kept ++ added)) (b : K × V) :
    ((fs'.flatMap (visible after)).count b : Int) =
      (fs.flatMap (visible before)).count b +
        weight b (layerChange before after kept added retired) := by
  rw [((ha.flatMap_right (visible after)).count_eq b),
    ((hb.flatMap_right (visible before)).count_eq b)]
  simp only [layerChange, List.flatMap_append, List.count_append, weight_append, weight_neg,
    weight_ofBag, Int.natCast_add, kept_flatMap before after kept b]
  omega

/-- The same on the layers of a table: the change carries `view L` to `view L'`. -/
theorem layerChange_view (L L' : Layers K V) (kept added retired : List (DataFile K V))
    (hb : L.files.Perm (kept ++ retired)) (ha : L'.files.Perm (kept ++ added)) (b : K × V) :
    ((view L').count b : Int) =
      (view L).count b + weight b (layerChange L.dels L'.dels kept added retired) :=
  layerChange_correct L.dels L'.dels L.files L'.files kept added retired hb ha b

theorem deleted_append (a c : List (DelFile K)) (s : Nat) (k : K) :
    deleted (a ++ c) s k = (deleted a s k || deleted c s k) := by
  simp [deleted, List.any_append]

omit [DecidableEq V] in
/--
`AddDeletes`: the rows a new delete file (or files `ds`) newly hides in a kept data file are
exactly its rows visible before the transaction whose key `ds` deletes, dated before `ds`.
-/
theorem addDeletes_hides (dels ds : List (DelFile K)) (f : DataFile K V) :
    hiddenBy dels (dels ++ ds) f =
      f.rows.filter fun r => !deleted dels f.since r.1 && deleted ds f.since r.1 := by
  simp only [hiddenBy, deleted_append]
  apply List.filter_congr
  intro r _
  cases deleted dels f.since r.1 <;> simp

omit [DecidableEq V] in
/-- `AddDeletes` un-hides nothing. -/
theorem addDeletes_unhides (dels ds : List (DelFile K)) (f : DataFile K V) :
    hiddenBy (dels ++ ds) dels f = [] := by
  simp only [hiddenBy, deleted_append, List.filter_eq_nil_iff]
  intro r _
  cases deleted dels f.since r.1 <;> simp

theorem deleted_split (dels : List (DelFile K)) (keep : DelFile K → Bool) (s : Nat) (k : K) :
    deleted dels s k =
      (deleted (dels.filter keep) s k || deleted (dels.filter fun d => !keep d) s k) := by
  apply Bool.eq_iff_iff.mpr
  simp only [deleted, Bool.or_eq_true, List.any_eq_true, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨d, hd, h⟩
    cases hk : keep d
    · exact Or.inr ⟨d, ⟨hd, by simp [hk]⟩, h⟩
    · exact Or.inl ⟨d, ⟨hd, hk⟩, h⟩
  · rintro (⟨d, ⟨hd, _⟩, h⟩ | ⟨d, ⟨hd, _⟩, h⟩) <;> exact ⟨d, hd, h⟩

omit [DecidableEq V] in
/-- Retiring delete files hides nothing. -/
theorem retireDels_hides (dels : List (DelFile K)) (keep : DelFile K → Bool) (f : DataFile K V) :
    hiddenBy dels (dels.filter keep) f = [] := by
  simp only [hiddenBy, List.filter_eq_nil_iff]
  intro r _
  rw [deleted_split dels keep f.since r.1]
  cases deleted (dels.filter keep) f.since r.1 <;> simp

omit [DecidableEq V] in
/--
Retiring the delete files that `keep` leaves out un-hides exactly the rows that one of them hid and
none of the delete files that stay hides.
-/
theorem retireDels_unhides (dels : List (DelFile K)) (keep : DelFile K → Bool)
    (f : DataFile K V) :
    hiddenBy (dels.filter keep) dels f =
      f.rows.filter fun r => !deleted (dels.filter keep) f.since r.1 &&
        deleted (dels.filter fun d => !keep d) f.since r.1 := by
  simp only [hiddenBy]
  apply List.filter_congr
  intro r _
  rw [deleted_split dels keep f.since r.1]
  cases deleted (dels.filter keep) f.since r.1 <;> simp

/--
Retiring delete files that hide nothing in data file `f` (each is dated at or before `f`'s rows, as
the committer checks for a `RewriteFiles` that applied them) leaves `f` unchanged.
-/
theorem retire_applied_zero (dels : List (DelFile K)) (rm : DelFile K → Bool) (f : DataFile K V)
    (h : ∀ d ∈ dels, rm d = true → d.seq ≤ f.since) (b : K × V) :
    weight b (keptChange dels (dels.filter fun d => !rm d) f) = 0 := by
  have hu : hiddenBy (dels.filter fun d => !rm d) dels f = [] := by
    rw [retireDels_unhides, List.filter_eq_nil_iff]
    intro r _
    have : deleted (dels.filter fun d => rm d) f.since r.1 = false := by
      rw [deleted_false_iff]
      intro d hd hlt
      have := h d (List.mem_filter.mp hd).1 (List.mem_filter.mp hd).2
      omega
    simp [this]
  simp [keptChange, retireDels_hides, hu, ofBag, neg, weight]

/--
A compaction contributes nothing: when the visible rows of its output under the delete files live
before it are those of its sources, counting the output as kept and skipping the sources gives the
same change as counting the sources as retired and the output as added.
-/
theorem rewrite_skip (before after : List (DelFile K)) (kept added retired srcs : List (DataFile K V))
    (out : DataFile K V) (hc : (visible before out).Perm (srcs.flatMap (visible before)))
    (b : K × V) :
    weight b (layerChange before after kept (added ++ [out]) (retired ++ srcs)) =
      weight b (layerChange before after (kept ++ [out]) added retired) := by
  have ho := keptChange_correct before after out b
  simp only [layerChange, List.flatMap_append, List.flatMap_cons, List.flatMap_nil,
    List.append_nil, weight_append, weight_neg, weight_ofBag, List.count_append, Int.natCast_add,
    ← hc.count_eq] at ho ⊢
  omega

omit [DecidableEq V] in
/--
The compaction of `compact`, committed on `L` from base `b0` under L-Store's check, satisfies
`rewrite_skip`'s condition: its output shows exactly its sources' rows under `L`'s delete files.
-/
theorem compact_skip (b0 L : Layers K V) (pick : DataFile K V → Bool) (hb : b0.Dated)
    (hc : Compat b0 L pick) :
    (visible L.dels (⟨L.seq + 1, compactSince b0 pick, (sources b0 pick).flatMap (visible b0.dels)⟩ :
      DataFile K V)).Perm ((sources L pick).flatMap (visible L.dels)) := by
  rw [compact_visible b0 L pick hb hc]

/--
The changes of a sequence of transactions: `rows` holds the rows a reader sees before the first and
after each one, and `zs` each one's change.
-/
def Composes : List (List (K × V)) → List (ZSet (K × V)) → Prop
  | [_], [] => True
  | r :: r' :: rs, z :: zs => (∀ b, (r'.count b : Int) = r.count b + weight b z) ∧
      Composes (r' :: rs) zs
  | _, _ => False

/--
Per-transaction changes compose: each taken against the state the earlier transactions left (those
of its own batch included), their sum carries the rows at `a` to the rows at `b`, so it equals the
net change `layerChange` of the two versions' layers.
-/
theorem composes_sum (r : List (K × V)) (rs : List (List (K × V))) (zs : List (ZSet (K × V)))
    (h : Composes (r :: rs) zs) (b : K × V) :
    (((r :: rs).getLastD []).count b : Int) = r.count b + weight b zs.flatten := by
  induction rs generalizing r zs with
  | nil =>
    cases zs with
    | nil => simp [weight]
    | cons z zs => simp [Composes] at h
  | cons r' rs ih =>
    cases zs with
    | nil => simp [Composes] at h
    | cons z zs =>
      simp only [Composes] at h
      have := ih r' zs h.2
      simp only [List.getLastD_cons, List.flatten_cons, weight_append] at this ⊢
      rw [this, h.1 b]
      omega

end Changes

end Wvlet.LogCatalog.DeleteFiles
