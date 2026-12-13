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
-/
import WvletFormal.LogCatalog.Pruning
import WvletFormal.Oltp.Mirror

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

end Wvlet.LogCatalog.DeleteFiles
