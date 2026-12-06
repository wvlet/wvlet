/-
Licensed under the Apache License, Version 2.0.

Data compaction in L-Store (plans/2026-12-05-lstore-rewrite-files.md): `RewriteFiles` retires
live files of a table, and the same transaction adds files holding exactly their rows. It has no
condition; retiring requires the files to be live.

A data file never changes once written, so the model names files by key, `(seq, n)` for file `n`
added at `seq`, and a fixed `F` gives each key's file (rows and statistics). A table's state is its
live files, each with the seq its rows date from when a rewrite added it. The files a rewrite adds
may be inline or a partition set: either way they are files of the table
(`PartitionSets.attach_as_add`). Every operation is one
transaction, committed at its own seq:

- `append n` adds `n` files.
- `rewrite srcs n` retires `srcs` and adds `n` files marked with the newest seq their rows date
  from (`eff`: a rewritten source's mark, else its seq), so re-merging a merged file keeps the mark.
- `delete b p retire n`, a copy-on-write delete of predicate `p` that read at base `b`, retires
  `retire` and adds `n` files of the rows it kept, under `NoMatchingFileSince(b, p)`: every file
  added after `b` fails `mayMatch`, except one a rewrite added from rows all dating from `b` or
  before (`skip`).

- `rewrite_rows`: a rewrite whose files hold its sources' rows keeps the table's rows.
- `rows_every_version`: after any appends and rewrites, at every version, the table holds the
  rows it started with plus the appended ones.
- `rewrite_after_appends`: a rewrite of files live at its base is accepted after any appends, and
  its sources are the same files.
- `rewrite_after_delete`: after a delete, a rewrite of files live before it is accepted exactly
  when it retires none of the delete's files.
- `delete_after_rewrites`: a delete that read at `b` (retiring every file of its base with a
  matching row) and is accepted after appends and rewrites gives the rows of deleting `p` from the
  table it commits on: the commit is serializable, though the condition skips rewritten files.
- `delete_accepted_unless_overlap`: such a delete is accepted when it retires none of the
  rewrites' sources and the appends after `b` fail `mayMatch`, so it conflicts with a rewrite only
  on overlapping files.
-/
import WvletFormal.LogCatalog.Pruning

namespace Wvlet.LogCatalog.Rewrite

open Wvlet.LogCatalog.Pruning

/-- File `n` added at `seq`. -/
abbrev Key := Nat × Nat

/-- A live file, and for a file a rewrite added, the newest seq of its sources. -/
abbrev Entry := Key × Option Nat

abbrev State := List Entry

def keys (s : State) : List Key := s.map (·.1)

/-- The rows of files by key. -/
def rowsK (F : Key → File) (ks : List Key) : List Row := ks.flatMap fun k => (F k).rows

/-- The rows of the live files. -/
def rowsS (F : Key → File) (s : State) : List Row := s.flatMap fun e => (F e.1).rows

/--
The seq a file's rows date from: for a file a rewrite added, the newest seq its sources' rows date
from, else the seq that added it.
-/
def eff (e : Entry) : Nat := e.2.getD e.1.1

/-- The newest seq the rows of some live files date from. -/
def maxEff : State → Nat
  | [] => 0
  | e :: es => max (eff e) (maxEff es)

/-- The keys of the `n` files added at `q`. -/
def newKeys (q n : Nat) : List Key := (List.range n).map fun i => (q, i)

inductive Op where
  | append (n : Nat)
  | rewrite (srcs : List Key) (n : Nat)
  | delete (base : Nat) (p : List Range) (retire : List Key) (n : Nat)

/-- A file added after `b` by a rewrite of files all added at or before `b`. -/
def skip (b : Nat) (e : Entry) : Bool := b < e.1.1 && e.2.any (· ≤ b)

/-- `NoMatchingFileSince(b, p)`, skipping files that rewrites of files at `b` added. -/
def cond (F : Key → File) (b : Nat) (p : List Range) (s : State) : Bool :=
  s.all fun e => !decide (b < e.1.1) || skip b e || !mayMatch (F e.1) p

def valid (F : Key → File) (s : State) : Op → Bool
  | .append _ => true
  | .rewrite srcs _ => srcs.all fun k => (keys s).contains k
  | .delete b p r _ => (r.all fun k => (keys s).contains k) && cond F b p s

def apply (s : State) (q : Nat) : Op → State
  | .append n => s ++ (newKeys q n).map (·, none)
  | .rewrite srcs n =>
    s.filter (fun e => !srcs.contains e.1) ++ (newKeys q n).map (·, some (maxEff (s.filter fun e => srcs.contains e.1)))
  | .delete _ _ r n => s.filter (fun e => !r.contains e.1) ++ (newKeys q n).map (·, none)

/-- Commit `op` at seq `q`: applied when valid, else rejected. -/
def step (F : Key → File) (s : State) (q : Nat) (op : Op) : State :=
  if valid F s op then apply s q op else s

/-- Commit each operation in turn, from seq `q`. -/
def run (F : Key → File) : State → Nat → List Op → State
  | s, _, [] => s
  | s, q, op :: ops => run F (step F s q op) (q + 1) ops

/-- The files a rewrite adds hold the rows of its sources (writers sort, so up to order). -/
def Faithful (F : Key → File) (s : State) (q : Nat) : Op → Prop
  | .rewrite srcs n =>
    (rowsK F (newKeys q n)).Perm (rowsS F (s.filter fun e => srcs.contains e.1))
  | _ => True

/-- Every rewrite of the run that is accepted is faithful. -/
def FaithfulRun (F : Key → File) : State → Nat → List Op → Prop
  | _, _, [] => True
  | s, q, op :: ops =>
    (valid F s op = true → Faithful F s q op) ∧ FaithfulRun F (step F s q op) (q + 1) ops

def isDelete : Op → Bool
  | .delete .. => true
  | _ => false

/-- The rows the appends of a run add. -/
def appendRows (F : Key → File) : Nat → List Op → List Row
  | _, [] => []
  | q, .append n :: ops => rowsK F (newKeys q n) ++ appendRows F (q + 1) ops
  | q, _ :: ops => appendRows F (q + 1) ops

/-! ### Basic facts -/

theorem rowsS_append (F : Key → File) (a b : State) :
    rowsS F (a ++ b) = rowsS F a ++ rowsS F b := by
  simp [rowsS]

theorem rowsS_new (F : Key → File) (ks : List Key) (m : Option Nat) :
    rowsS F (ks.map (·, m)) = rowsK F ks := by
  simp [rowsS, rowsK, List.flatMap_map]

theorem rowsS_split (F : Key → File) (s : State) (c : Key → Bool) :
    (rowsS F (s.filter fun e => !c e.1) ++ rowsS F (s.filter fun e => c e.1)).Perm (rowsS F s) := by
  rw [← rowsS_append]
  apply List.Perm.flatMap_right
  have h := List.filter_append_perm (fun e : Entry => c e.1) s
  exact List.perm_append_comm.trans (by simpa using h)

theorem mem_newKeys {q n : Nat} {k : Key} (h : k ∈ newKeys q n) : k.1 = q := by
  simp only [newKeys, List.mem_map, List.mem_range] at h
  obtain ⟨i, _, rfl⟩ := h
  rfl

theorem le_maxEff : ∀ {es : State} {e : Entry}, e ∈ es → eff e ≤ maxEff es
  | [], _, h => by simp at h
  | j :: es, e, h => by
    simp only [List.mem_cons] at h
    simp only [maxEff]
    rcases h with rfl | h
    · exact Nat.le_max_left _ _
    · exact Nat.le_trans (le_maxEff h) (Nat.le_max_right _ _)

theorem mem_keys {s : State} {k : Key} : k ∈ keys s ↔ ∃ m, (k, m) ∈ s := by
  simp [keys]

theorem keys_add (t : State) (q n : Nat) (m : Option Nat) (g : Key) :
    g ∈ keys (t ++ (newKeys q n).map (·, m)) ↔ g ∈ keys t ∨ g ∈ newKeys q n := by
  simp [keys, List.map_append, List.map_map, Function.comp_def]

theorem keys_filter (t : State) (c : Key → Bool) (g : Key) :
    g ∈ keys (t.filter fun e => c e.1) ↔ g ∈ keys t ∧ c g = true := by
  simp only [keys, List.mem_map, List.mem_filter]
  constructor
  · rintro ⟨e, ⟨he, hc⟩, rfl⟩; exact ⟨⟨e, he, rfl⟩, hc⟩
  · rintro ⟨⟨e, he, rfl⟩, hc⟩; exact ⟨e, ⟨he, hc⟩, rfl⟩

/-- Every live file was added before `q`. -/
def Bounded (s : State) (q : Nat) : Prop := ∀ e ∈ s, e.1.1 < q

theorem step_bounded (F : Key → File) (s : State) (q : Nat) (op : Op) (hb : Bounded s q) :
    Bounded (step F s q op) (q + 1) := by
  intro e he
  simp only [step] at he
  split at he
  · cases op with
    | append n =>
      simp only [apply, List.mem_append, List.mem_map] at he
      rcases he with he | ⟨k, hk, rfl⟩
      · exact Nat.lt_succ_of_lt (hb e he)
      · exact Nat.lt_succ_of_le (Nat.le_of_eq (mem_newKeys hk))
    | rewrite srcs n =>
      simp only [apply, List.mem_append, List.mem_filter, List.mem_map] at he
      rcases he with ⟨he, _⟩ | ⟨k, hk, rfl⟩
      · exact Nat.lt_succ_of_lt (hb e he)
      · exact Nat.lt_succ_of_le (Nat.le_of_eq (mem_newKeys hk))
    | delete b p r n =>
      simp only [apply, List.mem_append, List.mem_filter, List.mem_map] at he
      rcases he with ⟨he, _⟩ | ⟨k, hk, rfl⟩
      · exact Nat.lt_succ_of_lt (hb e he)
      · exact Nat.lt_succ_of_le (Nat.le_of_eq (mem_newKeys hk))
  · exact Nat.lt_succ_of_lt (hb e he)

/-! ### A rewrite keeps the rows -/

theorem rewrite_rows (F : Key → File) (s : State) (q : Nat) (srcs : List Key) (n : Nat)
    (hf : Faithful F s q (.rewrite srcs n)) :
    (rowsS F (apply s q (.rewrite srcs n))).Perm (rowsS F s) := by
  simp only [apply, rowsS_append, rowsS_new]
  exact (List.Perm.append_left _ hf).trans (rowsS_split F s (fun k => srcs.contains k))

theorem step_rows (F : Key → File) (s : State) (q : Nat) (op : Op) (hd : isDelete op = false)
    (hf : valid F s op = true → Faithful F s q op) :
    (rowsS F (step F s q op)).Perm
      (rowsS F s ++ appendRows F q [op]) := by
  simp only [step]
  cases op with
  | append n =>
    simp [valid, apply, appendRows, rowsS_append, rowsS_new]
  | rewrite srcs n =>
    simp only [appendRows, List.append_nil]
    split
    · rename_i hv
      exact rewrite_rows F s q srcs n (hf hv)
    · exact List.Perm.refl _
  | delete _ _ _ _ => simp [isDelete] at hd

theorem appendRows_cons (F : Key → File) (q : Nat) (op : Op) (ops : List Op) :
    appendRows F q (op :: ops) = appendRows F q [op] ++ appendRows F (q + 1) ops := by
  cases op <;> simp [appendRows]

/-- After appends and rewrites, the table holds its rows plus the appended ones. -/
theorem run_rows (F : Key → File) (s : State) (q : Nat) (ops : List Op)
    (hd : ∀ op ∈ ops, isDelete op = false) (hf : FaithfulRun F s q ops) :
    (rowsS F (run F s q ops)).Perm (rowsS F s ++ appendRows F q ops) := by
  induction ops generalizing s q with
  | nil => simp [run, appendRows]
  | cons op ops ih =>
    simp only [run]
    obtain ⟨h1, h2⟩ := hf
    have ih' := ih (step F s q op) (q + 1) (fun o ho => hd o (List.mem_cons_of_mem _ ho)) h2
    have hs := step_rows F s q op (hd op (List.mem_cons_self ..)) h1
    rw [appendRows_cons, ← List.append_assoc]
    exact ih'.trans (List.Perm.append_right _ hs)

theorem faithfulRun_take (F : Key → File) (s : State) (q : Nat) (ops : List Op) (k : Nat)
    (hf : FaithfulRun F s q ops) : FaithfulRun F s q (ops.take k) := by
  induction ops generalizing s q k with
  | nil => simp [FaithfulRun]
  | cons op ops ih =>
    cases k with
    | zero => simp [FaithfulRun]
    | succ k =>
      obtain ⟨h1, h2⟩ := hf
      exact ⟨h1, ih _ _ k h2⟩

/--
At every version `k` of a run of appends and rewrites, the table holds the rows it started with
plus those the appends up to `k` added: a rewrite changes no read, before or after it.
-/
theorem rows_every_version (F : Key → File) (s : State) (q : Nat) (ops : List Op)
    (hd : ∀ op ∈ ops, isDelete op = false) (hf : FaithfulRun F s q ops) (k : Nat) :
    (rowsS F (run F s q (ops.take k))).Perm (rowsS F s ++ appendRows F q (ops.take k)) :=
  run_rows F s q (ops.take k) (fun o ho => hd o (List.mem_of_mem_take ho))
    (faithfulRun_take F s q ops k hf)

/-! ### A rewrite never conflicts with appends -/

def isAppend : Op → Bool
  | .append _ => true
  | _ => false

theorem appends_keep (F : Key → File) (s : State) (q : Nat) (ops : List Op)
    (ha : ∀ op ∈ ops, isAppend op = true) (hb : Bounded s q) :
    ∃ added : State, run F s q ops = s ++ added ∧ ∀ e ∈ added, q ≤ e.1.1 := by
  induction ops generalizing s q with
  | nil => exact ⟨[], by simp [run], by simp⟩
  | cons op ops ih =>
    cases op with
    | append n =>
      simp only [run, step, valid, ite_true, apply]
      have hb' : Bounded (s ++ (newKeys q n).map (·, none)) (q + 1) := by
        have := step_bounded F s q (.append n) hb
        simpa [step, valid, apply] using this
      obtain ⟨added, h1, h2⟩ :=
        ih _ (q + 1) (fun o ho => ha o (List.mem_cons_of_mem _ ho)) hb'
      refine ⟨(newKeys q n).map (·, none) ++ added, by rw [h1, List.append_assoc], ?_⟩
      intro e he
      simp only [List.mem_append, List.mem_map] at he
      rcases he with ⟨k, hk, rfl⟩ | he
      · exact Nat.le_of_eq (mem_newKeys hk).symm
      · exact Nat.le_of_succ_le (h2 e he)
    | rewrite _ _ => simp [isAppend] at ha
    | delete _ _ _ _ => simp [isAppend] at ha

/--
A rewrite of files live at its base is accepted after any appends, and its sources are the same
files, so the files it wrote still hold their rows.
-/
theorem rewrite_after_appends (F : Key → File) (s : State) (q : Nat) (ops : List Op)
    (srcs : List Key) (n : Nat) (ha : ∀ op ∈ ops, isAppend op = true) (hb : Bounded s q)
    (hv : valid F s (.rewrite srcs n) = true) :
    let s' := run F s q ops
    valid F s' (.rewrite srcs n) = true ∧
      s'.filter (fun e => srcs.contains e.1) = s.filter (fun e => srcs.contains e.1) := by
  obtain ⟨added, h1, h2⟩ := appends_keep F s q ops ha hb
  simp only [h1]
  constructor
  · simp only [valid, List.all_eq_true, List.contains_iff_mem] at hv ⊢
    intro k hk
    have := hv k hk
    simp only [keys, List.map_append, List.mem_append]
    exact Or.inl this
  · rw [List.filter_append]
    have : added.filter (fun e => srcs.contains e.1) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro e he hc
      simp only [valid, List.all_eq_true, List.contains_iff_mem] at hv
      have hk := hv e.1 (by simpa using hc)
      obtain ⟨m, hm⟩ := mem_keys.mp hk
      have := hb _ hm
      have := h2 e he
      simp at *
      omega
    rw [this, List.append_nil]

/-! ### A rewrite after a delete -/

/--
After a delete, a rewrite of files live before it is accepted exactly when it retires none of the
files the delete retired.
-/
theorem rewrite_after_delete (F : Key → File) (s : State) (q : Nat) (b : Nat) (p : List Range)
    (r : List Key) (m : Nat) (srcs : List Key) (n : Nat) (hb : Bounded s q)
    (hd : valid F s (.delete b p r m) = true) (hv : valid F s (.rewrite srcs n) = true) :
    valid F (step F s q (.delete b p r m)) (.rewrite srcs n) = true ↔ ∀ k ∈ srcs, k ∉ r := by
  simp only [step, hd, ↓reduceIte]
  simp only [apply, valid, List.all_eq_true, List.contains_iff_mem] at hv ⊢
  constructor
  · intro h k hk hr
    have := h k hk
    simp only [keys, List.map_append, List.mem_append, List.mem_map, List.mem_filter] at this
    rcases this with ⟨e, ⟨_, hne⟩, rfl⟩ | ⟨e, ⟨k', hk', rfl⟩, he⟩
    · simp [hr] at hne
    · subst he
      obtain ⟨m', hm⟩ := mem_keys.mp (hv _ hk)
      have h1 := hb _ hm
      have h2 := mem_newKeys hk'
      simp at h1 h2
      omega
  · intro h k hk
    obtain ⟨m', hm⟩ := mem_keys.mp (hv k hk)
    simp only [keys, List.map_append, List.mem_append, List.mem_map, List.mem_filter]
    exact Or.inl ⟨(k, m'), ⟨hm, by simp [h k hk]⟩, rfl⟩

/-! ### A delete after rewrites -/

/-- What a run of appends and rewrites from the delete's base `sb` keeps true. -/
structure Inv (F : Key → File) (b : Nat) (sb s : State) : Prop where
  /-- A live file added at or before `b` was live at `b`. -/
  old : ∀ e ∈ s, e.1.1 ≤ b → e.1 ∈ keys sb
  /-- A skipped file holds only rows of files live at `b` and retired since. -/
  rewritten : ∀ e ∈ s, skip b e = true → ∀ row ∈ (F e.1).rows,
    ∃ g ∈ keys sb, g ∉ keys s ∧ row ∈ (F g).rows

theorem inv_start (F : Key → File) (b : Nat) (sb : State) (hb : Bounded sb (b + 1)) :
    Inv F b sb sb where
  old e he _ := by simp only [keys, List.mem_map]; exact ⟨e, he, rfl⟩
  rewritten e he hs := by
    have := hb e he
    simp only [skip, Bool.and_eq_true, decide_eq_true_eq] at hs
    omega

theorem keys_sb_le (b : Nat) (sb : State) (hb : Bounded sb (b + 1)) {g : Key}
    (hg : g ∈ keys sb) : g.1 ≤ b := by
  obtain ⟨m, hm⟩ := mem_keys.mp hg
  exact Nat.le_of_lt_succ (hb _ hm)

theorem inv_step (F : Key → File) (b : Nat) (sb s : State) (q : Nat) (op : Op)
    (hsb : Bounded sb (b + 1)) (hq : b < q) (hd : isDelete op = false)
    (hf : valid F s op = true → Faithful F s q op) (hi : Inv F b sb s) :
    Inv F b sb (step F s q op) := by
  simp only [step]
  split
  · rename_i hv
    cases op with
    | append n =>
      -- appended files are after `b` and unmarked
      have hnew : ∀ e ∈ (newKeys q n).map (·, (none : Option Nat)), b < e.1.1 ∧ e.2 = none := by
        intro e he
        simp only [List.mem_map] at he
        obtain ⟨k, hk, rfl⟩ := he
        exact ⟨by rw [mem_newKeys hk]; exact hq, rfl⟩
      have hk : ∀ g ∈ keys sb, (g ∈ keys (apply s q (.append n)) ↔ g ∈ keys s) := by
        intro g hg
        have := keys_sb_le b sb hsb hg
        simp only [apply]
        rw [keys_add]
        constructor
        · rintro (h | h)
          · exact h
          · have := mem_newKeys h
            omega
        · exact Or.inl
      constructor
      · intro e he hle
        simp only [apply, List.mem_append] at he
        rcases he with he | he
        · exact hi.old e he hle
        · have := (hnew e he).1; omega
      · intro e he hs row hr
        simp only [apply, List.mem_append] at he
        rcases he with he | he
        · obtain ⟨g, hg, hn, hgr⟩ := hi.rewritten e he hs row hr
          exact ⟨g, hg, fun h => hn ((hk g hg).mp h), hgr⟩
        · simp [skip, (hnew e he).2] at hs
    | rewrite srcs n =>
      have hfa := hf hv
      have hk : ∀ g ∈ keys sb, g ∈ keys (apply s q (.rewrite srcs n)) →
          g ∈ keys s ∧ g ∉ srcs := by
        intro g hg h
        have := keys_sb_le b sb hsb hg
        simp only [apply] at h
        rw [keys_add, keys_filter s (fun k => !srcs.contains k) g] at h
        rcases h with ⟨h1, h2⟩ | h
        · exact ⟨h1, by simpa using h2⟩
        · have := mem_newKeys h
          omega
      constructor
      · intro e he hle
        simp only [apply, List.mem_append, List.mem_filter, List.mem_map] at he
        rcases he with ⟨he, _⟩ | ⟨k, hk, rfl⟩
        · exact hi.old e he hle
        · have := mem_newKeys hk; simp at this hle; omega
      · intro e he hs row hr
        simp only [apply, List.mem_append, List.mem_filter, List.mem_map] at he
        rcases he with ⟨he, _⟩ | ⟨k, hk', rfl⟩
        · obtain ⟨g, hg, hn, hgr⟩ := hi.rewritten e he hs row hr
          exact ⟨g, hg, fun h => hn (hk g hg h).1, hgr⟩
        · -- a merged file: its rows are its sources' rows, and they were all live at `b`
          simp only [skip, Bool.and_eq_true, decide_eq_true_eq, Option.any_some] at hs
          have hmax := hs.2
          have hrow : row ∈ rowsS F (s.filter fun e => srcs.contains e.1) := by
            apply (List.Perm.mem_iff hfa).mp
            simp only [rowsK, List.mem_flatMap]
            exact ⟨k, hk', hr⟩
          simp only [rowsS, List.mem_flatMap, List.mem_filter, List.contains_iff_mem] at hrow
          obtain ⟨g, ⟨hg, hgs⟩, hgr⟩ := hrow
          have hge : eff g ≤ b := Nat.le_trans
            (le_maxEff (es := s.filter fun e => srcs.contains e.1)
              (List.mem_filter.mpr ⟨hg, List.contains_iff_mem.mpr hgs⟩)) (by simpa using hmax)
          by_cases hgb : g.1.1 ≤ b
          · refine ⟨g.1, hi.old g hg hgb, ?_, hgr⟩
            intro h
            exact (hk g.1 (hi.old g hg hgb) h).2 hgs
          · -- a merged source: its rows date from files live at `b`, retired since
            have hsk : skip b g = true := by
              cases hm : g.2 with
              | none => simp [eff, hm] at hge; omega
              | some m =>
                simp only [eff, hm, Option.getD_some] at hge
                simp [skip, hm, Nat.lt_of_not_le hgb, hge]
            obtain ⟨h, hh, hhn, hhr⟩ := hi.rewritten g hg hsk row hgr
            exact ⟨h, hh, fun hm => hhn (hk h hh hm).1, hhr⟩
    | delete _ _ _ _ => simp [isDelete] at hd
  · exact hi

theorem run_inv (F : Key → File) (b : Nat) (sb s : State) (q : Nat) (ops : List Op)
    (hsb : Bounded sb (b + 1)) (hq : b < q) (hd : ∀ op ∈ ops, isDelete op = false)
    (hf : FaithfulRun F s q ops) (hi : Inv F b sb s) : Inv F b sb (run F s q ops) := by
  induction ops generalizing s q with
  | nil => exact hi
  | cons op ops ih =>
    obtain ⟨h1, h2⟩ := hf
    exact ih _ (q + 1) (Nat.lt_succ_of_lt hq) (fun o ho => hd o (List.mem_cons_of_mem _ ho)) h2
      (inv_step F b sb s q op hsb hq (hd op (List.mem_cons_self ..)) h1 hi)

theorem bounded_run (F : Key → File) (s : State) (q : Nat) (ops : List Op) (hb : Bounded s q) :
    Bounded (run F s q ops) (q + ops.length) := by
  induction ops generalizing s q with
  | nil => simpa [run] using hb
  | cons op ops ih =>
    have := ih _ (q + 1) (step_bounded F s q op hb)
    simpa [run, Nat.add_assoc, Nat.add_comm 1] using this

theorem nodup_step (F : Key → File) (s : State) (q : Nat) (op : Op) (hb : Bounded s q)
    (hn : (keys s).Nodup) : (keys (step F s q op)).Nodup := by
  have hnew : ∀ (n : Nat) (m : Option Nat) (t : State), Bounded t q → (keys t).Nodup →
      (keys (t ++ (newKeys q n).map (·, m))).Nodup := by
    intro n m t ht htn
    simp only [keys, List.map_append, List.map_map]
    apply List.nodup_append.mpr
    refine ⟨htn, ?_, ?_⟩
    · have : (List.map ((fun x : Entry => x.1) ∘ fun x : Key => (x, m)) (newKeys q n)) =
          newKeys q n := by simp [Function.comp_def]
      rw [this]
      simp only [newKeys]
      exact List.Pairwise.map _ (fun i j h hij => h (by simpa using hij)) List.nodup_range
    · intro a ha c hc hac
      simp only [List.mem_map] at ha hc
      obtain ⟨e, he, rfl⟩ := ha
      obtain ⟨k, hk, rfl⟩ := hc
      have := ht e he
      have := mem_newKeys hk
      simp only [Function.comp_apply] at hac
      subst hac
      omega
  have hfilt : ∀ c : Key → Bool, (keys (s.filter fun e => c e.1)).Nodup := by
    intro c
    simp only [keys]
    exact List.Nodup.sublist (List.Sublist.map _ (List.filter_sublist)) hn
  have hbf : ∀ c : Key → Bool, Bounded (s.filter fun e => c e.1) q := by
    intro c e he
    exact hb e (List.mem_filter.mp he).1
  simp only [step]
  split
  · cases op with
    | append n => exact hnew n none s hb hn
    | rewrite srcs n =>
      exact hnew n _ _ (hbf fun k => !srcs.contains k) (hfilt fun k => !srcs.contains k)
    | delete _ _ r n =>
      exact hnew n none _ (hbf fun k => !r.contains k) (hfilt fun k => !r.contains k)
  · exact hn

theorem nodup_run (F : Key → File) (s : State) (q : Nat) (ops : List Op) (hb : Bounded s q)
    (hn : (keys s).Nodup) : (keys (run F s q ops)).Nodup := by
  induction ops generalizing s q with
  | nil => exact hn
  | cons op ops ih => exact ih _ _ (step_bounded F s q op hb) (nodup_step F s q op hb hn)

/--
A copy-on-write delete of `p` that read at base `b`: it retires every file of its base holding a
matching row, only files of its base, each once, and adds the other rows of those files.
-/
structure HonestDelete (F : Key → File) (sb : State) (p : List Range) (r : List Key)
    (kept : List Row) : Prop where
  retires : ∀ k ∈ keys sb, (∃ row ∈ (F k).rows, rowMatches row p = true) → k ∈ r
  nodup : r.Nodup
  keeps : kept.Perm ((rowsK F r).filter fun row => !rowMatches row p)

/--
A delete that read at `b` and is accepted after appends and rewrites gives the rows of deleting `p`
from the table it commits on, so it is serializable after them although its condition skips the
files rewrites added from files live at `b`.
-/
theorem delete_after_rewrites (F : Key → File) (hF : ∀ k, Honest (F k)) (b : Nat) (sb : State)
    (ops : List Op) (p : List Range) (r : List Key) (n : Nat) (hsb : Bounded sb (b + 1))
    (hn : (keys sb).Nodup) (hd : ∀ op ∈ ops, isDelete op = false)
    (hf : FaithfulRun F sb (b + 1) ops)
    (hh : HonestDelete F sb p r (rowsK F (newKeys (b + 1 + ops.length) n)))
    (hv : valid F (run F sb (b + 1) ops) (.delete b p r n) = true) :
    let s := run F sb (b + 1) ops
    (rowsS F (apply s (b + 1 + ops.length) (.delete b p r n))).Perm
      ((rowsS F s).filter fun row => !rowMatches row p) := by
  intro s
  have hi : Inv F b sb s := run_inv F b sb sb (b + 1) ops hsb (Nat.lt_succ_self b) hd hf
    (inv_start F b sb hsb)
  have hsn : (keys s).Nodup := nodup_run F sb (b + 1) ops hsb hn
  simp only [valid, Bool.and_eq_true, List.all_eq_true, List.contains_iff_mem] at hv
  obtain ⟨hr, hc⟩ := hv
  simp only [cond, List.all_eq_true] at hc
  -- the rows of a live file the delete keeps never match
  have hkeep : ∀ e ∈ s, e.1 ∉ r → ∀ row ∈ (F e.1).rows, rowMatches row p = false := by
    intro e he hnr row hrow
    cases hm : rowMatches row p
    · rfl
    · exfalso
      by_cases hle : e.1.1 ≤ b
      · exact hnr (hh.retires e.1 (hi.old e he hle) ⟨row, hrow, hm⟩)
      · have hce := hc e he
        cases hs : skip b e
        · have hmm : mayMatch (F e.1) p = false := by
            simp only [hs, Bool.or_false, Bool.or_eq_true, Bool.not_eq_true',
              decide_eq_false_iff_not] at hce
            rcases hce with h | h
            · exact absurd (Nat.lt_of_not_le hle) h
            · exact h
          have := mayMatch_sound (F e.1) p row (hF e.1) hrow hm
          simp [hmm] at this
        · obtain ⟨g, hg, hgn, hgr⟩ := hi.rewritten e he hs row hrow
          exact hgn (hr g (hh.retires g hg ⟨row, hgr, hm⟩))
  -- the retired live files are exactly `r`
  have hret : (rowsS F (s.filter fun e => r.contains e.1)).Perm (rowsK F r) := by
    have hkp : ((s.filter fun e => r.contains e.1).map (·.1)).Perm r := by
      apply (List.perm_ext_iff_of_nodup _ hh.nodup).mpr
      · intro k
        simp only [List.mem_map, List.mem_filter, List.contains_iff_mem]
        constructor
        · rintro ⟨e, ⟨_, hk⟩, rfl⟩; exact hk
        · intro hk
          obtain ⟨m, hm⟩ := mem_keys.mp (hr k hk)
          exact ⟨(k, m), ⟨hm, hk⟩, rfl⟩
      · exact List.Nodup.sublist (List.Sublist.map _ List.filter_sublist) hsn
    have := List.Perm.flatMap_right (fun k => (F k).rows) hkp
    simpa [rowsS, rowsK, List.flatMap_map] using this
  simp only [apply, rowsS_append, rowsS_new]
  have hsplit := rowsS_split F s (fun k => r.contains k)
  have hfs := List.Perm.filter (fun row => !rowMatches row p) hsplit
  rw [List.filter_append] at hfs
  have hid : (rowsS F (s.filter fun e => !r.contains e.1)).filter (fun row => !rowMatches row p) =
      rowsS F (s.filter fun e => !r.contains e.1) := by
    apply List.filter_eq_self.mpr
    intro row hrow
    simp only [rowsS, List.mem_flatMap, List.mem_filter] at hrow
    obtain ⟨e, ⟨he, hnr⟩, hr'⟩ := hrow
    simp [hkeep e he (by simpa using hnr) row hr']
  rw [hid] at hfs
  refine List.Perm.trans ?_ hfs
  apply List.Perm.append_left
  exact hh.keeps.trans (List.Perm.filter _ hret.symm)

/-- A file live at `b` that no rewrite of the run retires is still live after it. -/
theorem kept_unless_retired (F : Key → File) (s : State) (q : Nat) (ops : List Op) (k : Key)
    (hd : ∀ op ∈ ops, isDelete op = false)
    (hk : k ∈ keys s) (hnot : ∀ srcs n, Op.rewrite srcs n ∈ ops → k ∉ srcs) :
    k ∈ keys (run F s q ops) := by
  induction ops generalizing s q with
  | nil => exact hk
  | cons op ops ih =>
    apply ih _ _ (fun o ho => hd o (List.mem_cons_of_mem _ ho)) _
      (fun srcs n h => hnot srcs n (List.mem_cons_of_mem _ h))
    simp only [step]
    split
    · cases op with
      | append n =>
        simp only [apply, keys, List.map_append, List.mem_append]
        exact Or.inl hk
      | rewrite srcs n =>
        obtain ⟨m, hm⟩ := mem_keys.mp hk
        have := hnot srcs n (List.mem_cons_self ..)
        simp only [apply, keys, List.map_append, List.mem_append, List.mem_map, List.mem_filter]
        exact Or.inl ⟨(k, m), ⟨hm, by simpa using this⟩, rfl⟩
      | delete _ _ _ _ => simp [isDelete] at hd
    · exact hk

/--
A delete that read at `b` is accepted after appends and rewrites when it retires none of the
rewrites' sources and every appended file fails `mayMatch`: it conflicts with a rewrite only on
overlapping files.
-/
theorem delete_accepted_unless_overlap (F : Key → File) (b : Nat) (sb : State) (ops : List Op)
    (p : List Range) (r : List Key) (n : Nat) (hd : ∀ op ∈ ops, isDelete op = false)
    (hr : ∀ k ∈ r, k ∈ keys sb) (hno : ∀ srcs m, Op.rewrite srcs m ∈ ops → ∀ k ∈ r, k ∉ srcs)
    (happ : ∀ e ∈ run F sb (b + 1) ops, b < e.1.1 → skip b e = false → mayMatch (F e.1) p = false) :
    valid F (run F sb (b + 1) ops) (.delete b p r n) = true := by
  simp only [valid, Bool.and_eq_true, List.all_eq_true, List.contains_iff_mem, cond]
  refine ⟨fun k hk => kept_unless_retired F sb (b + 1) ops k hd (hr k hk)
    (fun srcs m h => hno srcs m h k hk), ?_⟩
  intro e he
  by_cases hlt : b < e.1.1
  · cases hs : skip b e
    · simp [happ e he hlt hs]
    · simp
  · simp [hlt]

end Wvlet.LogCatalog.Rewrite
