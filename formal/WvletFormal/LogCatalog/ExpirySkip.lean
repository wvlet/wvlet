/-
Licensed under the Apache License, Version 2.0.

An expiry pass that leaves partition sets unread (plans/2026-12-23-lstore-expiry-cost.md).
`Expiry.lean` gives the files a retained version reads, by file id. A pass deletes objects, by path, and only the
partition sets hold the paths, so skipping a set must neither hide a file to delete nor hide that
another file, in a skipped set, still needs the path.

A `Row` is one listed file: its id, its path, and the set that lists it (inline rows are in a set
that is always read). The rows are those of every table of every branch, so one file may have
several rows. `kept` tells whether a retained version reads the file, and `pinned` whether an
Iceberg export names the path.

- `deleted_iff`: a pass that reads the sets `read` deletes the paths a pass over every set
  deletes, when each skipped set holds only kept files (`Intact`), and each set that may name the
  path of an unkept file again was read (`Closed`).
- `mayShare_sound`: what `Closed` must cover, from the rule that writers keep: a commit adds a path
  the log already names only when it restores a table, which retires all the table's files in the
  same transaction (`Adds`). So of two files with one path, the later one was added by such a
  transaction (`marks`).
- `skip_correct`: the two together.
- `same_family`, `forgotten_restored`: a pass reads only the sets of the tables that share an ancestor
  with an unkept file's table, a clone's parent being its ancestor. A root forgets a dropped table,
  and so its ancestors, before its files. No table it knows shares such a file's path unless a
  restore added the file, so the pass takes only those as any table's.
- `forgotten_unread`: a pass may leave the sets of forgotten tables unread. A root forgets a table
  only after a pass deleted its files, unless an export or another branch still named them, and
  passes read the sets again when one of those is gone.

A table may also hold files outside the database (`outside`), which a pass treats as pinned: it
never deletes one (`outside_never_deleted`). Any commit may add such a path again, after a removal
or to another table, so the writers' rule covers only the paths inside.
-/
namespace Wvlet.LogCatalog.ExpirySkip

structure Row where
  id : Nat
  path : Nat
  set : Nat
deriving DecidableEq

/-- The paths a pass over `rows` deletes: listed, and named by no kept row and no export. -/
def Deleted (rows : List Row) (kept : Row → Prop) (pinned : Nat → Prop) (p : Nat) : Prop :=
  (∃ r ∈ rows, r.path = p) ∧ (∀ k ∈ rows, k.path = p → ¬ kept k) ∧ ¬ pinned p

/-- The rows of the sets that were read. -/
def seen (rows : List Row) (read : Nat → Bool) : List Row := rows.filter (fun r => read r.set)

/-- Every file of a skipped set is kept. -/
def Intact (rows : List Row) (kept : Row → Prop) (read : Nat → Bool) : Prop :=
  ∀ r ∈ rows, read r.set = false → kept r

/-- Every set that may name the path of an unkept, unpinned row that was read, was read. -/
def Closed (rows : List Row) (kept : Row → Prop) (pinned : Nat → Prop) (read : Nat → Bool)
    (mayShare : Row → Row → Prop) : Prop :=
  ∀ r ∈ seen rows read, ¬ kept r → ¬ pinned r.path →
    ∀ k ∈ rows, mayShare r k → read k.set = true

theorem deleted_iff (rows : List Row) (kept : Row → Prop) (pinned : Nat → Prop)
    (read : Nat → Bool) (mayShare : Row → Row → Prop) (hi : Intact rows kept read)
    (hc : Closed rows kept pinned read mayShare)
    (hs : ∀ r ∈ rows, ∀ k ∈ rows, ¬ pinned r.path → r.path = k.path → mayShare r k) (p : Nat) :
    Deleted (seen rows read) kept pinned p ↔ Deleted rows kept pinned p := by
  constructor
  · rintro ⟨⟨r, hr, hp⟩, hk, hx⟩
    have hr' := (List.mem_filter.mp hr).1
    refine ⟨⟨r, hr', hp⟩, ?_, hx⟩
    intro k hkm hkp
    have hx' : ¬ pinned r.path := hp ▸ hx
    have hread := hc r hr (hk r hr hp) hx' k hkm (hs r hr' k hkm hx' (hp.trans hkp.symm))
    exact hk k (List.mem_filter.mpr ⟨hkm, hread⟩) hkp
  · rintro ⟨⟨r, hr, hp⟩, hk, hx⟩
    refine ⟨⟨r, ?_, hp⟩, fun k hkm hkp => hk k (List.mem_filter.mp hkm).1 hkp, hx⟩
    refine List.mem_filter.mpr ⟨hr, ?_⟩
    cases h : read r.set with
    | true => rfl
    | false => exact absurd (hi r hr h) (hk r hr hp)

/-- Files in the order they were added, the last one first: id and path. Ids grow, and a file whose
path is named already is added by a transaction in `marks`, unless it is outside the database. -/
inductive Adds (marks outside : Nat → Prop) : List (Nat × Nat) → Prop where
  | nil : Adds marks outside []
  | add (i p : Nat) (fs : List (Nat × Nat)) (h : Adds marks outside fs) (hi : ∀ f ∈ fs, f.1 < i)
      (hp : ¬ outside p → (∃ f ∈ fs, f.2 = p) → marks i) : Adds marks outside ((i, p) :: fs)

/-- The rows that may have the path of `r`: the same file, a later one a restore added, or, when a
restore added `r`, an earlier one. -/
def MayShare (marks : Nat → Prop) (r k : Row) : Prop :=
  k.id = r.id ∨ (r.id < k.id ∧ marks k.id) ∨ (k.id < r.id ∧ marks r.id)

theorem later_marked {marks outside : Nat → Prop} {fs : List (Nat × Nat)}
    (h : Adds marks outside fs) :
    ∀ f ∈ fs, ∀ g ∈ fs, ¬ outside g.2 → f.2 = g.2 → f.1 < g.1 → marks g.1 := by
  induction h with
  | nil => intro f hf; cases hf
  | add i p fs _ hi hp ih =>
    intro f hf g hg ho he hlt
    rcases List.mem_cons.mp hf with rfl | hf' <;> rcases List.mem_cons.mp hg with rfl | hg'
    · exact absurd hlt (Nat.lt_irrefl _)
    · exact absurd (hi g hg') (Nat.lt_asymm hlt)
    · exact hp ho ⟨f, hf', he⟩
    · exact ih f hf' g hg' ho he hlt

theorem mayShare_sound {marks outside : Nat → Prop} {fs : List (Nat × Nat)}
    (h : Adds marks outside fs) (r k : Row) (hr : (r.id, r.path) ∈ fs) (hk : (k.id, k.path) ∈ fs)
    (ho : ¬ outside r.path) (he : r.path = k.path) : MayShare marks r k := by
  have ho' : ¬ outside k.path := he ▸ ho
  rcases Nat.lt_trichotomy r.id k.id with hlt | heq | hgt
  · exact Or.inr (Or.inl ⟨hlt, later_marked h _ hr _ hk ho' he hlt⟩)
  · exact Or.inl heq.symm
  · exact Or.inr (Or.inr ⟨hgt, later_marked h _ hk _ hr ho he.symm hgt⟩)

/-- Each branch has its own history after its fork, so a path two branches both name was added before
the fork, or again by a restore in each: two such files may share it whatever their order. -/
theorem mayShare_branches {marks : Nat → Prop} (r k : Row) (hr : marks r.id) (hk : marks k.id) :
    MayShare marks r k := by
  rcases Nat.lt_trichotomy r.id k.id with hlt | heq | hgt
  · exact Or.inr (Or.inl ⟨hlt, hk⟩)
  · exact Or.inl heq.symm
  · exact Or.inr (Or.inr ⟨hgt, hr⟩)

/-- A pass that reads the sets with an unkept file, and the sets `MayShare` names for those files,
deletes what a pass over every set deletes. -/
theorem skip_correct (marks outside : Nat → Prop) (fs : List (Nat × Nat))
    (h : Adds marks outside fs) (rows : List Row) (hrows : ∀ r ∈ rows, (r.id, r.path) ∈ fs)
    (kept : Row → Prop) (pinned : Nat → Prop) (ho : ∀ p, outside p → pinned p)
    (read : Nat → Bool) (hi : Intact rows kept read)
    (hc : Closed rows kept pinned read (MayShare marks)) (p : Nat) :
    Deleted (seen rows read) kept pinned p ↔ Deleted rows kept pinned p :=
  deleted_iff rows kept pinned read _ hi hc
    (fun r hr k hk hx he =>
      mayShare_sound h r k (hrows r hr) (hrows k hk) (fun o => hx (ho _ o)) he) p

/-- A file as it was added, and the table it was added to. -/
structure File where
  id : Nat
  path : Nat
  table : Nat

/-- Files in the order they were added, the last one first. A restore adds the path of a file that its
table read, so one added to the table or to an ancestor (`anc`), and is in `marks`. -/
inductive Restores (marks : Nat → Prop) (anc : Nat → Nat → Prop) : List File → Prop where
  | nil : Restores marks anc []
  | new (f : File) (fs : List File) (h : Restores marks anc fs) (hp : ∀ g ∈ fs, g.path ≠ f.path) :
      Restores marks anc (f :: fs)
  | again (f g : File) (fs : List File) (h : Restores marks anc fs) (hg : g ∈ fs)
      (hp : g.path = f.path) (ha : anc g.table f.table) (hm : marks f.id) :
      Restores marks anc (f :: fs)

/-- The files of a path descend from the table it was first added to, and restores added the others. -/
theorem origin {marks : Nat → Prop} {anc : Nat → Nat → Prop} (refl : ∀ t, anc t t)
    (trans : ∀ a b c, anc a b → anc b c → anc a c) {fs : List File}
    (h : Restores marks anc fs) :
    ∀ f ∈ fs, ∃ o, ∀ g ∈ fs, g.path = f.path → anc o g.table ∧ (g.table = o ∨ marks g.id) := by
  induction h with
  | nil => intro f hf; cases hf
  | new n fs _ hp ih =>
    intro f hf
    rcases List.mem_cons.mp hf with rfl | hf'
    · refine ⟨f.table, fun g hg he => ?_⟩
      rcases List.mem_cons.mp hg with rfl | hg'
      · exact ⟨refl _, Or.inl rfl⟩
      · exact absurd he (hp g hg')
    · obtain ⟨o, ho⟩ := ih f hf'
      refine ⟨o, fun g hg he => ?_⟩
      rcases List.mem_cons.mp hg with rfl | hg'
      · exact absurd he.symm (hp f hf')
      · exact ho g hg' he
  | again n b fs _ hb hp ha hm ih =>
    have step : ∀ f ∈ fs, f.path = n.path →
        ∃ o, ∀ g ∈ n :: fs, g.path = f.path → anc o g.table ∧ (g.table = o ∨ marks g.id) := by
      intro f hf hfn
      obtain ⟨o, ho⟩ := ih f hf
      refine ⟨o, fun g hg he => ?_⟩
      rcases List.mem_cons.mp hg with rfl | hg'
      · exact ⟨trans _ _ _ (ho b hb (hp.trans hfn.symm)).1 ha, Or.inr hm⟩
      · exact ho g hg' he
    intro f hf
    rcases List.mem_cons.mp hf with rfl | hf'
    · obtain ⟨o, ho⟩ := step b hb hp
      exact ⟨o, fun g hg he => ho g hg (he.trans hp.symm)⟩
    · by_cases hfn : f.path = n.path
      · exact step f hf' hfn
      · obtain ⟨o, ho⟩ := ih f hf'
        refine ⟨o, fun g hg he => ?_⟩
        rcases List.mem_cons.mp hg with rfl | hg'
        · exact absurd he.symm hfn
        · exact ho g hg' he

/-- The tables of two files with one path share an ancestor. -/
theorem same_family {marks : Nat → Prop} {anc : Nat → Nat → Prop} (refl : ∀ t, anc t t)
    (trans : ∀ a b c, anc a b → anc b c → anc a c) {fs : List File}
    (h : Restores marks anc fs) (r k : File) (hr : r ∈ fs) (hk : k ∈ fs) (he : r.path = k.path) :
    ∃ o, anc o r.table ∧ anc o k.table := by
  obtain ⟨o, ho⟩ := origin refl trans h r hr
  exact ⟨o, (ho r hr rfl).1, (ho k hk he.symm).1⟩

/-- A file of a table the root forgot has the path of a known table's file only when a restore added
it. A root that knows a table knows its ancestors, whose versions at the forks it keeps
(`FullRoots.lean`). `known` is of one branch, and tables here are distinct over all branches: two
branches may give one id to different tables, so an id that another branch knows tells nothing. -/
theorem forgotten_restored {marks : Nat → Prop} {anc : Nat → Nat → Prop} (refl : ∀ t, anc t t)
    (trans : ∀ a b c, anc a b → anc b c → anc a c) {fs : List File}
    (h : Restores marks anc fs) (known : Nat → Prop) (hn : ∀ o t, anc o t → known t → known o)
    (r k : File) (hr : r ∈ fs) (hk : k ∈ fs) (he : r.path = k.path) (hkt : known k.table)
    (hrt : ¬ known r.table) : marks r.id := by
  obtain ⟨o, ho⟩ := origin refl trans h r hr
  have hok := hn o _ (ho k hk he.symm).1 hkt
  rcases (ho r hr rfl).2 with heq | hm
  · exact absurd (heq ▸ hok) hrt
  · exact hm

/-- Leaving out rows that no version keeps, such as those of forgotten tables, never makes a pass
delete more: what it still deletes, a pass over all rows deletes too. -/
theorem forgotten_unread (rows : List Row) (kept : Row → Prop) (pinned : Nat → Prop)
    (left : Row → Bool) (hf : ∀ r ∈ rows, left r = true → ¬ kept r) (p : Nat)
    (h : Deleted (rows.filter (fun r => !left r)) kept pinned p) : Deleted rows kept pinned p := by
  obtain ⟨⟨r, hr, hp⟩, hk, hx⟩ := h
  refine ⟨⟨r, (List.mem_filter.mp hr).1, hp⟩, fun k hkm hkp => ?_, hx⟩
  cases hl : left k with
  | true => exact hf k hkm hl
  | false => exact hk k (List.mem_filter.mpr ⟨hkm, by simp [hl]⟩) hkp

/-- No pass deletes a file outside the database, whatever lists it and whichever sets it read. -/
theorem outside_never_deleted (outside : Nat → Prop) (rows : List Row) (kept : Row → Prop)
    (pinned : Nat → Prop) (ho : ∀ p, outside p → pinned p) (p : Nat) (h : outside p) :
    ¬ Deleted rows kept pinned p :=
  fun hd => hd.2.2 (ho p h)

end Wvlet.LogCatalog.ExpirySkip
