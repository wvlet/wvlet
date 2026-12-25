/-
Licensed under the Apache License, Version 2.0.

Index segments of L-Store data files (plans/2026-12-24-text-index-segments.md). A segment is a file
derived from one data file under some settings (the indexed columns, the tokenizer, versions), and
its name holds the data file's path and the settings. Nothing in the log names segments, so a read
may find any subset of them.

A data file's path always has the same content, since an attempt id names the files of one attempt
only and a restore names a path again without writing it: `content` is a function of the path.

- `read_eq_scan`: when every segment is what its name says (`Sound`), a search that takes the
  segments it finds and scans the other files gives the rows and the scores of the scan, for any
  subset of segments. The statistics are summed over all files before any row is scored.
- `put_sound`, `drop_sound`: builders (also late ones, and ones under other settings) and any
  deletion keep the segments sound, so no order of builds, writes, and deletions makes a read wrong.
- `collect_gone`: a pass that lists the segments before the data files deletes only segments of
  files that no read finds any more. `data_first_loses`: in the other order it may delete the
  segment of a live file. `collect_gone_shared`: the same holds for a footer index, which many data
  files share.
- `put_other`: a build under other settings leaves the segments of an index as they are, so the
  indexes of one table don't affect each other.
- `declare_keeps`, `undeclare_keeps`: declaring or dropping one index of a table keeps the
  declarations of the others, those that this build can't read included.
- `sweep_keeps`: a pass deletes no segment of an index that a table declares, whether or not the
  build can read the declaration. A build from before a table could declare several indexes reads a
  list of them as one it can't read.
-/
namespace Wvlet.LogCatalog.IndexSegments

section Reads

variable {Path Content Settings Seg Row Score : Type}

/-- The segments in the store, by name. -/
abbrev Segments (Path Settings Seg : Type) := Path → Settings → Option Seg

/-- Every segment is the index of its data file's content under its settings. -/
def Sound (content : Path → Content) (index : Settings → Content → Seg)
    (segs : Segments Path Settings Seg) : Prop :=
  ∀ p s g, segs p s = some g → g = index s (content p)

/-- What a search takes from a file: `ofSeg` of its segment if there is one, else `ofScan`. -/
def source {A : Type} (content : Path → Content) (segs : Segments Path Settings Seg) (s : Settings)
    (ofSeg : Seg → A) (ofScan : Content → A) (p : Path) : A :=
  match segs p s with
  | some g => ofSeg g
  | none => ofScan (content p)

theorem source_eq {A : Type} (content : Path → Content) (index : Settings → Content → Seg)
    (segs : Segments Path Settings Seg) (h : Sound content index segs) (s : Settings)
    (ofSeg : Seg → A) (ofScan : Content → A) (hi : ∀ c, ofSeg (index s c) = ofScan c) (p : Path) :
    source content segs s ofSeg ofScan p = ofScan (content p) := by
  unfold source
  split
  · next g hg => rw [h p s g hg, hi]
  · rfl

/-- A search over the files of a version: a file gives its part of the statistics and, once those
are summed, its matching rows with their scores. The live rows of a file (those no delete file
hides) are a part of what it gives. -/
def search (files : List Path) (stats : Path → Nat) (rows : Path → Nat → List (Row × Score)) :
    List (Row × Score) :=
  let total := (files.map stats).sum
  files.flatMap (fun p => rows p total)

theorem read_eq_scan (content : Path → Content) (index : Settings → Content → Seg)
    (segs : Segments Path Settings Seg) (h : Sound content index segs) (s : Settings)
    (segStats : Path → Seg → Nat) (scanStats : Path → Content → Nat)
    (segRows : Path → Seg → Nat → List (Row × Score))
    (scanRows : Path → Content → Nat → List (Row × Score))
    (hs : ∀ p c, segStats p (index s c) = scanStats p c)
    (hr : ∀ p c, segRows p (index s c) = scanRows p c) (files : List Path) :
    search files (fun p => source content segs s (segStats p) (scanStats p) p)
        (fun p => source content segs s (segRows p) (scanRows p) p)
      = search files (fun p => scanStats p (content p)) (fun p => scanRows p (content p)) := by
  have h1 : (fun p => source content segs s (segStats p) (scanStats p) p)
      = fun p => scanStats p (content p) :=
    funext fun p => source_eq content index segs h s _ _ (hs p) p
  have h2 : (fun p => source content segs s (segRows p) (scanRows p) p)
      = fun p => scanRows p (content p) :=
    funext fun p => source_eq content index segs h s _ _ (hr p) p
  rw [h1, h2]

/-- A builder puts the index of the content it read, at any time after it read it. -/
def put [DecidableEq Path] [DecidableEq Settings] (segs : Segments Path Settings Seg)
    (p : Path) (s : Settings) (g : Seg) : Segments Path Settings Seg :=
  fun q t => if q = p ∧ t = s then some g else segs q t

theorem put_sound [DecidableEq Path] [DecidableEq Settings] (content : Path → Content)
    (index : Settings → Content → Seg) (segs : Segments Path Settings Seg)
    (h : Sound content index segs) (p : Path) (s : Settings) :
    Sound content index (put segs p s (index s (content p))) := by
  intro q t g hg
  unfold put at hg
  split at hg
  · next e => obtain ⟨rfl, rfl⟩ := e; exact (Option.some.inj hg).symm
  · exact h q t g hg

/-- Deleting any segments. -/
def drop (segs : Segments Path Settings Seg) (gone : Path → Settings → Bool) :
    Segments Path Settings Seg :=
  fun p s => if gone p s then none else segs p s

theorem drop_sound (content : Path → Content) (index : Settings → Content → Seg)
    (segs : Segments Path Settings Seg) (h : Sound content index segs)
    (gone : Path → Settings → Bool) : Sound content index (drop segs gone) := by
  intro p s g hg
  unfold drop at hg
  split at hg
  · cases hg
  · exact h p s g hg

/-- Another index of the table, built at any time, changes nothing for this one. -/
theorem put_other [DecidableEq Path] [DecidableEq Settings] (segs : Segments Path Settings Seg)
    (p q : Path) (s t : Settings) (g : Seg) (h : t ≠ s) : put segs p s g q t = segs q t := by
  simp [put, h]

end Reads

section Declarations

variable {Path Settings Seg : Type} [DecidableEq Settings]

/-- Declares `s` as one more index of a table that declares `d`. -/
def declare (d : List Settings) (s : Settings) : List Settings :=
  if s ∈ d then d else d ++ [s]

theorem declare_mem (d : List Settings) (s : Settings) : s ∈ declare d s := by
  unfold declare
  split <;> simp_all

theorem declare_keeps (d : List Settings) (s t : Settings) (h : t ∈ d) : t ∈ declare d s := by
  unfold declare
  split <;> simp_all

/-- Drops the indexes that `gone` picks among those that the build can read. -/
def undeclare (reads gone : Settings → Bool) (d : List Settings) : List Settings :=
  d.filter (fun s => !(reads s && gone s))

omit [DecidableEq Settings] in
theorem undeclare_keeps (reads gone : Settings → Bool) (d : List Settings) (t : Settings)
    (h : t ∈ d) (other : reads t = false ∨ gone t = false) : t ∈ undeclare reads gone d := by
  simp only [undeclare, List.mem_filter]
  refine ⟨h, ?_⟩
  rcases other with e | e <;> simp [e]

/-- A pass over the declarations of all tables. With one that the build can't read it deletes no
segment, and else those that no table declares. -/
def sweep (reads : Settings → Bool) (tables : List (List Settings))
    (segs : Segments Path Settings Seg) : Segments Path Settings Seg :=
  drop segs (fun _ s => tables.all (·.all reads) && !(tables.any (·.contains s)))

theorem sweep_keeps (reads : Settings → Bool) (tables : List (List Settings))
    (segs : Segments Path Settings Seg) (d : List Settings) (hd : d ∈ tables) (s : Settings)
    (hs : s ∈ d) (p : Path) : sweep reads tables segs p s = segs p s := by
  have h : tables.any (·.contains s) = true :=
    List.any_eq_true.mpr ⟨d, hd, by simpa using hs⟩
  simp only [sweep, drop, h, Bool.not_true, Bool.and_false, Bool.false_eq_true, ite_false]

theorem sweep_unread (reads : Settings → Bool) (tables : List (List Settings))
    (segs : Segments Path Settings Seg) (d : List Settings) (hd : d ∈ tables) (s : Settings)
    (hs : s ∈ d) (hr : reads s = false) : sweep reads tables segs = segs := by
  have h : tables.all (·.all reads) = false := by
    rw [List.all_eq_false]
    refine ⟨d, hd, ?_⟩
    simp only [Bool.not_eq_true, List.all_eq_false]
    exact ⟨s, hs, by simp [hr]⟩
  funext p t
  simp only [sweep, drop, h, Bool.false_and, Bool.false_eq_true, ite_false]

end Declarations

/-- The life of a data file: when it was put, and when it was deleted, if it was. -/
structure Life where
  written : Nat
  deleted : Option Nat

def Life.present (l : Life) (t : Nat) : Prop := l.written ≤ t ∧ ∀ d, l.deleted = some d → t < d

/-- A builder read the file at `read` and put its segment at `built`. -/
def Built (l : Life) (read built : Nat) : Prop := l.present read ∧ read ≤ built

theorem collect_gone (l : Life) (read built segsListed dataListed : Nat) (hb : Built l read built)
    (h1 : built ≤ segsListed) (h2 : segsListed ≤ dataListed) (hm : ¬ l.present dataListed) :
    ∀ t, dataListed ≤ t → ¬ l.present t := by
  intro t ht hp
  apply hm
  refine ⟨?_, fun d hd => Nat.lt_of_le_of_lt ht (hp.2 d hd)⟩
  have := hb.1.1
  have := hb.2
  omega

/-- A footer index is shared by the files that one attempt added to a table, all put before it. When
none of them is listed after the index was, no read finds one of them any more. -/
theorem collect_gone_shared (files : List Life) (built indexListed dataListed : Nat)
    (hb : ∀ l ∈ files, l.written ≤ built) (h1 : built ≤ indexListed)
    (h2 : indexListed ≤ dataListed) (hm : ∀ l ∈ files, ¬ l.present dataListed) :
    ∀ l ∈ files, ∀ t, dataListed ≤ t → ¬ l.present t := by
  intro l hl t ht hp
  have hw := hb l hl
  exact hm l hl ⟨by omega, fun d hd => Nat.lt_of_le_of_lt ht (hp.2 d hd)⟩

theorem data_first_loses : ∃ (l : Life) (read built segsListed dataListed : Nat),
    Built l read built ∧ built ≤ segsListed ∧ dataListed ≤ segsListed ∧
      ¬ l.present dataListed ∧ l.present segsListed := by
  refine ⟨⟨2, none⟩, 2, 3, 4, 1, ⟨⟨by simp, by simp⟩, by simp⟩, by simp, by simp, ?_, ?_⟩
  · intro h; have := h.1; simp at this
  · exact ⟨by simp, by simp⟩

end Wvlet.LogCatalog.IndexSegments
