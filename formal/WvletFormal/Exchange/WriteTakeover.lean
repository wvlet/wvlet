/-
Licensed under the Apache License, Version 2.0.

A durable distributed write whose coordinator is replaced (`design/distributed.md`, Distributed
writes). `Write.lean` is one coordinator's side; here any number of them may work on the write, as
one that was paused can go on after another took over.

- A task's commit is a marker in the exchange store with the attempt and its files. The first wins.
- Whether the write is published is decided once, by a record that only the first writer creates:
  `publish` with the target's version, once every task committed, or `fail`.
- After `publish`, any coordinator may send the commit at any time, and as often as it likes. The
  target takes the commit of a write id once. A replace lands only on the recorded version.
- A cleanup goes by the record and the target, never by what its coordinator did itself.

A coordinator that stops is not a step: it keeps nothing that the others need.
Not modeled: a target that refuses a commit for another reason than its version (the table was
dropped) and takes the same one later, which targets rule out by comparing the table's identity.
-/
import WvletFormal.Exchange.Write

namespace Wvlet.Exchange.WriteTakeover

open Wvlet.Exchange.Recovery (markerOf markerOf_append_none)
open Wvlet.Exchange.Write (Mode File Commit)

structure Config where
  tasks : Nat
  mode : Mode
  /-- Publishing or failing is decided by a record that only its first writer creates. -/
  recorded : Bool := true
  /-- The target takes the commit of a write id once. -/
  dedupes : Bool := true
  deriving DecidableEq, Repr

inductive Decision where
  | publish (base : Nat)
  | fail
  deriving DecidableEq, Repr

structure Sys where
  /-- (task, (attempt, number of files)) of the committed attempts. -/
  markers : List (Nat × (Nat × Nat))
  store : List File
  decision : Option Decision
  log : List Commit
  deriving DecidableEq, Repr

def Sys.init : Sys := ⟨[], [], none, []⟩

def Sys.marker (s : Sys) (t : Nat) : Option (Nat × Nat) := markerOf s.markers t

def Sys.manifest (c : Config) (s : Sys) : List File :=
  (List.range c.tasks).flatMap fun t =>
    match s.marker t with
    | some m => (List.range m.2).map (File.mk t m.1)
    | none => []

def Sys.landed (s : Sys) : Bool := s.log.any Commit.isMine

def Sys.allCommitted (c : Config) (s : Sys) : Bool :=
  (List.range c.tasks).all fun t => (s.marker t).isSome

/-- The commit can't land anymore, whoever sends it. -/
def Sys.refused (c : Config) (s : Sys) : Bool :=
  match s.decision with
  | some .fail => true
  | some (.publish b) => !s.landed && c.mode = .replace && s.log.length ≠ b
  | none => false

def Sys.keeps (c : Config) (s : Sys) (f : File) : Bool :=
  if s.refused c then false
  else if s.landed then (s.manifest c).contains f
  else true

inductive Event where
  /-- An attempt writes a file. -/
  | write (f : File)
  /-- Attempt `a` of task `t` commits with the `n` files it wrote. -/
  | commit (t a n : Nat)
  /-- A coordinator that saw every task's commit wants to publish. -/
  | publish
  /-- A coordinator gives the write up. -/
  | fail
  /-- A coordinator that read `publish` sends the commit. -/
  | send
  | other (replaces : Bool)
  | cleanup
  deriving DecidableEq, Repr

def Event.apply (c : Config) (e : Event) (s : Sys) : Bool × Sys :=
  match e with
  | .write f => (true, { s with store := s.store ++ [f] })
  | .commit t a n =>
    if t < c.tasks ∧ s.marker t = none ∧ (List.range n).all (fun k => s.store.contains ⟨t, a, k⟩) then
      (true, { s with markers := s.markers ++ [(t, (a, n))] })
    else (false, s)
  | .publish =>
    if s.allCommitted c = true ∧ (s.decision = none ∨ c.recorded = false) then
      (true, { s with decision := some (.publish s.log.length) })
    else (false, s)
  | .fail =>
    if s.decision = none ∨ c.recorded = false then (true, { s with decision := some .fail })
    else (false, s)
  | .send =>
    match s.decision with
    | some (.publish b) =>
      if c.dedupes = true ∧ s.landed = true then (true, s)
      else if c.mode = .replace ∧ s.log.length ≠ b then (false, s)
      else (true, { s with log := s.log ++ [.mine (s.manifest c)] })
    | _ => (false, s)
  | .other r => (true, { s with log := s.log ++ [.other r] })
  | .cleanup => (true, { s with store := s.store.filter (s.keeps c) })

def Event.step (c : Config) (e : Event) (s : Sys) : Sys := (e.apply c s).2

def run (c : Config) (events : List Event) : Sys := events.foldl (fun s e => e.step c s) Sys.init

inductive Reachable (c : Config) : Sys → Prop where
  | init : Reachable c Sys.init
  | step {s : Sys} (e : Event) : Reachable c s → Reachable c (e.step c s)

def Config.Shipping (c : Config) : Prop := c.recorded = true ∧ c.dedupes = true

/-! ## The invariant -/

theorem mem_manifest {c : Config} {s : Sys} {f : File} :
    f ∈ s.manifest c ↔
      f.task < c.tasks ∧ ∃ n, s.marker f.task = some (f.attempt, n) ∧ f.part < n := by
  simp only [Sys.manifest, List.mem_flatMap, List.mem_range]
  constructor
  · rintro ⟨t, ht, hf⟩
    cases hm : s.marker t with
    | none => simp [hm] at hf
    | some m =>
      simp only [hm, List.mem_map, List.mem_range] at hf
      obtain ⟨k, hk, rfl⟩ := hf
      exact ⟨ht, m.2, hm, hk⟩
  · rintro ⟨ht, n, hm, hk⟩
    refine ⟨f.task, ht, ?_⟩
    simp only [hm, List.mem_map, List.mem_range]
    exact ⟨f.part, hk, rfl⟩

theorem not_landed_iff {s : Sys} : s.landed = false ↔ s.log.countP Commit.isMine = 0 := by
  simp [Sys.landed, List.countP_eq_zero]

structure Inv (c : Config) (s : Sys) : Prop where
  decided : ∀ b, s.decision = some (.publish b) → s.allCommitted c = true ∧ b ≤ s.log.length
  /-- Until the write is refused, the files it names or would name are there. -/
  stored : s.refused c = false → ∀ f ∈ s.manifest c, f ∈ s.store
  mine : ∀ fs, .mine fs ∈ s.log → (∃ b, s.decision = some (.publish b)) ∧ fs = s.manifest c
  once : s.log.countP Commit.isMine ≤ 1
  based : c.mode = .replace → ∀ (i : Nat) fs, s.log[i]? = some (.mine fs) →
    s.decision = some (.publish i)

theorem Inv.init (c : Config) : Inv c Sys.init := by
  constructor <;> simp [Sys.init, Sys.manifest, Sys.marker, markerOf]

theorem Inv.unlanded {c : Config} {s : Sys} (h : Inv c s)
    (hd : ∀ b, s.decision ≠ some (.publish b)) : s.landed = false := by
  rw [Bool.eq_false_iff]
  intro hl
  simp only [Sys.landed, List.any_eq_true] at hl
  obtain ⟨x, hx, hm⟩ := hl
  cases x with
  | mine fs => obtain ⟨⟨b, hb⟩, _⟩ := h.mine fs hx; exact hd b hb
  | other => simp [Commit.isMine] at hm

theorem Inv.step {c : Config} (hc : c.Shipping) {s : Sys} (e : Event) (h : Inv c s) :
    Inv c (e.step c s) := by
  obtain ⟨hrec, hded⟩ := hc
  cases e with
  | write f =>
    exact { h with stored := fun hr g hg => List.mem_append_left _ (h.stored hr g hg) }
  | commit t a n =>
    simp only [Event.step, Event.apply]
    split
    · next hw =>
      obtain ⟨ht, hnone, hfiles⟩ := hw
      -- A task without a commit: nothing is decided to be published yet
      have hd : ∀ b, s.decision ≠ some (.publish b) := by
        intro b hb
        have := List.all_eq_true.mp (h.decided b hb).1 t (List.mem_range.mpr ht)
        simp [hnone] at this
      have hl := h.unlanded hd
      refine { h with decided := ?_, stored := ?_, mine := ?_ }
      · intro b hb; exact absurd hb (hd b)
      · intro hr f hf
        rw [mem_manifest] at hf
        obtain ⟨htf, m, hm, hk⟩ := hf
        simp only [Sys.marker] at hm hnone
        rw [markerOf_append_none _ _ _ _ hnone] at hm
        by_cases he : f.task = t
        · simp [he] at hm
          obtain ⟨ha, hn⟩ := hm
          have := List.all_eq_true.mp hfiles f.part (List.mem_range.mpr (hn ▸ hk))
          rw [List.contains_iff_mem] at this
          have hfe : f = ⟨t, a, f.part⟩ := by cases f; simp_all
          rw [hfe]; exact this
        · refine h.stored hr f (mem_manifest.mpr ⟨htf, m, ?_, hk⟩)
          simpa [Sys.marker, he] using hm
      · intro fs hfs
        obtain ⟨⟨b, hb⟩, _⟩ := h.mine fs hfs
        exact absurd hb (hd b)
    · exact h
  | publish =>
    simp only [Event.step, Event.apply, hrec, Bool.true_eq_false, or_false]
    split
    · next hw =>
      have hl := h.unlanded (by simp [hw.2])
      have hnm : ∀ fs, Commit.mine fs ∉ s.log := by
        intro fs hfs; obtain ⟨⟨b, hb⟩, _⟩ := h.mine fs hfs; simp [hw.2] at hb
      exact {
        decided := by intro b hb; simp at hb; subst hb; exact ⟨hw.1, Nat.le_refl _⟩
        stored := fun _ => h.stored (by simp [Sys.refused, hw.2])
        mine := fun fs hfs => absurd hfs (hnm fs)
        once := h.once
        based := fun _ i fs hi => absurd (List.mem_of_getElem? hi) (hnm fs) }
    · exact h
  | fail =>
    simp only [Event.step, Event.apply, hrec, Bool.true_eq_false, or_false]
    split
    · next hw =>
      have hnm : ∀ fs, Commit.mine fs ∉ s.log := by
        intro fs hfs; obtain ⟨⟨b, hb⟩, _⟩ := h.mine fs hfs; simp [hw] at hb
      exact {
        decided := by intro b hb; simp at hb
        stored := by intro hr; simp [Sys.refused] at hr
        mine := fun fs hfs => absurd hfs (hnm fs)
        once := h.once
        based := fun _ i fs hi => absurd (List.mem_of_getElem? hi) (hnm fs) }
    · exact h
  | send =>
    simp only [Event.step, Event.apply]
    split
    · next b hb =>
      split
      · exact h
      · next hl =>
        split
        · exact h
        · next hv =>
          have hl : s.landed = false := by simpa [hded] using hl
          have hnm : ∀ fs, Commit.mine fs ∉ s.log := by
            intro fs hfs
            have : s.landed = true := List.any_eq_true.mpr ⟨_, hfs, rfl⟩
            simp [hl] at this
          have hr : s.refused c = false := by
            simp only [Sys.refused, hb, hl]
            simp only [not_and, Decidable.not_not] at hv
            by_cases hm : c.mode = .replace <;> simp [hm, hv]
          exact {
            decided := by
              intro b' hb'
              obtain ⟨h1, h2⟩ := h.decided b' hb'
              exact ⟨h1, by simp; omega⟩
            stored := fun _ => h.stored hr
            mine := by
              intro fs hfs
              simp only [List.mem_append, List.mem_singleton, Commit.mine.injEq] at hfs
              rcases hfs with hfs | rfl
              · exact absurd hfs (hnm fs)
              · exact ⟨⟨b, hb⟩, rfl⟩
            once := by
              simp [List.countP_append, not_landed_iff.mp hl, Commit.isMine]
            based := by
              intro hm i fs hi
              simp only [List.getElem?_append] at hi
              split at hi
              · exact absurd (List.mem_of_getElem? hi) (hnm fs)
              · next hge =>
                rw [List.getElem?_singleton] at hi
                split at hi
                · next h0 =>
                  have hlen : s.log.length = b := by simpa [hm] using hv
                  have : i = b := by omega
                  rw [this]; exact hb
                · cases hi }
    · exact h
  | other r =>
    have hl : ({ s with log := s.log ++ [.other r] } : Sys).landed = s.landed := by
      simp [Sys.landed, Commit.isMine]
    exact {
      decided := by
        intro b hb
        obtain ⟨h1, h2⟩ := h.decided b hb
        exact ⟨h1, by simp [Event.step, Event.apply]; omega⟩
      stored := by
        intro hr
        refine h.stored ?_
        simp only [Event.step, Event.apply, Sys.refused] at hr ⊢
        cases hd : s.decision with
        | none => rfl
        | some d =>
          cases d with
          | fail => simp [hd] at hr
          | publish b =>
            obtain ⟨_, hle⟩ := h.decided b hd
            simp only
            by_cases hm : c.mode = .replace
            · cases hs : s.landed with
              | true => simp
              | false =>
                rw [hs] at hl
                rw [hd] at hl hr
                simp only [hl, hm, List.length_append, List.length_singleton] at hr
                simp at hr
                omega
            · simp [hm]
      mine := by
        intro fs hfs
        simp only [Event.step, Event.apply, List.mem_append, List.mem_singleton,
          reduceCtorEq, or_false] at hfs
        exact h.mine fs hfs
      once := by
        simpa [Event.step, Event.apply, List.countP_append, Commit.isMine] using h.once
      based := by
        intro hm i fs hi
        simp only [Event.step, Event.apply, List.getElem?_append] at hi
        split at hi
        · exact h.based hm i fs hi
        · rw [List.getElem?_singleton] at hi
          split at hi <;> simp at hi }
  | cleanup =>
    exact { h with
      stored := by
        intro hr f hf
        have hr' : s.refused c = false := hr
        have hf' : f ∈ s.manifest c := hf
        refine List.mem_filter.mpr ⟨h.stored hr' f hf', ?_⟩
        simp only [Sys.keeps, hr', Bool.false_eq_true, ite_false]
        split
        · exact List.contains_iff_mem.mpr hf'
        · rfl }

/-! ## Guarantees -/

variable {c : Config} {s : Sys}

theorem Reachable.inv (hc : c.Shipping) (h : Reachable c s) : Inv c s := by
  induction h with
  | init => exact Inv.init c
  | step e _ ih => exact ih.step hc e

/-- The target takes the write at most once, however many coordinators send it. -/
theorem at_most_once (hc : c.Shipping) (h : Reachable c s) :
    s.log.countP Commit.isMine ≤ 1 := (h.inv hc).once

/-- The commit names the files of the committed attempts, one per task, whoever sent it. -/
theorem names_committed (hc : c.Shipping) (h : Reachable c s) {fs : List File}
    (hm : .mine fs ∈ s.log) : s.allCommitted c = true ∧ fs = s.manifest c := by
  obtain ⟨⟨b, hb⟩, he⟩ := (h.inv hc).mine fs hm
  exact ⟨((h.inv hc).decided b hb).1, he⟩

/-- A landed write isn't refused. -/
theorem landed_not_refused (hc : c.Shipping) (h : Reachable c s) (hl : s.landed = true) :
    s.refused c = false := by
  cases hd : s.decision with
  | none => simp [Sys.refused, hd]
  | some d =>
    cases d with
    | publish b => simp [Sys.refused, hd, hl]
    | fail => have := (h.inv hc).unlanded (by simp [hd]); simp [this] at hl

/-- Every file the target's readers open stays there, whichever coordinator cleans up. -/
theorem committed_readable (hc : c.Shipping) (h : Reachable c s) {fs : List File}
    (hm : .mine fs ∈ s.log) : ∀ f ∈ fs, f ∈ s.store := by
  have hl : s.landed = true := List.any_eq_true.mpr ⟨_, hm, rfl⟩
  rw [(names_committed hc h hm).2]
  exact (h.inv hc).stored (landed_not_refused hc h hl)

/-- What one coordinator reports as failed stays so: no other one publishes it later. -/
theorem refused_stable (hc : c.Shipping) (h : Reachable c s) (hr : s.refused c = true) (e : Event) :
    (e.step c s).refused c = true := by
  have hi := h.inv hc
  obtain ⟨hrec, hded⟩ := hc
  cases hd : s.decision with
  | none => simp [Sys.refused, hd] at hr
  | some d =>
    cases d with
    | fail =>
      cases e <;> simp only [Event.step, Event.apply, hd, hrec] <;> (try split) <;>
        simp_all [Sys.refused]
    | publish b =>
      obtain ⟨_, hle⟩ := hi.decided b hd
      have hr0 := hr
      simp only [Sys.refused, hd, Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at hr
      obtain ⟨⟨hl, hm⟩, hne⟩ := hr
      cases e with
      | other r =>
        have hl' : ({ s with log := s.log ++ [.other r] } : Sys).landed = false := by
          simpa [Sys.landed, Commit.isMine] using hl
        simp only [Event.step, Event.apply, Sys.refused]
        rw [hd] at hl' ⊢
        rw [hl']
        simp only [hm, List.length_append, List.length_singleton]
        simp
        omega
      | send => simp [Event.step, Event.apply, hd, hded, hl, hm, hne, hr0]
      | publish => simp [Event.step, Event.apply, hd, hrec, hr0]
      | fail => simp [Event.step, Event.apply, hd, hrec, hr0]
      | commit t a n => simp only [Event.step, Event.apply]; split <;> exact hr0
      | write f => exact hr0
      | cleanup => exact hr0

/-- A replace lands on the version read when it was decided to publish. -/
theorem replace_sees_base (hc : c.Shipping) (h : Reachable c s) (hm : c.mode = .replace)
    {i : Nat} {fs : List File} (hi : s.log[i]? = some (.mine fs)) :
    s.decision = some (.publish i) := (h.inv hc).based hm i fs hi

/-! ## Necessity: each rule is needed -/

namespace Necessity

def append1 : Config := { tasks := 1, mode := .append }

/-- Two coordinators send the commit. -/
def twoSends : List Event := [.write ⟨0, 0, 0⟩, .commit 0 0 1, .publish, .send, .send]

theorem shipping_once : (run append1 twoSends).log = [.mine [⟨0, 0, 0⟩]] := by decide

theorem without_dedupe_twice :
    (run { append1 with dedupes := false } twoSends).log =
      [.mine [⟨0, 0, 0⟩], .mine [⟨0, 0, 0⟩]] := by decide

/-- One coordinator publishes. Another one, that took over, gives the write up and cleans up. -/
def failMeanwhile : List Event :=
  [.write ⟨0, 0, 0⟩, .commit 0 0 1, .publish, .send, .fail, .cleanup]

theorem shipping_keeps_files :
    (run append1 failMeanwhile).log = [.mine [⟨0, 0, 0⟩]] ∧
      (run append1 failMeanwhile).store = [⟨0, 0, 0⟩] := by decide

theorem without_record_loses_files :
    (run { append1 with recorded := false } failMeanwhile).log = [.mine [⟨0, 0, 0⟩]] ∧
      (run { append1 with recorded := false } failMeanwhile).store = [] := by decide

end Necessity

end Wvlet.Exchange.WriteTakeover
