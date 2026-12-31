/-
Licensed under the Apache License, Version 2.0.

Large transactions, whose writes go to files instead of the log.

**Files.** A transaction writes its files, which are durable before its commit is submitted. The log
record then only names them, and the flush of its version adds them to the runs. Only a replay reads
files by their record, so a file is needed while its version isn't flushed or while it is a run.

- `needed_are_there`: these files are there after any steps, whatever is deleted between them.
- `submitted_must_stay`: deleting the file of a commit whose result isn't known loses a commit.

**The check.** It compares the files with the commits after the read version, which can be many. So
the client's thread does most of it, and the sequencer only the commits since then.

- `check_in_parts`: both parts together decide as the check of `Commit.lean`.
- `check_more`: checking more keys than were read only rejects more.
-/
import WvletFormal.Oltp.Commit

namespace Wvlet.Oltp.TxnFiles

/-- `named` has the version and the file of each large commit in the log, up to version `last`. The
runs hold the versions through `flushed`. -/
structure State where
  next : Nat
  files : List Nat
  written : List Nat
  submitted : List Nat
  last : Nat
  named : List (Nat × Nat)
  flushed : Nat
  runs : List Nat

inductive Step where
  /-- A transaction writes and syncs a new file. -/
  | write
  /-- It rolls back before its commit is submitted. -/
  | rollback (f : Nat)
  | submit (f : Nat)
  /-- The record that names f is durable in the log. -/
  | append (f : Nat)
  /-- The transaction hears whether its commit is in the log, where it can't get any more. -/
  | answer (f : Nat)
  /-- A commit without files. -/
  | small
  | flush (v : Nat)
  /-- A manifest without the run f, which a merge replaced, is on disk. -/
  | merge (f : Nat)
  | delete (f : Nat)
  /-- The process ends. No transaction of it can commit any more. -/
  | restart
deriving Repr

/-- What a deletion looks at. With `waits`, a file of a submitted commit stays. -/
def inUse (waits : Bool) (s : State) (f : Nat) : Bool :=
  s.written.contains f || (waits && s.submitted.contains f) || s.runs.contains f ||
    s.named.any fun n => s.flushed < n.1 && n.2 = f

def step (waits : Bool) (s : State) : Step → Option State
  | .write => some { s with
      next := s.next + 1, files := s.next :: s.files, written := s.next :: s.written }
  | .rollback f => some { s with written := s.written.filter (· ≠ f) }
  | .submit f => if f ∈ s.written then
      some { s with written := s.written.filter (· ≠ f), submitted := f :: s.submitted } else none
  | .append f => if f ∈ s.submitted then
      some { s with last := s.last + 1, named := (s.last + 1, f) :: s.named } else none
  | .answer f => some { s with submitted := s.submitted.filter (· ≠ f) }
  | .small => some { s with last := s.last + 1 }
  | .flush v => if s.flushed ≤ v ∧ v ≤ s.last then
      let new := s.named.filter fun n => s.flushed < n.1 && n.1 ≤ v
      some { s with flushed := v, runs := new.map (·.2) ++ s.runs } else none
  | .merge f => some { s with runs := s.runs.filter (· ≠ f) }
  | .delete f => if inUse waits s f then none else
      some { s with files := s.files.filter (· ≠ f) }
  | .restart => some { s with written := [], submitted := [] }

structure Inv (s : State) : Prop where
  waiting : ∀ f, f ∈ s.written ∨ f ∈ s.submitted → f ∈ s.files
  named : ∀ n ∈ s.named, s.flushed < n.1 → n.2 ∈ s.files
  runs : ∀ f ∈ s.runs, f ∈ s.files

theorem step_inv (s s' : State) (a : Step) (hs : Inv s) (h : step true s a = some s') : Inv s' := by
  obtain ⟨hw, hn, hr⟩ := hs
  cases a with
  | write =>
    simp only [step, Option.some.injEq] at h
    subst h
    refine ⟨fun f hf => ?_, fun n h1 h2 => List.mem_cons_of_mem _ (hn n h1 h2),
      fun f hf => List.mem_cons_of_mem _ (hr f hf)⟩
    rcases hf with hf | hf
    · rcases List.mem_cons.mp hf with rfl | hf
      · exact List.mem_cons_self
      · exact List.mem_cons_of_mem _ (hw f (Or.inl hf))
    · exact List.mem_cons_of_mem _ (hw f (Or.inr hf))
  | rollback g =>
    simp only [step, Option.some.injEq] at h
    subst h
    exact ⟨fun f h1 => hw f (h1.imp (fun h2 => (List.mem_filter.mp h2).1) id), hn, hr⟩
  | submit g =>
    simp only [step] at h
    split at h
    · next hg =>
      cases h
      refine ⟨fun f hf => ?_, hn, hr⟩
      rcases hf with hf | hf
      · exact hw f (Or.inl (List.mem_filter.mp hf).1)
      · rcases List.mem_cons.mp hf with rfl | hf
        · exact hw _ (Or.inl hg)
        · exact hw f (Or.inr hf)
    · cases h
  | append g =>
    simp only [step] at h
    split at h
    · next hg =>
      cases h
      refine ⟨hw, fun n h1 h2 => ?_, hr⟩
      rcases List.mem_cons.mp h1 with rfl | h1
      · exact hw _ (Or.inr hg)
      · exact hn n h1 h2
    · cases h
  | answer g =>
    simp only [step, Option.some.injEq] at h
    subst h
    exact ⟨fun f h1 => hw f (h1.imp id fun h2 => (List.mem_filter.mp h2).1), hn, hr⟩
  | small =>
    simp only [step, Option.some.injEq] at h
    subst h
    exact ⟨hw, hn, hr⟩
  | flush v =>
    simp only [step] at h
    split at h
    · next hv =>
      cases h
      refine ⟨hw, fun n h1 h2 => hn n h1 (by simp only at h2; omega), fun f h1 => ?_⟩
      rcases List.mem_append.mp h1 with h1 | h1
      · obtain ⟨n, h2, rfl⟩ := List.mem_map.mp h1
        have h3 := List.mem_filter.mp h2
        simp only [Bool.and_eq_true, decide_eq_true_eq] at h3
        exact hn n h3.1 h3.2.1
      · exact hr f h1
    · cases h
  | merge g =>
    simp only [step, Option.some.injEq] at h
    subst h
    exact ⟨hw, hn, fun f hf => hr f (List.mem_filter.mp hf).1⟩
  | delete g =>
    simp only [step] at h
    split at h
    · cases h
    · next hu =>
      cases h
      simp only [inUse, Bool.true_and, Bool.or_eq_true, List.any_eq_true, Bool.and_eq_true,
        decide_eq_true_eq, List.contains_iff_mem, not_or, not_exists, not_and] at hu
      obtain ⟨⟨⟨u1, u2⟩, u3⟩, u4⟩ := hu
      have keep : ∀ f, f ∈ s.files → f ≠ g → f ∈ s.files.filter (· ≠ g) :=
        fun f h1 h2 => List.mem_filter.mpr ⟨h1, by simpa using h2⟩
      refine ⟨fun f h1 => keep f (hw f h1) ?_, fun n h1 h2 => keep _ (hn n h1 h2) (u4 n h1 h2),
        fun f h1 => keep f (hr f h1) ?_⟩
      · rintro rfl
        exact h1.elim u1 u2
      · rintro rfl
        exact u3 h1
  | restart =>
    simp only [step, Option.some.injEq] at h
    subst h
    exact ⟨by simp, hn, hr⟩

/-- Runs steps in order; a step that does not apply leaves the state as it was. -/
def run (waits : Bool) (s : State) : List Step → State
  | [] => s
  | a :: rest => run waits ((step waits s a).getD s) rest

theorem run_inv (s : State) (as : List Step) (hs : Inv s) : Inv (run true s as) := by
  induction as generalizing s with
  | nil => exact hs
  | cons a rest ih =>
    apply ih
    cases h : step true s a with
    | none => exact hs
    | some s' => exact step_inv s s' a hs h

def init : State := ⟨0, [], [], [], 0, [], 0, []⟩

theorem init_inv : Inv init := by constructor <;> simp [init]

/-- After any steps, the file of each record that a replay would read, and of each run, is there. -/
theorem needed_are_there (as : List Step) :
    let s := run true init as
    (∀ n ∈ s.named, s.flushed < n.1 → n.2 ∈ s.files) ∧ ∀ f ∈ s.runs, f ∈ s.files :=
  let h := run_inv init as init_inv
  ⟨h.named, h.runs⟩

/-- A commit whose append is slow is given up, its file goes, and then its record lands. -/
theorem submitted_must_stay :
    let s := run false init [.write, .submit 0, .delete 0, .append 0]
    s.named = [(1, 0)] ∧ s.files = [] := by decide

variable {K V : Type}

/-- The commits up to m, checked beforehand, and those after m, checked in turn. -/
theorem check_in_parts (log : List (Writes K V)) (rv m : Nat) (h : rv ≤ m) (p : K → Bool) :
    conflict log rv p = (conflict (log.take m) rv p || conflict log m p) := by
  have hs : log.drop rv = (log.take m).drop rv ++ log.drop m := by
    conv => lhs; rw [← List.take_append_drop m log]
    rw [List.drop_append]
    by_cases hm : m ≤ log.length
    · rw [List.length_take, Nat.min_eq_left hm, Nat.sub_eq_zero_of_le h, List.drop_zero]
    · rw [List.drop_eq_nil_of_le (by omega : log.length ≤ m)]
      simp
  simp only [conflict, hs, List.any_append]

theorem check_more (log : List (Writes K V)) (rv : Nat) (p q : K → Bool)
    (h : ∀ k, p k = true → q k = true) (hq : conflict log rv q = false) :
    conflict log rv p = false := by
  simp only [conflict, List.any_eq_false] at *
  intro ws hws hp
  apply hq ws hws
  simp only [List.any_eq_true] at *
  obtain ⟨w, h1, h2⟩ := hp
  exact ⟨w, h1, h _ h2⟩

end Wvlet.Oltp.TxnFiles
