/-
Licensed under the Apache License, Version 2.0.

The files of large transactions on shared storage, over the claims of `SharedCheckpoints.lean`.

A writer uploads the files of a transaction before the append, and the log record names them. The
next writer opens from the last checkpoint and replays the records after it, so it needs their files,
too. A checkpoint that covers a record needs only its own runs, which may be the same files.

So a writer keeps what its last claim names, the files of the records after that checkpoint, and those
of commits whose result it doesn't know. It deletes the rest of its own epoch and of older ones.

- `needed_are_there`: the next writer finds every object that it needs, whatever older writers do.
- `unknown_must_stay`: without the last rule, a replaced writer loses a commit that is in the log.
- `log_must_stay`: a collector that looks only at checkpoints loses a commit.
-/
import WvletFormal.Oltp.SharedCheckpoints

namespace Wvlet.Oltp.SharedTxn

open Wvlet.Oltp.Shared (Obj)

/-- What writer e knows: the objects of the checkpoints that it named, the files of the records after
the last of them, and the files of its commits that aren't answered. -/
structure View where
  ckpt : List Obj
  after : List Obj
  pending : List Obj

/-- `ckpt` and `after` are the truth: the last claim, and the log after its newest checkpoint. -/
structure State where
  latest : Nat
  ckpt : List Obj
  after : List Obj
  view : Nat → View
  objs : List Obj

inductive Step where
  /-- Another writer takes the next claim, opens the checkpoint, and replays the log. -/
  | takeover
  /-- Writer e uploads a file or a run. -/
  | upload (e k : Nat)
  /-- The log has a record of writer e that names x. -/
  | append (e : Nat) (x : Obj)
  /-- Writer e hears that its commit with x is in the log. -/
  | publish (e : Nat) (x : Obj)
  /-- Writer e rejects its commit with x before the log gets it. -/
  | reject (e : Nat) (x : Obj)
  /-- Writer e names checkpoints with the objects `ck`. The newest covers the records of `covered`. -/
  | claim (e : Nat) (ck covered : List Obj)
  | delete (e : Nat) (x : Obj)
deriving Repr

def set (s : State) (e : Nat) (v : View) : Nat → View := fun e' => if e' = e then v else s.view e'

/-- What a deletion looks at, by the rules that the two counterexamples leave out. -/
def keeps (log unknown : Bool) (v : View) (x : Obj) : Prop :=
  x ∈ v.ckpt ∨ (log = true ∧ x ∈ v.after) ∨ (unknown = true ∧ x ∈ v.pending)

instance (l u : Bool) (v : View) (x : Obj) : Decidable (keeps l u v x) :=
  inferInstanceAs (Decidable (_ ∨ (l = true ∧ _) ∨ (u = true ∧ _)))

def step (log unknown : Bool) (s : State) : Step → Option State
  | .takeover =>
    some { s with latest := s.latest + 1, view := set s (s.latest + 1) ⟨s.ckpt, s.after, []⟩ }
  | .upload e k => if e ≤ s.latest then
      let v := s.view e
      some { s with
        objs := (e, k) :: s.objs, view := set s e { v with pending := (e, k) :: v.pending } }
    else none
  | .append e x => if e = s.latest ∧ x.1 = e ∧ x ∈ (s.view e).pending ∧ x ∈ s.objs then
      some { s with after := x :: s.after } else none
  | .publish e x => if x ∈ (s.view e).pending then
      let v := s.view e
      let w : View := { v with after := x :: v.after, pending := v.pending.filter (· ≠ x) }
      some { s with view := set s e w } else none
  | .reject e x => if x ∉ s.after ∧ x ∉ s.ckpt then
      let v := s.view e
      some { s with view := set s e { v with pending := v.pending.filter (· ≠ x) } } else none
  | .claim e ck covered =>
    if e = s.latest ∧ ∀ x ∈ ck, x ∈ s.ckpt ∨ x ∈ s.after ∨ (x.1 = e ∧ x ∈ s.objs) then
      let v := s.view e
      some { s with
        ckpt := ck, after := s.after.filter (· ∉ covered),
        view := set s e { v with ckpt := ck, after := v.after.filter (· ∉ covered) } }
    else none
  | .delete e x => if e ≤ s.latest ∧ x.1 ≤ e ∧ ¬ keeps log unknown (s.view e) x then
      some { s with objs := s.objs.filter (· ≠ x) } else none

structure Inv (s : State) : Prop where
  there : ∀ x, x ∈ s.ckpt ∨ x ∈ s.after → x ∈ s.objs
  /-- The newest writer knows which part needs an object. -/
  newest : (∀ x ∈ s.ckpt, x ∈ (s.view s.latest).ckpt) ∧
    ∀ x ∈ s.after, x ∈ (s.view s.latest).after ∨ x ∈ (s.view s.latest).pending
  /-- An older one still keeps what it could delete. -/
  known : ∀ e ≤ s.latest, ∀ x, x ∈ s.ckpt ∨ x ∈ s.after → x.1 ≤ e → keeps true true (s.view e) x

theorem step_inv (s s' : State) (a : Step) (hs : Inv s) (h : step true true s a = some s') :
    Inv s' := by
  obtain ⟨ht, ⟨hc, ha⟩, hk⟩ := hs
  cases a with
  | takeover =>
    simp only [step, Option.some.injEq] at h
    subst h
    refine ⟨ht, ⟨fun x hx => by simpa [set] using hx, fun x hx => by simp [set, hx]⟩, ?_⟩
    intro e he x hx hxe
    by_cases hn : e = s.latest + 1
    · rcases hx with hx | hx <;> simp only at hx <;> simp [set, hn, keeps, hx]
    · simp only [set, hn, ite_false]
      exact hk e (by simp only at he; omega) x hx hxe
  | upload e k =>
    simp only [step] at h
    split at h
    · cases h
      refine ⟨fun x hx => List.mem_cons_of_mem _ (ht x hx), ⟨fun x hx => ?_, fun x hx => ?_⟩, ?_⟩
      · by_cases hn : s.latest = e
        · have := hc x hx
          rw [hn] at this
          simpa [set, hn] using this
        · simpa [set, hn] using hc x hx
      · by_cases hn : s.latest = e
        · have := ha x hx
          rw [hn] at this
          simp only [set, hn, ite_true]
          exact this.imp id (List.mem_cons_of_mem _)
        · simpa [set, hn] using ha x hx
      · intro e' he x hx hxe
        have := hk e' he x hx hxe
        by_cases hn : e' = e
        · subst hn
          simp only [set, keeps, true_and] at this ⊢
          exact this.imp id (·.imp id (List.mem_cons_of_mem _))
        · simpa [set, hn] using this
    · cases h
  | append e y =>
    simp only [step] at h
    split at h
    · next hy =>
      cases h
      obtain ⟨he, hy1, hyp, hyo⟩ := hy
      refine ⟨fun x hx => ?_, ⟨hc, fun x hx => ?_⟩, fun e' he' x hx hxe => ?_⟩
      · rcases hx with hx | hx
        · exact ht x (Or.inl hx)
        · rcases List.mem_cons.mp hx with rfl | hx
          · exact hyo
          · exact ht x (Or.inr hx)
      · rcases List.mem_cons.mp hx with rfl | hx
        · exact Or.inr (he ▸ hyp)
        · exact ha x hx
      · rcases hx with hx | hx
        · exact hk e' he' x (Or.inl hx) hxe
        · rcases List.mem_cons.mp hx with rfl | hx
          · -- An older writer deletes nothing of this epoch
            have : e' = e := by simp only at he'; omega
            subst this
            exact Or.inr (Or.inr ⟨rfl, hyp⟩)
          · exact hk e' he' x (Or.inr hx) hxe
    · cases h
  | publish e y =>
    simp only [step] at h
    split at h
    · cases h
      have moved : ∀ x, x ∈ (s.view e).after ∨ x ∈ (s.view e).pending →
          x ∈ y :: (s.view e).after ∨ x ∈ (s.view e).pending.filter (· ≠ y) := by
        intro x hx
        by_cases hxy : x = y
        · exact Or.inl (by simp [hxy])
        · exact hx.imp (List.mem_cons_of_mem _) (fun h1 => List.mem_filter.mpr ⟨h1, by simpa⟩)
      refine ⟨ht, ⟨fun x hx => ?_, fun x hx => ?_⟩, fun e' he' x hx hxe => ?_⟩
      · have := hc x hx
        by_cases hn : s.latest = e
        · rw [hn] at this
          simpa [set, hn] using this
        · simpa [set, hn] using this
      · have := ha x hx
        by_cases hn : s.latest = e
        · rw [hn] at this
          simp only [set, hn, ite_true]
          exact moved x this
        · simpa [set, hn] using this
      · have := hk e' he' x hx hxe
        by_cases hn : e' = e
        · subst hn
          simp only [set, keeps, true_and] at this ⊢
          exact this.imp id (moved x)
        · simpa [set, hn] using this
    · cases h
  | reject e y =>
    simp only [step] at h
    split at h
    · next hy =>
      cases h
      have ne : ∀ x, x ∈ s.ckpt ∨ x ∈ s.after → x ≠ y := by
        rintro x hx rfl
        exact hx.elim hy.2 hy.1
      refine ⟨ht, ⟨fun x hx => ?_, fun x hx => ?_⟩, fun e' he' x hx hxe => ?_⟩
      · have := hc x hx
        by_cases hn : s.latest = e
        · rw [hn] at this
          simpa [set, hn] using this
        · simpa [set, hn] using this
      · have := ha x hx
        by_cases hn : s.latest = e
        · rw [hn] at this
          simp only [set, hn, ite_true]
          exact this.imp id (fun h1 => List.mem_filter.mpr ⟨h1, by simpa using ne x (Or.inr hx)⟩)
        · simpa [set, hn] using this
      · have := hk e' he' x hx hxe
        by_cases hn : e' = e
        · subst hn
          simp only [set, keeps, true_and] at this ⊢
          exact this.imp id (·.imp id fun h1 =>
            List.mem_filter.mpr ⟨h1, by simpa using ne x hx⟩)
        · simpa [set, hn] using this
    · cases h
  | claim e ck covered =>
    simp only [step] at h
    split at h
    · next hy =>
      cases h
      obtain ⟨he, hn⟩ := hy
      subst he
      have left : ∀ x ∈ s.after.filter (· ∉ covered),
          x ∈ (s.view s.latest).after.filter (· ∉ covered) ∨ x ∈ (s.view s.latest).pending := by
        intro x hx
        obtain ⟨h1, h2⟩ := List.mem_filter.mp hx
        exact (ha x h1).imp (fun h3 => List.mem_filter.mpr ⟨h3, h2⟩) id
      refine ⟨fun x hx => ?_, ⟨fun x hx => by simpa [set] using hx, fun x hx => ?_⟩,
        fun e' he' x hx hxe => ?_⟩
      · rcases hx with hx | hx
        · rcases hn x hx with h1 | h1 | h1
          · exact ht x (Or.inl h1)
          · exact ht x (Or.inr h1)
          · exact h1.2
        · exact ht x (Or.inr (List.mem_filter.mp hx).1)
      · simp only [set, ite_true]
        exact left x hx
      · by_cases heq : e' = s.latest
        · subst heq
          simp only [set, ite_true, keeps, true_and]
          exact hx.imp id (left x)
        · simp only [set, heq, ite_false]
          simp only at he'
          rcases hx with hx | hx
          · rcases hn x hx with h1 | h1 | h1
            · exact hk e' he' x (Or.inl h1) hxe
            · exact hk e' he' x (Or.inr h1) hxe
            · have := h1.1
              omega
          · exact hk e' he' x (Or.inr (List.mem_filter.mp hx).1) hxe
    · cases h
  | delete e y =>
    simp only [step] at h
    split at h
    · next hy =>
      cases h
      obtain ⟨he, hye, hkeep⟩ := hy
      refine ⟨fun x hx => List.mem_filter.mpr ⟨ht x hx, ?_⟩, ⟨hc, ha⟩, hk⟩
      have : x ≠ y := by
        rintro rfl
        exact hkeep (hk e he x hx hye)
      simpa using this
    · cases h

/-- Runs steps in order; a step that does not apply leaves the state as it was. -/
def run (log unknown : Bool) (s : State) : List Step → State
  | [] => s
  | a :: rest => run log unknown ((step log unknown s a).getD s) rest

theorem run_inv (s : State) (as : List Step) (hs : Inv s) : Inv (run true true s as) := by
  induction as generalizing s with
  | nil => exact hs
  | cons a rest ih =>
    apply ih
    cases h : step true true s a with
    | none => exact hs
    | some s' => exact step_inv s s' a hs h

def init : State := ⟨0, [], [], fun _ => ⟨[], [], []⟩, []⟩

theorem init_inv : Inv init := by constructor <;> simp [init]

/-- After any steps of any writers, the storage has the objects of the kept checkpoints and the files
of all records after the newest one. -/
theorem needed_are_there (as : List Step) :
    let s := run true true init as
    ∀ x, x ∈ s.ckpt ∨ x ∈ s.after → x ∈ s.objs :=
  (run_inv init as init_inv).there

/-- Writer 0's append lands, but it is replaced before it hears so, and deletes the file. -/
theorem unknown_must_stay :
    let s := run true false init [.upload 0 5, .append 0 (0, 5), .takeover, .delete 0 (0, 5)]
    s.after = [(0, 5)] ∧ s.objs = [] := by
  decide

theorem log_must_stay :
    let s := run false true init
      [.upload 0 5, .append 0 (0, 5), .publish 0 (0, 5), .delete 0 (0, 5)]
    s.after = [(0, 5)] ∧ s.objs = [] := by
  decide

end Wvlet.Oltp.SharedTxn
