/-
Licensed under the Apache License, Version 2.0.

The checkpoints of a store whose writers replace each other on shared storage.

Each writer has an epoch, and the epochs' claims are one chain (`Epoch.lean`). A claim also names the
checkpoints that are kept. A writer publishes a checkpoint, or drops old ones, by uploading objects
first and then taking the next claim, which only the newest writer can. An object, which is a run or
a checkpoint, has the epoch that made it in its name.

A replaced writer doesn't know that it was replaced: it goes on uploading, and deleting what its own
last claim doesn't name. It deletes objects of its own epoch and of older ones only.

- `named_are_there`: everything that the newest claim names is in the storage, so the next writer can
  open from it, whatever the older writers do.
- `delete_newer_loses`: without the rule about epochs, a replaced writer deletes what the new one
  just published.
-/

namespace Wvlet.Oltp.Shared

/-- An object: the epoch that made it, and its number there. -/
abbrev Obj := Nat × Nat

/-- A checkpoint by the objects it needs: itself and its runs. -/
abbrev Ckpt := List Obj

/-- The objects that the checkpoints `ks` need. -/
def needed (ks : List Ckpt) : List Obj := ks.flatten

/--
`latest` is the epoch of the newest writer, `kept` the checkpoints that the last claim names, `view e`
those that the last claim of writer e names, and `objs` the storage.
-/
structure State where
  latest : Nat
  kept : List Ckpt
  view : Nat → List Ckpt
  objs : List Obj

inductive Step where
  /-- Another writer takes the next claim, and copies what the claim before names. -/
  | takeover
  /-- Writer e uploads its object k. -/
  | upload (e k : Nat)
  /-- Writer e takes the next claim, which names `ks`. -/
  | claim (e : Nat) (ks : List Ckpt)
  /-- Writer e deletes an object. -/
  | delete (e : Nat) (x : Obj)
deriving Repr

/-- `checksEpoch` is the rule that a writer deletes no object of a later epoch. -/
def step (checksEpoch : Bool) (s : State) : Step → Option State
  | .takeover =>
    let n := s.latest + 1
    some { s with latest := n, view := fun e => if e = n then s.kept else s.view e }
  | .upload e k => if e ≤ s.latest then some { s with objs := (e, k) :: s.objs } else none
  | .claim e ks =>
    if e = s.latest ∧ ∀ x ∈ needed ks, x ∈ needed s.kept ∨ (x.1 = e ∧ x ∈ s.objs) then
      some { s with kept := ks, view := fun e' => if e' = e then ks else s.view e' }
    else none
  | .delete e x =>
    if e ≤ s.latest ∧ x ∉ needed (s.view e) ∧ (checksEpoch = true → x.1 ≤ e) then
      some { s with objs := s.objs.filter (· ≠ x) }
    else none

/-- What the last claim names is there, and each writer's view has all of it that it might delete. -/
structure Inv (s : State) : Prop where
  there : ∀ x ∈ needed s.kept, x ∈ s.objs
  known : ∀ e ≤ s.latest, ∀ x ∈ needed s.kept, x.1 ≤ e → x ∈ needed (s.view e)

theorem step_inv (s s' : State) (a : Step) (hs : Inv s) (h : step true s a = some s') : Inv s' := by
  obtain ⟨ht, hk⟩ := hs
  cases a with
  | takeover =>
    simp only [step, Option.some.injEq] at h
    subst h
    refine ⟨ht, fun e he x hx hxe => ?_⟩
    by_cases hn : e = s.latest + 1
    · simpa [hn] using hx
    · simp only [hn, ite_false]
      exact hk e (by simp only at he; omega) x hx hxe
  | upload e k =>
    simp only [step] at h
    split at h
    · cases h
      exact ⟨fun x hx => List.mem_cons_of_mem _ (ht x hx), hk⟩
    · cases h
  | claim e ks =>
    simp only [step] at h
    split at h
    · next hc =>
      cases h
      obtain ⟨he, hn⟩ := hc
      refine ⟨fun x hx => ?_, fun e' he' x hx hxe => ?_⟩
      · rcases hn x hx with h1 | h1
        · exact ht x h1
        · exact h1.2
      · by_cases heq : e' = e
        · simpa [heq] using hx
        · simp only [heq, ite_false]
          rcases hn x hx with h1 | h1
          · exact hk e' he' x h1 hxe
          · -- Only the newest writer claims, so the object is newer than e'
            have := h1.1
            simp only at he'
            omega
    · cases h
  | delete e x =>
    simp only [step] at h
    split at h
    · next hc =>
      cases h
      obtain ⟨he, hx, hxe⟩ := hc
      refine ⟨fun y hy => ?_, hk⟩
      refine List.mem_filter.mpr ⟨ht y hy, ?_⟩
      have : y ≠ x := fun heq => hx (heq ▸ hk e he y hy (heq ▸ hxe trivial))
      simpa using this
    · cases h

/-- Runs steps in order; a step that does not apply leaves the state as it was. -/
def run (checksEpoch : Bool) (s : State) : List Step → State
  | [] => s
  | a :: rest => run checksEpoch ((step checksEpoch s a).getD s) rest

theorem run_inv (s : State) (as : List Step) (hs : Inv s) : Inv (run true s as) := by
  induction as generalizing s with
  | nil => exact hs
  | cons a rest ih =>
    apply ih
    cases h : step true s a with
    | none => exact hs
    | some s' => exact step_inv s s' a hs h

/-- A new store: the writer of epoch 0, and no checkpoint. -/
def init : State := ⟨0, [], fun _ => [], []⟩

theorem init_inv : Inv init := by constructor <;> simp [init, needed]

/-- Everything that the newest claim names is in the storage after any steps of any writers. -/
theorem named_are_there (as : List Step) :
    ∀ x ∈ needed (run true init as).kept, x ∈ (run true init as).objs :=
  (run_inv init as init_inv).there

/-- Without the rule about epochs, writer 0 deletes the run that writer 1 published. -/
theorem delete_newer_loses :
    let s := run false init [.takeover, .upload 1 7, .claim 1 [[(1, 7)]], .delete 0 (1, 7)]
    needed s.kept = [(1, 7)] ∧ s.objs = [] := by decide

end Wvlet.Oltp.Shared
