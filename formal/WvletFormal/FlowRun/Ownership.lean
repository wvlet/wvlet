/-
Licensed under the Apache License, Version 2.0.

Model of who may change a flow run's record (`FlowRunStore`): each execution of a run has an id of
its own, the run's owner. An execution takes a run by a compare-and-set on the record it saw, and
later saves and lease refreshes apply only while it owns the run. Clocks are abstracted: a lease is
fresh or expired, and an expired one takes nothing away by itself.
-/

namespace Wvlet.FlowRun

/-- A recorded run. `body` stands for everything else a save writes. -/
structure Run where
  owner : Option Nat
  running : Bool
  fresh : Bool
  body : Nat
  deriving DecidableEq, Repr

/-- The record of one run id; `none` before it is recorded and after it is deleted. -/
abbrev Store := Option Run

/-- An execution is at work: nobody may take the run. -/
def Run.live (r : Run) : Bool := r.running && r.fresh

/-- Both come from the same save: a lease refresh isn't a save. -/
def Run.sameSave (a b : Run) : Bool :=
  a.owner == b.owner && a.running == b.running && a.body == b.body

/-- `FlowRunStore.mayStart`: `seen` is what the new execution read before it started. -/
def mayStart (s seen : Store) (owner : Option Nat) : Bool :=
  match s with
  | none => seen.isNone
  | some r =>
    -- Repeated, since the answer to the first call may have been lost
    r.owner == owner ||
      (!r.live && match seen with
        | some x => r.sameSave x
        | none => false)

/-- `FlowRunStore.maySave`: only a record of no execution may be saved without a start. -/
def maySave (s : Store) (owner : Option Nat) : Bool :=
  match s with
  | none => owner.isNone
  | some r => r.owner == owner

inductive Op where
  | start (seen : Store) (new : Run)
  | save (new : Run)
  | refresh (owner : Option Nat) (fresh : Bool)
  | delete
  deriving Repr

/-- Whether the operation applies, and the record after it. -/
def Op.apply : Op → Store → Bool × Store
  | .start seen new, s => if mayStart s seen new.owner then (true, some new) else (false, s)
  | .save new, s => if maySave s new.owner then (true, some new) else (false, s)
  | .refresh owner fresh, s =>
    match s with
    | some r => if r.owner == owner then (true, some { r with fresh := fresh }) else (false, s)
    | none => (false, none)
  | .delete, _ => (true, none)

def owns (o : Nat) (s : Store) : Prop := ∃ r, s = some r ∧ r.owner = some o

/-- A save of an execution that doesn't own the run changes nothing, also after a deletion. -/
theorem stale_save (o : Nat) (s : Store) (h : ¬ owns o s) (new : Run) (hn : new.owner = some o) :
    (Op.save new).apply s = (false, s) := by
  cases s with
  | none => simp [Op.apply, maySave, hn]
  | some r =>
    have hr : r.owner ≠ some o := fun he => h ⟨r, rfl, he⟩
    simp [Op.apply, maySave, hn, hr]

/-- Nor does its lease refresh. -/
theorem stale_refresh (o : Nat) (s : Store) (h : ¬ owns o s) (fresh : Bool) :
    (Op.refresh (some o) fresh).apply s = (false, s) := by
  cases s with
  | none => rfl
  | some r =>
    have hr : r.owner ≠ some o := fun he => h ⟨r, rfl, he⟩
    simp [Op.apply, hr]

/-- A run whose execution is at work can't be taken over, whatever the taker saw. -/
theorem live_not_taken (r : Run) (hl : r.live = true) (seen : Store) (new : Run)
    (hn : r.owner ≠ new.owner) : (Op.start seen new).apply (some r) = (false, some r) := by
  simp [Op.apply, mayStart, hl, hn]

/-- Of two executions that saw the same record, the second to start is refused. -/
theorem one_winner (s seen : Store) (a b : Run) (hab : a.owner ≠ b.owner)
    (hs : ∀ x, seen = some x → a.owner ≠ x.owner) (ha : ((Op.start seen a).apply s).1 = true) :
    ((Op.start seen b).apply ((Op.start seen a).apply s).2).1 = false := by
  have hm : mayStart s seen a.owner = true := by
    simp only [Op.apply] at ha
    split at ha
    next h => exact h
    next => simp at ha
  have hb : mayStart (some a) seen b.owner = false := by
    cases seen with
    | none => simp [mayStart, hab]
    | some x => simp [mayStart, hab, Run.sameSave, hs x rfl]
  simp [Op.apply, hm, hb]

/-- A start may be repeated when its answer was lost. -/
theorem start_again (s seen : Store) (a : Run) (ha : ((Op.start seen a).apply s).1 = true) :
    (Op.start seen a).apply ((Op.start seen a).apply s).2 = (true, some a) := by
  have hm : mayStart s seen a.owner = true := by
    simp only [Op.apply] at ha
    split at ha
    next h => exact h
    next => simp at ha
  have h1 : (Op.start seen a).apply s = (true, some a) := by simp only [Op.apply]; exact ite_eq_left hm
  rw [h1]
  simp [Op.apply, mayStart]

/-- The operation starts execution `o`. -/
def Op.starts (o : Nat) : Op → Prop
  | .start _ new => new.owner = some o
  | _ => False

/-- Whatever others do, an execution that lost its run doesn't get it back. -/
theorem lost_step (o : Nat) (s : Store) (h : ¬ owns o s) (op : Op) (hop : ¬ op.starts o) :
    ¬ owns o (op.apply s).2 := by
  cases op with
  | start seen new =>
    simp only [Op.apply]
    split
    next => rintro ⟨r, hr, ho⟩; cases hr; exact hop ho
    next => exact h
  | save new =>
    by_cases hn : new.owner = some o
    · rw [stale_save o s h new hn]; exact h
    · simp only [Op.apply]
      split
      next => rintro ⟨r, hr, ho⟩; cases hr; exact hn ho
      next => exact h
  | refresh owner fresh =>
    cases s with
    | none => exact h
    | some r =>
      simp only [Op.apply]
      split
      next => rintro ⟨r', hr, ho⟩; cases hr; exact h ⟨r, rfl, ho⟩
      next => exact h
  | delete => rintro ⟨r, hr, _⟩; cases hr

def run : List Op → Store → Store
  | [], s => s
  | op :: ops, s => run ops (op.apply s).2

/-- So no later save of it applies, however late it wakes up. -/
theorem lost_for_good (o : Nat) (ops : List Op) : ∀ s : Store, ¬ owns o s →
    (∀ op ∈ ops, ¬ op.starts o) → ∀ new : Run, new.owner = some o →
    (Op.save new).apply (run ops s) = (false, run ops s) := by
  induction ops with
  | nil => intro s h _ new hn; exact stale_save o s h new hn
  | cons op ops ih =>
    intro s h hops new hn
    exact ih _ (lost_step o s h op (hops op (by simp)))
      (fun op' hm => hops op' (by simp [hm])) new hn

/-- An execution whose lease expired still owns the run until another one takes it. -/
theorem expired_goes_on (r new : Run) (h : new.owner = r.owner) :
    (Op.save new).apply (some { r with fresh := false }) = (true, some new) := by
  simp [Op.apply, maySave, h]

end Wvlet.FlowRun
