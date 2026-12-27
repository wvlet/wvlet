/-
Licensed under the Apache License, Version 2.0.

Commands that name an old version of the L-Store catalog (`restore table`, a clone, a snapshot, a
new branch) while expiry passes run. The commit rules don't look at the retention record, so a
version may expire between a command's check and its commit.

A command puts a pin naming the version `v` (its staged changeset, or the new branch itself), then
reads the recorded floor, and goes on only when it is at most `v`. It removes the pin only after
its commit. A pass records its floor `f`, then lists the pins, then reads the log's head, and keeps
what the versions of the pins and of the commits it found read.

- `pass_sees`: every pass whose floor is above `v` either finds the pin or finds the commit. The
  order of the last two reads matters: a pass that reads the head first misses a command that
  commits and removes its pin in between.
- `reuse_keeps`: so no pass deletes a file that the read at `v` sees, as long as the pin or the
  command's commit is there, whatever the number of passes.
- `check_first_loses`: with the check before the pin, a pass may see neither.
- `new_branch_floor`: a pass that finds a branch with no recorded floors yet gives it at least its
  parent's floor, up to the fork, so it retains only versions that the parent's passes kept, and the
  fork. `new_branch_policy_loses`: the policy's floor alone retains versions that are gone.
- `truncation_sees`: a new branch replays the log, so its creator also checks the horizon and the
  roots after it put the branch. A truncation lists the branches again once its horizon and roots
  are there, and before it deletes a batch: it finds each branch whose creator's check missed them.
  `truncation_list_first_loses`: with the listing before the horizon, it may miss one.
-/
import WvletFormal.LogCatalog.Expiry

namespace Wvlet.LogCatalog.Reuse

open Wvlet.LogCatalog.PartitionSets
open Wvlet.LogCatalog.Expiry

variable {α : Type}

/-- The times of a command's steps: its pin is put, the floor is read, the commit lands, and the
pin is removed. -/
structure Command where
  pin : Nat
  check : Nat
  commit : Nat
  unpin : Nat

/-- A command puts its pin before the check and removes it after the commit. -/
def Command.Ordered (c : Command) : Prop :=
  c.pin < c.check ∧ c.check < c.commit ∧ c.commit < c.unpin

/-- A pass: the floor it records and the times it records it, lists the pins, and reads the head. -/
structure Pass where
  floor : Nat
  record : Nat
  pins : Nat
  head : Nat

/-- A pass records its floor before it lists the pins, and lists them before it reads the head. -/
def Pass.Ordered (p : Pass) : Prop := p.record < p.pins ∧ p.pins < p.head

/-- The check passes: every floor recorded before it is at most `v`. -/
def CheckOk (c : Command) (v : Nat) (passes : List Pass) : Prop :=
  ∀ p ∈ passes, p.record ≤ c.check → p.floor ≤ v

/-- Whether the pass finds the pin. -/
def seesPin (c : Command) (p : Pass) : Bool := decide (c.pin ≤ p.pins ∧ p.pins < c.unpin)

/-- Whether the pass finds the commit. -/
def seesCommit (c : Command) (p : Pass) : Bool := decide (c.commit ≤ p.head)

/-- A pass whose floor is above the version finds the pin or the commit. -/
theorem pass_sees (c : Command) (v : Nat) (passes : List Pass) (hc : c.Ordered)
    (hok : CheckOk c v passes) (p : Pass) (hp : p ∈ passes) (ho : p.Ordered) (hf : v < p.floor) :
    seesPin c p = true ∨ seesCommit c p = true := by
  have hlate : c.check < p.record := by
    rcases Nat.lt_or_ge c.check p.record with h | h
    · exact h
    · have := hok p hp h
      omega
  obtain ⟨h1, h2, h3⟩ := hc
  obtain ⟨o1, o2⟩ := ho
  simp only [seesPin, seesCommit, decide_eq_true_eq]
  omega

/-- The versions a pass keeps besides those from its floor on: the snapshots' and the command's,
when it finds the pin or the commit. -/
def pinsOf (c : Command) (v : Nat) (snapshots : List Nat) (p : Pass) : List Nat :=
  if seesPin c p || seesCommit c p then v :: snapshots else snapshots

/-- No pass deletes a file that the version the command names reads. -/
theorem reuse_keeps (n : Nat) (ops : List (Op α)) (c : Command) (v : Nat) (snapshots : List Nat)
    (passes : List Pass) (hc : c.Ordered) (hok : CheckOk c v passes) (p : Pass) (hp : p ∈ passes)
    (ho : p.Ordered) :
    ∀ e ∈ runS [] n (ops.take v), e.1 ∈ keepIds n ops p.floor (pinsOf c v snapshots p) := by
  apply expire_keeps
  rcases Nat.lt_or_ge v p.floor with h | h
  · right
    have hs : (seesPin c p || seesCommit c p) = true := by
      rcases pass_sees c v passes hc hok p hp ho h with h | h <;> simp [h]
    simp [pinsOf, hs]
  · exact Or.inl h

/-- With the check before the pin, a pass that runs between them deletes the version. -/
theorem check_first_loses : ∃ (c : Command) (p : Pass) (v : Nat),
    c.check < c.pin ∧ c.pin < c.commit ∧ c.commit < c.unpin ∧ p.Ordered ∧ CheckOk c v [p] ∧
      v < p.floor ∧ seesPin c p = false ∧ seesCommit c p = false :=
  ⟨⟨5, 0, 6, 7⟩, ⟨2, 1, 2, 3⟩, 1, by decide, by decide, by decide, ⟨by decide, by decide⟩,
    by intro p hp h; simp at hp; subst hp; simp at h, by decide, by decide, by decide⟩

/-- A new branch forked at `fork` from a parent with floor `parent` retains, of the versions it
shares with the parent, those the parent retains and its fork. -/
theorem new_branch_floor (parent fork policy v : Nat) (hf : max policy (min parent fork) ≤ v)
    (hv : v ≤ fork) : parent ≤ v ∨ v = fork := by omega

/-- With the policy's floor alone, it retains a version that the parent doesn't. -/
theorem new_branch_policy_loses : ∃ parent fork policy v : Nat,
    policy ≤ v ∧ v ≤ fork ∧ ¬(parent ≤ v ∨ v = fork) :=
  ⟨2, 3, 0, 1, by decide, by decide, by decide⟩

/-- A truncation: the first version a branch may start at once its horizon and roots are there, and
the times they are there and it lists the branches. -/
structure Truncation where
  start : Nat
  ready : Nat
  list : Nat

/-- A branch at `fork`, put at `pin`, whose creator checked at `check` and found no truncation past
the fork, is listed by every truncation that would delete the batches it replays. -/
theorem truncation_sees (pin check fork : Nat) (t : Truncation) (hc : pin < check)
    (ho : t.ready < t.list) (hok : t.ready ≤ check → t.start ≤ fork) (hf : fork < t.start) :
    pin ≤ t.list := by
  rcases Nat.lt_or_ge check t.ready with h | h
  · omega
  · have := hok h
    omega

theorem truncation_list_first_loses : ∃ (pin check fork : Nat) (t : Truncation),
    pin < check ∧ t.list < t.ready ∧ (t.ready ≤ check → t.start ≤ fork) ∧ fork < t.start ∧
      ¬ pin ≤ t.list :=
  ⟨2, 3, 1, ⟨2, 4, 1⟩, by decide, by decide, by decide, by decide, by decide⟩

end Wvlet.LogCatalog.Reuse
