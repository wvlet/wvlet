/-
Licensed under the Apache License, Version 2.0.

The log horizon of L-Store truncation (plans/2026-12-05-lstore-full-roots.md, "Decisions, log
truncation"). A `SetHorizon h` commit records, in the log, a version below which no new read may
start: every node reads the same horizon at every seq, so pruning roots and validating commits by
it don't depend on which root a node adopted.

- `pastOk h pins n`: the commit rule. An operation that reads the catalog as of version `n`
  (`CloneTable`, `CreateSnapshot`, `RestoreTable`) commits only when `h ≤ n` or `n` is a pinned
  version (a snapshot's, or a clone's fork).
- `setOk`: a horizon never moves back and is a committed version.
- `past_read_root`: a read allowed by the commit rule under a horizon `h` gives the same rows from a
  root pruned under any earlier horizon `hS ≤ h` (plus the batches after it) as from the whole log.
- `validate_root`: so any validation that reads only such versions decides the same on a node that
  adopted a pruned root as on one that replayed the whole log.
- `pins_below_stable`: a pin the commit rule accepts adds no version below the horizon, so a root's
  pruning below the horizon is the same until the horizon moves (segments can be reused).
- `committed_root`: commits below the horizon are pruned from roots; the idempotency check, which
  reads only commits at or above the horizon in effect, decides the same with or without them.
-/
import WvletFormal.LogCatalog.FullRoots

namespace Wvlet.LogCatalog.Horizon

open Wvlet.LogCatalog
open Wvlet.LogCatalog.FullRoots

variable {K V : Type} [DecidableEq K]

/-- The commit rule for a read of the catalog as of version `n` under horizon `h`. -/
def pastOk (h : Nat) (pins : List Nat) (n : Nat) : Bool := decide (h ≤ n) || pins.contains n

/-- `SetHorizon h'` committed at `seq` over horizon `h`. -/
def setOk (h h' seq : Nat) : Bool := decide (h ≤ h') && decide (h' < seq)

theorem setOk_mono {h h' seq : Nat} (hs : setOk h h' seq = true) : h ≤ h' ∧ h' < seq := by
  simpa [setOk] using hs

theorem pastOk_retained {h : Nat} {pins : List Nat} {n : Nat} (hp : pastOk h pins n = true) :
    Retained h pins n := by
  unfold pastOk at hp
  unfold Retained
  simp only [Bool.or_eq_true, decide_eq_true_eq, List.contains_iff_mem] at hp
  exact hp

/--
A read the commit rule allows under horizon `h` reads the same from a root at `S` pruned under an
earlier horizon `hS ≤ S` as from the whole log.
-/
theorem past_read_root (log : List (Batch K V)) (hS h : Nat) (pins : List Nat) (S n : Nat)
    (hlen : S ≤ log.length) (hhS : hS ≤ S) (hle : hS ≤ h) (hp : pastOk h pins n = true) :
    read (replayFrom S (rootRows hS pins log S) (log.drop S)) n = read (replayV log) n :=
  read_root_tail_later_floor log hS h pins S n hlen hhS hle (pastOk_retained hp)

/-- A validation that reads the catalog only at versions the commit rule allows. -/
def ReadsAllowed (h : Nat) (pins : List Nat) (v : (Nat → Snap K V) → Bool) : Prop :=
  ∀ r r' : Nat → Snap K V, (∀ n, pastOk h pins n = true → r n = r' n) → v r = v r'

/-- Such a validation decides the same from a pruned root and the tail as from the whole log. -/
theorem validate_root (log : List (Batch K V)) (hS h : Nat) (pins : List Nat) (S : Nat)
    (hlen : S ≤ log.length) (hhS : hS ≤ S) (hle : hS ≤ h) (v : (Nat → Snap K V) → Bool)
    (hv : ReadsAllowed h pins v) :
    v (fun n => read (replayFrom S (rootRows hS pins log S) (log.drop S)) n) =
      v (fun n => read (replayV log) n) :=
  hv _ _ (fun n hp => past_read_root log hS h pins S n hlen hhS hle hp)

/-- A pin the commit rule accepts adds no version below the horizon. -/
theorem pins_below_stable (h : Nat) (pins : List Nat) (n : Nat) (hp : pastOk h pins n = true)
    (p : Nat) (hph : p < h) : p ∈ n :: pins ↔ p ∈ pins := by
  constructor
  · intro hm
    rcases List.mem_cons.mp hm with he | hm
    · subst he
      unfold pastOk at hp
      simp only [Bool.or_eq_true, decide_eq_true_eq, List.contains_iff_mem] at hp
      rcases hp with hp | hp
      · omega
      · exact hp
    · exact hm
  · intro hm
    exact List.mem_cons_of_mem _ hm

/-! ### Commits and idempotency -/

/-- The commits a root at horizon `h` keeps: `(tx id, seq)` at or above `h`, or at a pinned seq. -/
def rootCommits (h : Nat) (pins : List Nat) (cs : List (K × Nat)) : List (K × Nat) :=
  cs.filter fun c => decide (h ≤ c.2) || pins.contains c.2

/-- The idempotency check under horizon `h`: transaction `k` committed at or above it. -/
def committed (h : Nat) (k : K) (cs : List (K × Nat)) : Bool :=
  cs.any fun c => c.1 == k && decide (h ≤ c.2)

theorem committed_filter (h h' : Nat) (pins : List Nat) (k : K) (cs : List (K × Nat))
    (hle : h ≤ h') : committed h' k (rootCommits h pins cs) = committed h' k cs := by
  unfold committed rootCommits
  induction cs with
  | nil => rfl
  | cons c cs ih =>
    simp only [List.filter_cons, List.any_cons]
    by_cases hc : (decide (h ≤ c.2) || pins.contains c.2) = true
    · simp only [hc, ite_true, List.any_cons, ih]
    · have : (c.1 == k && decide (h' ≤ c.2)) = false := by
        simp only [Bool.or_eq_true, decide_eq_true_eq, not_or] at hc
        simp only [Bool.and_eq_false_iff, decide_eq_false_iff_not]
        right
        omega
      simp only [hc, Bool.false_eq_true, ite_false, this, Bool.false_or, ih]

/--
A root pruned under horizon `h`, plus the commits after it, gives the idempotency check under any
later horizon `h' ≥ h` the same answer as every commit.
-/
theorem committed_root (h h' : Nat) (pins : List Nat) (k : K) (cs later : List (K × Nat))
    (hle : h ≤ h') :
    committed h' k (rootCommits h pins cs ++ later) = committed h' k (cs ++ later) := by
  have := committed_filter h h' pins k cs hle
  unfold committed at this ⊢
  rw [List.any_append, List.any_append, this]

end Wvlet.LogCatalog.Horizon
