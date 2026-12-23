/-
Licensed under the Apache License, Version 2.0.

Model of the commit log on an object store (`ObjectCommitLog` in `wvlet-oltp`): a serial log, where
entry n is the object created once at `log/<n>`, so all writers see one order (`LogCatalog/Commit`
models that layer). A writer opens the log by committing a claim, and an append commits only while
its writer's claim is the newest one and its version follows the last.

- `acked_kept`: an acknowledged version keeps its value in every later log, whoever writes it.
- `fenced`: once another writer's claim is the newest, a writer acknowledges nothing until it opens
  the log again.
- `retry_rejected`: an append that landed is rejected when it is sent again, so a retry after an
  unknown answer writes nothing twice.
-/

namespace Wvlet.Oltp.ObjectLog

/-- An entry of the log. An append holds one version, whose number is its position among them. -/
inductive Entry where
  | claim (w : Nat)
  | append (w : Nat) (x : Nat)
  deriving DecidableEq, Repr

/-- What a writer sends: a claim as it opens the log, or value `x` as version `v`. -/
inductive Action where
  | claim (w : Nat)
  | append (w v x : Nat)
  deriving Repr

/-- The writer of the newest claim. -/
def holder : List Entry → Option Nat
  | [] => none
  | .claim w :: es => (holder es).or (some w)
  | .append _ _ :: es => holder es

/-- The committed values; version v is the v-th one. -/
def versions : List Entry → List Nat
  | [] => []
  | .claim _ :: es => versions es
  | .append _ x :: es => x :: versions es

/-- Whether the action commits, and the log after it. -/
def step : Action → List Entry → Bool × List Entry
  | .claim w, log => (true, log ++ [.claim w])
  | .append w v x, log =>
    if holder log = some w ∧ v = (versions log).length + 1 then (true, log ++ [.append w x])
    else (false, log)

def run (as : List Action) (log : List Entry) : List Entry :=
  as.foldl (fun l a => (step a l).2) log

theorem versions_append (a b : List Entry) : versions (a ++ b) = versions a ++ versions b := by
  induction a with
  | nil => rfl
  | cons e a ih => cases e <;> simp [versions, ih]

theorem holder_append (a b : List Entry) : holder (a ++ b) = (holder b).or (holder a) := by
  induction a with
  | nil => cases h : holder b <;> simp [holder, h]
  | cons e a ih => cases e <;> cases h : holder b <;> simp [holder, ih, h]

theorem step_prefix (a : Action) (log : List Entry) :
    ∃ es, versions (step a log).2 = versions log ++ es := by
  cases a with
  | claim w => exact ⟨[], by simp [step, versions_append, versions]⟩
  | append w v x =>
    simp only [step]
    split
    · exact ⟨[x], by simp [versions_append, versions]⟩
    · exact ⟨[], by simp⟩

theorem run_prefix (as : List Action) :
    ∀ log, ∃ es, versions (run as log) = versions log ++ es := by
  induction as with
  | nil => intro log; exact ⟨[], by simp [run]⟩
  | cons a as ih =>
    intro log
    obtain ⟨e1, h1⟩ := step_prefix a log
    obtain ⟨e2, h2⟩ := ih (step a log).2
    exact ⟨e1 ++ e2, by simpa [run, h1, List.append_assoc] using h2⟩

/-- An acknowledged version keeps its value, whatever any writer does later. -/
theorem acked_kept (w v x : Nat) (log : List Entry) (as : List Action)
    (h : (step (.append w v x) log).1 = true) :
    (versions (run as (step (.append w v x) log).2))[v - 1]? = some x := by
  obtain ⟨es, he⟩ := run_prefix as (step (.append w v x) log).2
  rw [he]
  simp only [step] at h ⊢
  split
  next hc => simp [versions_append, versions, hc.2]
  next hc => simp [hc] at h

/-- Whether `w` opens the log in one of the actions. -/
def claims (w : Nat) (as : List Action) : Prop := ∃ a ∈ as, a = .claim w

theorem step_holder (w : Nat) (a : Action) (log : List Entry) (hl : holder log ≠ some w)
    (ha : a ≠ .claim w) : holder (step a log).2 ≠ some w := by
  cases a with
  | claim u =>
    have : u ≠ w := fun e => ha (by rw [e])
    simp [step, holder_append, holder, this]
  | append u v x =>
    simp only [step]
    split
    · simpa [holder_append, holder] using hl
    · exact hl

theorem run_holder (w : Nat) (as : List Action) :
    ∀ log, holder log ≠ some w → ¬ claims w as → holder (run as log) ≠ some w := by
  induction as with
  | nil => intro log h _; simpa [run] using h
  | cons a as ih =>
    intro log h hn
    have ha : a ≠ .claim w := fun e => hn ⟨a, by simp, e⟩
    have hs : ¬ claims w as := fun ⟨b, hb, e⟩ => hn ⟨b, by simp [hb], e⟩
    simpa [run] using ih _ (step_holder w a log h ha) hs

theorem rejects (w v x : Nat) (log : List Entry)
    (h : ¬ (holder log = some w ∧ v = (versions log).length + 1)) :
    (step (.append w v x) log).1 = false := by
  simp only [step]
  rw [ite_eq_right h]

/-- After another writer's claim, `w` acknowledges nothing until it opens the log again. -/
theorem fenced (w u v x : Nat) (log : List Entry) (as : List Action) (hu : u ≠ w)
    (hn : ¬ claims w as) :
    (step (.append w v x) (run as (step (.claim u) log).2)).1 = false := by
  have h0 : holder (step (.claim u) log).2 ≠ some w := by
    simp [step, holder_append, holder, hu]
  exact rejects w v x _ fun hc => run_holder w as _ h0 hn hc.1

/-- An append that landed is rejected when it is sent again, at once or later. -/
theorem retry_rejected (w v x : Nat) (log : List Entry) (as : List Action)
    (h : (step (.append w v x) log).1 = true) :
    (step (.append w v x) (run as (step (.append w v x) log).2)).1 = false := by
  have hk := acked_kept w v x log as h
  have hv : v = (versions log).length + 1 := by
    simp only [step] at h
    split at h
    next hc => exact hc.2
    next => simp at h
  have hlt := (List.getElem?_eq_some_iff.mp hk).1
  refine rejects w v x _ fun hc => ?_
  have := hc.2
  omega

end Wvlet.Oltp.ObjectLog
