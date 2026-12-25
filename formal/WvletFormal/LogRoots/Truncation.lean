/-
Licensed under the Apache License, Version 2.0.

Model of truncating a log behind its roots (`LogRoots` in `wvlet-lstore`, used by the flow run log
and the job log): batches `log/1` to `log/<head>`, roots that each
hold the state at their seq, and the highest horizon a truncation mark names. A truncation keeps two
roots, marks a horizon at most the older one's seq, and only then deletes batches below it.

- `open_whole`: opening gives the whole state or fails; it never gives part of it.
- `root_opens`: any root at the horizon or after opens the log, so the older kept root does when the
  newer one can't be read.
- `reach_inv`: this holds after every step, also when the process dies between two of them.

Not modeled: clocks. The code skips the marks when a batch or a check is recent, which relies on the
grace period, and `Committer` checks them after a commit that was suspended for long.
-/

namespace Wvlet.LogRoots.Truncation

structure Log where
  head : Nat
  /-- The batches that are still there -/
  present : Nat → Bool
  /-- The highest horizon of the marks; 0 without one -/
  horizon : Nat
  roots : List Nat

/-- Batches go missing only below the marked horizon. -/
def Inv (l : Log) : Prop :=
  (∀ s, 0 < s → s ≤ l.head → l.horizon ≤ s → l.present s = true) ∧
    (∀ s, l.head < s → l.present s = false) ∧ l.horizon ≤ l.head

/-- Replays the batches after `s` until one is missing: `none` when a truncation deleted that one,
which the marks tell, else the version reached. -/
def replay (l : Log) : Nat → Nat → Option Nat
  | 0, _ => none
  | fuel + 1, s =>
    if l.present (s + 1) then replay l fuel (s + 1)
    else if s + 1 < l.horizon then none
    else some s

/-- Opens the log from a root at `s`, or from its start when `s` is 0. -/
def openAt (l : Log) (s : Nat) : Option Nat := replay l (l.head + 1 - s) s

theorem replay_whole (l : Log) (h : Inv l) (fuel : Nat) :
    ∀ s v, s ≤ l.head → replay l fuel s = some v → v = l.head := by
  induction fuel with
  | zero => intro s v _ hr; simp [replay] at hr
  | succ n ih =>
    intro s v hs hr
    simp only [replay] at hr
    split at hr
    next hp =>
      refine ih (s + 1) v ?_ hr
      by_cases hle : s + 1 ≤ l.head
      · exact hle
      · have := h.2.1 (s + 1) (by omega); simp [this] at hp
    next hp =>
      split at hr
      next => simp at hr
      next hh =>
        have hv : s = v := by simpa using hr
        by_cases hle : s + 1 ≤ l.head
        · exact absurd (h.1 (s + 1) (by omega) hle (by omega)) hp
        · omega

/-- Opening gives the state at the head or fails, whatever it starts from. -/
theorem open_whole (l : Log) (h : Inv l) (s v : Nat) (hs : s ≤ l.head)
    (ho : openAt l s = some v) : v = l.head :=
  replay_whole l h _ s v hs ho

theorem replay_opens (l : Log) (h : Inv l) (fuel : Nat) :
    ∀ s, l.horizon ≤ s + 1 → s ≤ l.head → l.head < s + fuel → replay l fuel s = some l.head := by
  induction fuel with
  | zero => intro s _ hs hf; omega
  | succ n ih =>
    intro s hh hs hf
    simp only [replay]
    by_cases hle : s + 1 ≤ l.head
    · simp only [h.1 (s + 1) (by omega) hle hh, ite_true]
      exact ih (s + 1) (by omega) hle (by omega)
    · have hp := h.2.1 (s + 1) (by omega)
      have hn : ¬ s + 1 < l.horizon := by omega
      have he : s = l.head := by omega
      rw [hp]
      simp only [Bool.false_eq_true, ite_false, hn]
      exact congrArg some he

/-- A root at the horizon or after it opens the log. -/
theorem root_opens (l : Log) (h : Inv l) (r : Nat) (hr : r ≤ l.head) (hh : l.horizon ≤ r) :
    openAt l r = some l.head :=
  replay_opens l h _ r (by omega) hr (by omega)

inductive Step : Log → Log → Prop where
  /-- A commit -/
  | commit (l : Log) : Step l { l with
      head := l.head + 1, present := fun s => s == l.head + 1 || l.present s }
  /-- A root at the head. Older ones go once two later ones are kept -/
  | root (l : Log) (kept : List Nat) : Step l { l with roots := kept }
  /-- A mark at or below a root, before any delete -/
  | mark (l : Log) (r h : Nat) (hm : r ∈ l.roots) (hr : r ≤ l.head) (hh : h ≤ r) :
      Step l { l with horizon := max l.horizon h }
  /-- One batch below the marked horizon -/
  | delete (l : Log) (d : Nat) (hd : d < l.horizon) :
      Step l { l with present := fun s => s != d && l.present s }

theorem step_inv (l l' : Log) (h : Inv l) (hs : Step l l') : Inv l' := by
  obtain ⟨h1, h2, h3⟩ := h
  cases hs with
  | commit =>
    refine ⟨fun s h0 hle hh => ?_, fun s hlt => ?_, by simp only; omega⟩
    · by_cases he : s = l.head + 1
      · simp [he]
      · simp only at hle hh
        simp [h1 s h0 (by omega) hh]
    · simp only at hlt
      simp [h2 s (by omega)]
      omega
  | root => exact ⟨h1, h2, h3⟩
  | mark r x hm hr hh =>
    refine ⟨fun s h0 hle hx => h1 s h0 hle ?_, h2, ?_⟩
    · simp only at hx; omega
    · simp only; omega
  | delete d hd =>
    refine ⟨fun s h0 hle hh => ?_, fun s hlt => ?_, h3⟩
    · simp only at hle hh
      have : s ≠ d := by omega
      simp [h1 s h0 hle hh, this]
    · simp only at hlt
      simp [h2 s hlt]

inductive Reach : Log → Prop where
  | empty : Reach ⟨0, fun _ => false, 0, []⟩
  | step (l l' : Log) : Reach l → Step l l' → Reach l'

/-- After any steps, in any order and by any processes, batches are missing only below a mark. -/
theorem reach_inv (l : Log) (h : Reach l) : Inv l := by
  induction h with
  | empty => exact ⟨fun s h0 hle _ => by simp only at hle; omega, fun _ _ => rfl, Nat.le_refl 0⟩
  | step l l' _ hs ih => exact step_inv l l' ih hs

/-- Without the mark, a deleted batch looks like the end of the log. -/
theorem mark_needed :
    openAt ⟨2, fun s => s == 1, 0, [2]⟩ 1 = some 1 := by decide

end Wvlet.LogRoots.Truncation
