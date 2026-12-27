/-
Licensed under the Apache License, Version 2.0.

Model of how the server starts a process (a querier) for one task of a pool
(`wvlet.lang.server.job.MachineTasks` and its `QuerierLauncher`).

A request to launch can be lost, arrive late, or arrive twice, so any number of processes may hold an
attempt, and each asks the server before it runs the command. The server stores which process it let
go on, with the start of the task, so it knows that one after a restart too. How often it launched a
task is only in memory.

A launched process gets a code that it uses once, to claim the launch. Where others can read the code, a
second process that shows it means that the first may be a stranger, so the launch is given up.
-/

namespace Wvlet.JobQueue.Launch

inductive Phase where
  | waiting
  /-- A launch was requested, and its process has until `deadline` to start the task -/
  | launching (deadline : Nat)
  | running
  | ended
  deriving DecidableEq, Repr

structure State where
  phase : Phase := .waiting
  attempt : Nat := 0
  /-- How often the task was launched since the server started -/
  launches : Nat := 0
  /-- The process that used the code of the current launch -/
  claimed : Option Nat := none
  /-- The process that has the task, once one started it -/
  holder : Option Nat := none
  /-- The processes that were told to run the command, over all attempts and restarts -/
  ran : List Nat := []
  deriving Repr

structure Config where
  /-- How long a launched process has to start its task -/
  timeout : Nat
  /-- How often a task is launched until it fails -/
  maxLaunches : Nat
  /-- Whether others can read the code of a launch -/
  exposed : Bool := false

/-- Requests a process for a task that waits, once the pool has room (`Placement`). -/
def launch (c : Config) (now : Nat) (s : State) : State :=
  if s.phase = .waiting then
    { s with phase := .launching (now + c.timeout), launches := s.launches + 1 }
  else s

/--
Process `p` wants to run the command under attempt `a`. The one that claimed a launch that is still
expected may. It may ask again, since the answer can be lost. All others are refused.
-/
def start (a p : Nat) (s : State) : Bool × State :=
  if s.attempt = a then
    match s.phase with
    | .launching _ =>
      if s.claimed = some p then
        (true, { s with phase := .running, holder := some p, ran := p :: s.ran })
      else (false, s)
    | .running => if s.holder = some p then (true, { s with ran := p :: s.ran }) else (false, s)
    | _ => (false, s)
  else (false, s)

/-- The launch of attempt `a` failed, or its process ended before it started the task. -/
def failed (c : Config) (a : Nat) (s : State) : State :=
  match s.phase with
  | .launching _ =>
    if s.attempt = a then
      if s.launches < c.maxLaunches then { s with phase := .waiting, attempt := s.attempt + 1, claimed := none }
      else { s with phase := .ended }
    else s
  | _ => s

/--
Process `p` shows the code of attempt `a`. The first one has the launch, and may show it again, since
the answer can be lost.
-/
def claim (c : Config) (now a p : Nat) (s : State) : Bool × State :=
  if s.attempt = a then
    match s.phase with
    | .launching deadline =>
      if s.claimed = none then
        if now ≤ deadline then (true, { s with claimed := some p }) else (false, s)
      else if s.claimed = some p then (true, s)
      else (false, if c.exposed then failed c a s else s)
    | .running =>
      if s.claimed = some p then (true, s)
      else (false, if c.exposed then { s with phase := .ended } else s)
    | _ => (false, s)
  else (false, s)

/-- A launch whose process didn't start the task in time counts as failed. -/
def expire (c : Config) (now : Nat) (s : State) : State :=
  match s.phase with
  | .launching deadline => if deadline < now then failed c s.attempt s else s
  | _ => s

/-- The process of attempt `a` reported the end, or was lost. Neither is ever run again. -/
def finish (a : Nat) (s : State) : State :=
  if s.attempt = a ∧ s.phase = .running then { s with phase := .ended } else s

/--
Process `p` ended without a report, and what it ran has stopped. That says something about the task
only if `p` is the one that has it: another one was refused.
-/
def exited (p : Nat) (s : State) : State :=
  if s.phase = .running ∧ s.holder = some p then { s with phase := .ended } else s

/-- A running task ends when its process reports that it stopped, others at once. -/
def cancel (s : State) : State := if s.phase = .running then s else { s with phase := .ended }

/-- A server restart. The processes go on without the server. -/
def restart (s : State) : State :=
  match s.phase with
  | .waiting | .launching _ =>
    { s with phase := .waiting, attempt := s.attempt + 1, launches := 0, claimed := none, holder := none }
  | _ => { s with launches := 0 }

inductive Event where
  | launch (now : Nat)
  | claim (now attempt process : Nat)
  | start (attempt process : Nat)
  | failed (attempt : Nat)
  | expire (now : Nat)
  | finish (attempt : Nat)
  | exited (process : Nat)
  | cancel
  | restart

def Event.apply (c : Config) : Event → State → State
  | .launch now, s => Launch.launch c now s
  | .claim now a p, s => (Launch.claim c now a p s).2
  | .start a p, s => (Launch.start a p s).2
  | .failed a, s => Launch.failed c a s
  | .expire now, s => Launch.expire c now s
  | .finish a, s => Launch.finish a s
  | .exited p, s => Launch.exited p s
  | .cancel, s => Launch.cancel s
  | .restart, s => Launch.restart s

inductive Reachable (c : Config) : State → Prop where
  | init : Reachable c {}
  | step {s : State} (e : Event) : Reachable c s → Reachable c (e.apply c s)

/-- No one ran a task that waits for a process, and the holder is who runs it. -/
def Inv (s : State) : Prop :=
  (∀ p ∈ s.ran, ∀ q ∈ s.ran, p = q) ∧
  (s.phase = .waiting ∨ (∃ d, s.phase = .launching d) → s.ran = []) ∧
  (∀ p, s.phase = .running → s.holder = some p → ∀ q ∈ s.ran, q = p)

theorem failed_inv {c : Config} {a : Nat} {s : State} (h : Inv s) : Inv (failed c a s) := by
  unfold failed
  split
  next d hd =>
    have he : s.ran = [] := h.2.1 (Or.inr ⟨d, hd⟩)
    split
    · split <;> simp [Inv, he]
    · exact h
  next => exact h

theorem inv {c : Config} {s : State} (h : Reachable c s) : Inv s := by
  induction h with
  | init => simp [Inv]
  | @step s e _ ih =>
    cases e with
    | launch now =>
      simp only [Event.apply, launch]
      split
      next hw => simp [Inv, ih.2.1 (Or.inl hw)]
      next => exact ih
    | claim now a p =>
      simp only [Event.apply, claim]
      split
      next =>
        split
        next d hd =>
          have he : s.ran = [] := ih.2.1 (Or.inr ⟨d, hd⟩)
          split
          · split
            · simp [Inv, he]
            · exact ih
          · split
            · exact ih
            · split
              · exact failed_inv ih
              · exact ih
        next =>
          split
          · exact ih
          · split
            · exact ⟨ih.1, by simp, by simp⟩
            · exact ih
        next => exact ih
      next => exact ih
    | start a p =>
      simp only [Event.apply, start]
      split
      next =>
        split
        next d hd =>
          split
          · simp [Inv, ih.2.1 (Or.inr ⟨d, hd⟩)]
          · exact ih
        next hr =>
          split
          next hp =>
            have hq := ih.2.2 p hr hp
            refine ⟨?_, by simp [hr], ?_⟩
            · intro x hx y hy
              have : ∀ z ∈ p :: s.ran, z = p := by
                intro z hz
                rcases List.mem_cons.mp hz with rfl | hz
                · rfl
                · exact hq z hz
              rw [this x hx, this y hy]
            · intro x _ hx z hz
              have hxp : p = x := by simpa [hp] using hx
              subst hxp
              rcases List.mem_cons.mp hz with rfl | hz
              · rfl
              · exact hq z hz
          next => exact ih
        next => exact ih
      next => exact ih
    | failed a => exact failed_inv ih
    | expire now =>
      simp only [Event.apply, expire]
      split
      · split
        · exact failed_inv ih
        · exact ih
      · exact ih
    | finish a =>
      simp only [Event.apply, finish]
      split
      · exact ⟨ih.1, by simp, by simp⟩
      · exact ih
    | exited p =>
      simp only [Event.apply, exited]
      split
      · exact ⟨ih.1, by simp, by simp⟩
      · exact ih
    | cancel =>
      simp only [Event.apply, cancel]
      split
      · exact ih
      · exact ⟨ih.1, by simp, by simp⟩
    | restart =>
      simp only [Event.apply, restart]
      split
      next hw => simp [Inv, ih.2.1 (Or.inl hw)]
      next d hd => simp [Inv, ih.2.1 (Or.inr ⟨d, hd⟩)]
      next h1 h2 =>
        refine ⟨ih.1, ?_, ih.2.2⟩
        rintro (hw | ⟨d, hd⟩)
        · exact absurd hw h1
        · exact absurd hd (h2 d)

/--
Whatever is launched, however often, late, or twice, and wherever the server restarts: one process at
most is ever told to run the command. It runs it once, as it is one process.
-/
theorem one_process {c : Config} {s : State} (h : Reachable c s) {p q : Nat}
    (hp : p ∈ s.ran) (hq : q ∈ s.ran) : p = q := (inv h).1 p hp q hq

/-- Who is told to go on is counted in `ran`, so `one_process` speaks of every answer. -/
theorem accepted_ran {a p : Nat} {s : State} (h : (start a p s).1 = true) :
    p ∈ (start a p s).2.ran := by
  unfold start at *
  split at h
  next ha =>
    simp only [ha, ite_true]
    split at h
    next => split at h <;> simp_all
    next => split at h <;> simp_all
    next => cases h
  next => cases h

/-- Only the process that used the code of the launch can start the task. -/
theorem start_claimed {a p d : Nat} {s : State} (hl : s.phase = .launching d)
    (h : (start a p s).1 = true) : s.claimed = some p := by
  unfold start at h
  simp only [hl] at h
  split at h
  · split at h
    · assumption
    · cases h
  · cases h

/-- Once a process used the code, no other one can, whatever the state is. -/
theorem claimed_once {c : Config} {now a p q : Nat} {s : State} (h : s.claimed = some q) (hn : p ≠ q) :
    (claim c now a p s).1 = false := by
  have h' : ¬ q = p := fun e => hn e.symm
  simp only [claim, h, Option.some.injEq, h', reduceCtorEq, ite_false]
  split
  · split <;> rfl
  · rfl

/-- The process that used the code may show it again. -/
theorem claim_repeat {c : Config} {now later a p : Nat} {s : State}
    (h : (claim c now a p s).1 = true) : (claim c later a p (claim c now a p s).2).1 = true := by
  unfold claim at *
  split at h
  next ha =>
    split at h
    next d hd =>
      split at h
      next hc =>
        split at h
        next ht => simp [ha, hd, hc, ht]
        next => cases h
      next hc =>
        split at h
        next hp => simp [ha, hd, hp]
        next => cases h
    next hr =>
      split at h
      next hp => simp [ha, hr, hp]
      next => cases h
    next => cases h
  next => cases h

/-- After the deadline no process gets the launch, also before the server gave it up. -/
theorem late_claim_refused {c : Config} {now a p d : Nat} {s : State} (hl : s.phase = .launching d)
    (hc : s.claimed = none) (ht : d < now) : claim c now a p s = (false, s) := by
  have : ¬ now ≤ d := by omega
  simp [claim, hl, hc, this]

/-- Where others can read the code, a second use of it takes the launch from the first process. -/
theorem contested_fences {c : Config} {now p q r d : Nat} {s : State} (he : c.exposed = true)
    (hl : s.phase = .launching d) (hc : s.claimed = some q) (hn : p ≠ q) :
    (start s.attempt r (claim c now s.attempt p s).2).1 = false := by
  have h' : ¬ q = p := fun e => hn e.symm
  simp only [claim, hl, hc, he, Option.some.injEq, h', reduceCtorEq, ite_true, ite_false, failed]
  split <;> simp [start]

/-- After the start, such a second use ends the task: the first process may not even ask again. -/
theorem contested_ends {c : Config} {now p q r : Nat} {s : State} (he : c.exposed = true)
    (hr : s.phase = .running) (hc : s.claimed = some q) (hn : p ≠ q) :
    (start s.attempt r (claim c now s.attempt p s).2).1 = false := by
  have h' : ¬ q = p := fun e => hn e.symm
  simp [claim, hr, hc, he, h', start]

/-- A process of an earlier launch is refused, and changes nothing. -/
theorem late_refused {a p : Nat} {s : State} (h : s.attempt ≠ a) : start a p s = (false, s) := by
  simp [start, h]

/-- After a failed launch, or one that took too long, its process can't start the task any more. -/
theorem failed_fences {c : Config} {p d : Nat} {s : State} (h : s.phase = .launching d) :
    (start s.attempt p (failed c s.attempt s)).1 = false := by
  simp only [failed, h, ite_true]
  split <;> simp [start]

/-- The process that has the task may ask again. -/
theorem repeat_accepted {a p : Nat} {s : State} (h : (start a p s).1 = true) :
    (start a p (start a p s).2).1 = true := by
  unfold start at *
  split at h
  next ha =>
    simp only [ha, ite_true]
    split at h
    next => split at h <;> simp_all
    next hr => split at h <;> simp_all
    next => cases h
  next => cases h

/-- The end of a process that was refused doesn't end the task of the one that runs it. -/
theorem refused_exit {p q : Nat} {s : State} (h : s.holder = some q) (hn : p ≠ q) :
    exited p s = s := by
  have : ¬ q = p := fun e => hn e.symm
  simp [exited, h, this]

/-- After a restart no process that was launched before it starts a task that didn't run yet. -/
theorem restart_fences {a p : Nat} {s : State} (h : a ≤ s.attempt) (hr : s.phase ≠ .running) :
    (start a p (restart s)).1 = false := by
  have hn : s.attempt + 1 ≠ a := by omega
  cases hs : s.phase <;> simp_all [restart, start]

/-- Of a task that runs, a restart changes no answer: only the process that has it may ask again. -/
theorem restart_keeps {a p : Nat} {s : State} (hr : s.phase = .running) :
    (start a p (restart s)).1 = (start a p s).1 := by
  simp only [restart, hr, start]
  split <;> try rfl
  split <;> rfl

/-- A task that can't be launched fails after `maxLaunches`, and doesn't go on forever. -/
theorem launches_bounded {c : Config} (hc : 0 < c.maxLaunches) {s : State} (h : Reachable c s) :
    s.launches ≤ c.maxLaunches ∧ (s.phase = .waiting → s.launches < c.maxLaunches) := by
  have hf : ∀ (a : Nat) (s : State),
      (s.launches ≤ c.maxLaunches ∧ (s.phase = .waiting → s.launches < c.maxLaunches)) →
      ((failed c a s).launches ≤ c.maxLaunches ∧
        ((failed c a s).phase = .waiting → (failed c a s).launches < c.maxLaunches)) := by
    intro a s ih
    unfold failed
    split
    · split
      · split
        next hl => exact ⟨ih.1, fun _ => hl⟩
        next => exact ⟨ih.1, by simp⟩
      · exact ih
    · exact ih
  induction h with
  | init => exact ⟨Nat.zero_le _, fun _ => hc⟩
  | @step s e _ ih =>
    cases e with
    | launch now =>
      simp only [Event.apply, launch]
      split
      next hw => exact ⟨ih.2 hw, by simp⟩
      next => exact ih
    | claim now a p =>
      simp only [Event.apply, claim]
      split
      · split
        · split
          · split
            · exact ⟨ih.1, ih.2⟩
            · exact ih
          · split
            · exact ih
            · split
              · exact hf a s ih
              · exact ih
        · split
          · exact ih
          · split
            · exact ⟨ih.1, by simp⟩
            · exact ih
        · exact ih
      · exact ih
    | start a p =>
      simp only [Event.apply, start]
      split
      · split
        · split
          · exact ⟨ih.1, by simp⟩
          · exact ih
        · split
          · exact ih
          · exact ih
        · exact ih
      · exact ih
    | failed a => exact hf a s ih
    | expire now =>
      simp only [Event.apply, expire]
      split
      · split
        · exact hf _ s ih
        · exact ih
      · exact ih
    | finish a =>
      simp only [Event.apply, finish]
      split
      · exact ⟨ih.1, by simp⟩
      · exact ih
    | exited p =>
      simp only [Event.apply, exited]
      split
      · exact ⟨ih.1, by simp⟩
      · exact ih
    | cancel =>
      simp only [Event.apply, cancel]
      split
      · exact ih
      · exact ⟨ih.1, by simp⟩
    | restart =>
      simp only [Event.apply, restart]
      split
      · exact ⟨Nat.zero_le _, fun _ => hc⟩
      · exact ⟨Nat.zero_le _, fun _ => hc⟩
      · exact ⟨Nat.zero_le _, fun _ => hc⟩

end Wvlet.JobQueue.Launch
