/-
Licensed under the Apache License, Version 2.0.

Model of a job's record in the job store (`JobStore.write` and `JobStore.recover`): state changes are
fenced by the job's attempt, and a restart ends what the previous process left, except for the flow
runs and machine tasks that hadn't started: they wait again, under a new attempt. A machine task that
runs goes on, since it runs outside the server, and so does a query that the cluster's exchange store
keeps, under a new attempt.
-/

namespace Wvlet.JobQueue

inductive JobState where
  | queued | running | finished | failed | canceled | lost
  deriving DecidableEq, Repr

namespace JobState

def name : JobState → String
  | queued => "QUEUED"
  | running => "RUNNING"
  | finished => "FINISHED"
  | failed => "FAILED"
  | canceled => "CANCELED"
  | lost => "LOST"

def isFinished : JobState → Bool
  | queued | running => false
  | _ => true

def all : List JobState := [queued, running, finished, failed, canceled, lost]

end JobState

/-- A job's row, as far as the fencing depends on it. -/
structure Record where
  state : JobState
  attempt : Nat
  deriving DecidableEq, Repr

/-- `JobWrite.Start`, `Finish`, `Requeue`, `Resume`, and `Launch`, each naming its attempt. -/
inductive Write where
  | start (attempt : Nat)
  | finish (attempt : Nat) (state : JobState)
  | requeue (attempt : Nat)
  | resume (attempt : Nat)
  | launch (attempt : Nat)
  deriving Repr

/-- Whether the write applies, and the row after it. -/
def Write.apply : Write → Record → Bool × Record
  | .start a, r =>
    if r.attempt = a ∧ r.state = .queued then (true, { r with state := .running }) else (false, r)
  | .finish a st, r =>
    if r.attempt = a ∧ r.state.isFinished = false ∧ st.isFinished = true then
      (true, { r with state := st })
    else (false, r)
  | .requeue a, r =>
    if r.attempt = a ∧ r.state = .queued then (true, { r with attempt := a + 1 }) else (false, r)
  -- Of a queued one, the start didn't reach the store
  | .resume a, r =>
    if r.attempt = a ∧ r.state.isFinished = false then
      (true, { state := .running, attempt := a + 1 })
    else (false, r)
  -- Keeps the token of the attempt's process beside the row. Without it, none is launched
  | .launch a, r => (decide (r.attempt = a ∧ r.state = .queued), r)

/-- A server restart: a query of the previous process ends as failed. -/
def restart (r : Record) : Record :=
  if r.state.isFinished then r else ((Write.finish r.attempt .failed).apply r).2

/-- A finished job never changes again. -/
theorem finished_final (w : Write) (r : Record) (h : r.state.isFinished = true) :
    w.apply r = (false, r) := by
  cases w with
  | start a => cases hs : r.state <;> simp_all [Write.apply, JobState.isFinished]
  | finish a st => simp [Write.apply, h]
  | requeue a => cases hs : r.state <;> simp_all [Write.apply, JobState.isFinished]
  | resume a => simp [Write.apply, h]
  | launch a => cases hs : r.state <;> simp_all [Write.apply, JobState.isFinished]

/-- A report of another attempt changes nothing. -/
theorem stale_rejected (a : Nat) (r : Record) (h : r.attempt ≠ a) (st : JobState) :
    (Write.start a).apply r = (false, r) ∧ (Write.finish a st).apply r = (false, r) ∧
      (Write.requeue a).apply r = (false, r) ∧ (Write.resume a).apply r = (false, r) ∧
      (Write.launch a).apply r = (false, r) := by
  simp [Write.apply, h]

/-- A runner that lost its job before starting it can't start it any more. -/
theorem requeue_fences (r r' : Record) (h : (Write.requeue r.attempt).apply r = (true, r')) :
    (Write.start r.attempt).apply r' = (false, r') := by
  simp only [Write.apply] at h
  split at h
  next => injection h with _ h; subst h; simp [Write.apply]
  next => simp at h

/--
A query that goes on after a restart runs, and no report of the process that ran it before, late or
repeated, starts, ends, or resumes it.
-/
theorem resume_fences (r r' : Record) (st : JobState)
    (h : (Write.resume r.attempt).apply r = (true, r')) :
    r'.state = .running ∧ (Write.start r.attempt).apply r' = (false, r') ∧
      (Write.finish r.attempt st).apply r' = (false, r') ∧
      (Write.resume r.attempt).apply r' = (false, r') := by
  simp only [Write.apply] at h
  split at h
  next => injection h with _ h; subst h; simp [Write.apply]
  next => simp at h

/-- How many of the writes, applied in order, start the job. -/
def starts : List Write → Record → Nat
  | [], _ => 0
  | w :: ws, r =>
    let n := starts ws (w.apply r).2
    match w with
    | .start _ => if (w.apply r).1 then n + 1 else n
    | .finish _ _ | .requeue _ | .resume _ | .launch _ => n

theorem starts_not_queued (ws : List Write) : ∀ r : Record, r.state ≠ .queued → starts ws r = 0 := by
  induction ws with
  | nil => intro r _; rfl
  | cons w ws ih =>
    intro r h
    cases w with
    | start a => simp [starts, Write.apply, h, ih r h]
    | finish a st =>
      simp only [starts, Write.apply]
      split
      next hc => apply ih; intro hq; simp only at hq; rw [hq] at hc; simp [JobState.isFinished] at hc
      next => exact ih r h
    | requeue a => simp [starts, Write.apply, h, ih r h]
    | resume a =>
      simp only [starts, Write.apply]
      split
      next => apply ih; simp
      next => exact ih r h
    | launch a => simpa [starts, Write.apply] using ih r h

/-- Whatever reports arrive, repeated or late, a job starts at most once. -/
theorem starts_le_one (ws : List Write) : ∀ r : Record, starts ws r ≤ 1 := by
  induction ws with
  | nil => intro r; simp [starts]
  | cons w ws ih =>
    intro r
    cases w with
    | start a =>
      simp only [starts, Write.apply]
      split
      next => simp [starts_not_queued ws { r with state := .running } (by simp)]
      next => simpa using ih r
    | finish a st => simpa [starts] using ih _
    | requeue a => simpa [starts] using ih _
    | resume a => simpa [starts] using ih _
    | launch a => simpa [starts] using ih _

/-- After a restart no report of the previous process starts or changes the job. -/
theorem restart_final (r : Record) (w : Write) : w.apply (restart r) = (false, restart r) := by
  apply finished_final
  unfold restart
  split
  next h => exact h
  next h =>
    have h' : r.state.isFinished = false := by simpa using h
    have hf : JobState.failed.isFinished = true := rfl
    simp only [Write.apply, h', hf, and_self, ite_true]

/--
A server restart, for a flow run: one that ran is lost, since nothing tells how far it got, and one
that waited waits again under a new attempt.
-/
def restartFlow (r : Record) : Record :=
  match r.state with
  | .queued => { r with attempt := r.attempt + 1 }
  | .running => { r with state := .lost }
  | _ => r

/-- No report of the previous process changes a flow run after a restart. -/
theorem restartFlow_final (r : Record) (st : JobState) :
    (Write.start r.attempt).apply (restartFlow r) = (false, restartFlow r) ∧
      (Write.finish r.attempt st).apply (restartFlow r) = (false, restartFlow r) := by
  cases hs : r.state <;> simp [restartFlow, Write.apply, hs, JobState.isFinished]

/-- A flow run that started before the restart never starts again. -/
theorem restartFlow_once (r : Record) (h : r.state ≠ .queued) (ws : List Write) :
    starts ws (restartFlow r) = 0 := by
  apply starts_not_queued
  cases hs : r.state <;> simp_all [restartFlow]

/--
A server restart, for a machine task: its runner goes on without the server, so a running one stays,
and one that waited waits again under a new attempt, whether or not a runner had it.
-/
def restartTask (r : Record) : Record :=
  match r.state with
  | .queued => { r with attempt := r.attempt + 1 }
  | _ => r

/-- A task that waited isn't started by a runner that got it before the restart. -/
theorem restartTask_fences (r : Record) (h : r.state = .queued) :
    (Write.start r.attempt).apply (restartTask r) = (false, restartTask r) := by
  simp [restartTask, Write.apply, h]

/-- A task that started before the restart never starts again, and its runner still ends it. -/
theorem restartTask_running (r : Record) (h : r.state = .running) (st : JobState)
    (hs : st.isFinished = true) (ws : List Write) :
    starts ws (restartTask r) = 0 ∧
      (Write.finish r.attempt st).apply (restartTask r) = (true, { r with state := st }) := by
  have he : restartTask r = r := by simp [restartTask, h]
  rw [he]
  have hr : r.state.isFinished = false := by rw [h]; rfl
  exact ⟨starts_not_queued ws r (by simp [h]), by simp [Write.apply, hr, hs]⟩

end Wvlet.JobQueue
