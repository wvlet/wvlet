# Flow runs: only the owner changes a run

## Goals

- A process that paused past its lease and lost its run to a sweep or a resume can't overwrite the run when it wakes up, and stops running its stages.
- Two resumes of one run can't both win.

## Background

- `FlowRunStore.save` replaces the record whoever calls it. `FlowRunRetention.sweep` marks a run failed once its 60 s lease expires, and a user can resume it, while the first process is only paused (a laptop's sleep, a stopped VM).
- Activity items and server jobs are already fenced by an attempt id. Runs aren't, in any of the four stores.
- A run may be recorded by several processes and wvlet versions sharing a store, so records without the new field must keep working.

## Design

Lane: Standard. The user approved the direction on 2026-12-23 (new optional field in the run record, rejected saves, the process stops, Lean model first).

- Each execution of a run (a start or a resume) has a new id, recorded as the run's optional `owner`.
- An execution takes a run with a compare-and-set: it names the record it saw. That works only if the run is unchanged since then and isn't live. Of two resumes, one wins and the other fails with a clear error.
- Later saves and lease refreshes apply only while the run is recorded with the same owner. A deleted run isn't brought back.
- A sweep takes the run over like a resume, under an id of its own, so the paused process loses it. A run that woke up since the sweep read it stays running.
- An expired lease alone takes nothing away: a process that wakes up before anyone took its run goes on.
- An execution that finds out it lost its run stops its stages (cancels their statements, interrupts their workers), records nothing, sends no notification, starts no jump, and fails with `FLOW_RUN_LOST`. It finds out at its next save or lease refresh.
- Records without an owner (older versions, and runs that ended before they started) behave as before, and an execution can take them over.
- The rule is one function that every store applies in its own transaction. The file store checks and writes under a lock within one process only, as its slot claims do.
- The Lean model covers takeover, wake-up, sweep, deletion, and ownerless records; its traces are replayed on every store.

## Alternatives and Why Not?

- **Reject saves once the lease expired, without an owner.** A process that slept but lost nothing would fail its run for no reason, and clocks would decide correctness.
- **Let the old process wait for its stages to finish.** They write the same run tables as the new owner's stages, so stopping early is safer.

## Limits

- Statements that already ran, or that the engine can't cancel, keep their effects: ownership protects the record, not a stage's external effects.
- A wvlet version from before this change doesn't check owners when it saves to a shared store.
