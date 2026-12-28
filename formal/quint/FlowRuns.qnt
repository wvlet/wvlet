// The life of one flow run whose executions may die, stall, and be replaced: can a stage's rows land
// twice, and does the run end?
//
// It joins what Lean proves apart: who may change the run's record (`FlowRun/Ownership.lean`) and
// that one request commits once (`LogCatalog/Requests.lean`), with the retries, timeouts, and
// restarts of `FlowExecutor` and `FlowRunState` between them.
//
// See README.md for the runs, and what is left out.
module FlowRuns {
  /// Stage 0 saves the run's table, and stage 1 reads it and appends to a table that stays
  pure val Stages = Set(0, 1)
  /// A stage's first attempt and one retry
  pure val Attempts = 2

  /// A stage's attempts commit under one request id
  const UsesRequests: bool
  /// The rules of wvlet/wvlet#3966 and #3967: a run that resumes, or starts again, keeps the ids
  const ResumeKeepsRequests: bool
  const RestartKeepsRequests: bool
  /// `FlowRunStore.maySave`: only the execution that owns the run changes its record
  const ChecksOwner: bool
  /// A run that starts again checks once more whether it may run at all: its `depends on`, and the
  /// limit of its flow's runs
  const RestartChecksGates: bool
  /// How often a person resumes a run that failed, a process dies, a live one's lease expires, an attempt times out, and an attempt
  /// fails, before or after its commit
  const Resumes: int
  const Deaths: int
  const Stalls: int
  const Timeouts: int
  const Failures: int

  pure val Executions = 1.to(Resumes + Deaths + Stalls + 1)

  /// `ended` is the number of the last attempt that ended. `request` names the execution that made it
  type Stage = { state: str, ended: int, request: int }
  type Record = { owner: int, running: bool, fresh: bool, stages: int -> Stage }
  /// "new", "read" (it saw the record), "running", "done", "lost", or "dead"
  type Execution = { phase: str, seen: Set[Record], stages: int -> Stage }
  /// "started", "writing" (it found no commit of its request), "succeeded", or "failed"
  type Attempt = { by: int, stage: int, n: int, phase: str }
  type Commit = { stage: int, request: int, by: int, n: int }

  // The run store: the record (at most one)
  var record: Set[Record]
  // The L-Store log
  var log: Set[Commit]
  var executions: int -> Execution
  // Attempts in any process, also of executions that are gone
  var attempts: Set[Attempt]
  var left: { resumes: int, deaths: int, stalls: int, timeouts: int, failures: int }

  pure val NoStages: int -> Stage = Stages.mapBy(_ => { state: "pending", ended: 0, request: 0 })

  action init = all {
    record' = Set(),
    log' = Set(),
    executions' = Executions.mapBy(_ => { phase: "new", seen: Set(), stages: NoStages }),
    attempts' = Set(),
    left' = { resumes: Resumes, deaths: Deaths, stalls: Stalls, timeouts: Timeouts, failures: Failures },
  }

  action setExecution(e: int, x: Execution): bool = executions' = executions.set(e, x)

  // ---- Executions ----

  /// The server, or a person, starts the next execution once no earlier one is alive on the record
  action read(e: int): bool = all {
    executions.get(e).phase == "new",
    1.to(e - 1).forall(o => executions.get(o).phase != "new"),
    record.forall(r => r.running and not(r.fresh)),
    // Nobody starts a run twice before its record exists, unless the first process died
    record == Set() implies 1.to(e - 1).forall(o => Set("dead", "lost").contains(executions.get(o).phase)),
    setExecution(e, { ...executions.get(e), phase: "read", seen: record }),
    record' = record, log' = log, attempts' = attempts, left' = left,
  }

  action resumeFailed(e: int): bool = all {
    left.resumes > 0,
    executions.get(e).phase == "new",
    1.to(e - 1).forall(o => executions.get(o).phase != "new"),
    record.exists(r => not(r.running) and Stages.exists(s => r.stages.get(s).state == "failed")),
    setExecution(e, { ...executions.get(e), phase: "read", seen: record }),
    left' = { ...left, resumes: left.resumes - 1 },
    record' = record, log' = log, attempts' = attempts,
  }

  def hasEnded(seen: Set[Record]): bool =
    seen.exists(r => Stages.exists(s => r.stages.get(s).ended > 0))

  /// `FlowRunState.start`: a run in which nothing had ended starts again, and any other resumes
  def stagesOf(e: int, seen: Set[Record]): int -> Stage = {
    val resumes = hasEnded(seen)
    val keeps = if (resumes) ResumeKeepsRequests else RestartKeepsRequests
    Stages.mapBy(s => {
      val old = seen.map(r => r.stages.get(s))
      if (resumes and old.exists(x => x.state == "success")) old.getOnlyElement()
      else { state: "pending", ended: 0,
        request: if (keeps and old != Set()) old.getOnlyElement().request else e }
    })
  }

  def sameSave(a: Record, b: Record): bool = { ...a, fresh: true } == { ...b, fresh: true }

  def mayStart(seen: Set[Record]): bool = (record == Set() and seen == Set()) or
    record.exists(r => not(r.running and r.fresh) and seen.exists(x => sameSave(r, x)))

  /// `FlowRunStore.start`, a compare-and-set on the record it saw. Who is refused may try again
  action start(e: int): bool = {
    val me = executions.get(e)
    val may = mayStart(me.seen)
    val stages = stagesOf(e, me.seen)
    all {
      me.phase == "read",
      setExecution(e, if (may) { phase: "running", seen: Set(), stages: stages } else { ...me, phase: "new", seen: Set() }),
      record' = if (may) Set({ owner: e, running: true, fresh: true, stages: stages }) else record,
      log' = log, attempts' = attempts, left' = left,
    }
  }

  /// The run may not run now, as another one has the slot or X of `depends on X` is running
  action skip(e: int): bool = {
    val me = executions.get(e)
    val stages = Stages.mapBy(_ => { state: "skipped", ended: 0, request: 0 })
    all {
      me.phase == "read",
      me.seen == Set() or (RestartChecksGates and not(hasEnded(me.seen))),
      mayStart(me.seen),
      setExecution(e, { phase: "done", seen: Set(), stages: stages }),
      record' = Set({ owner: e, running: false, fresh: true, stages: stages }),
      log' = log, attempts' = attempts, left' = left,
    }
  }

  /// A stage starts once the stages it reads succeeded, and a retry once the attempt before ended.
  /// The record says so only after the next event
  action launch(e: int, s: int): bool = {
    val me = executions.get(e)
    val stage = me.stages.get(s)
    all {
      me.phase == "running",
      Set("pending", "retrying").contains(stage.state),
      s == 0 or me.stages.get(0).state == "success",
      setExecution(e, { ...me, stages: me.stages.set(s, { ...stage, state: "running" }) }),
      attempts' = attempts.union(Set({ by: e, stage: s, n: stage.ended + 1, phase: "started" })),
      record' = record, log' = log, left' = left,
    }
  }

  /// What follows from an event: the new state is saved, unless another execution has the run
  action save(e: int, stages: int -> Stage): bool = {
    val done = Stages.forall(s => stages.get(s).state == "success") or
      Stages.exists(s => stages.get(s).state == "failed")
    val may = not(ChecksOwner) or record.exists(r => r.owner == e)
    all {
      record' = if (may) Set({ owner: e, running: not(done), fresh: true, stages: stages }) else record,
      setExecution(e, { ...executions.get(e), stages: stages,
        phase: if (not(may)) "lost" else if (done) "done" else "running" }),
    }
  }

  def after(stage: Stage, ok: bool): Stage = {
    ...stage,
    ended: stage.ended + 1,
    state: if (ok) "success" else if (stage.ended + 1 < Attempts) "retrying" else "failed",
  }

  /// The result of the running attempt arrives
  action attemptEnds(e: int, s: int): bool = {
    val me = executions.get(e)
    val stage = me.stages.get(s)
    nondet a = attempts.oneOf()
    all {
      me.phase == "running",
      stage.state == "running",
      a.by == e, a.stage == s, a.n == stage.ended + 1,
      Set("succeeded", "failed").contains(a.phase),
      save(e, me.stages.set(s, after(stage, a.phase == "succeeded"))),
      log' = log, attempts' = attempts.exclude(Set(a)), left' = left,
    }
  }

  /// The attempt may go on beside its retry
  action timeOut(e: int, s: int): bool = {
    val me = executions.get(e)
    all {
      me.phase == "running",
      me.stages.get(s).state == "running",
      left.timeouts > 0,
      save(e, me.stages.set(s, after(me.stages.get(s), false))),
      left' = { ...left, timeouts: left.timeouts - 1 },
      log' = log, attempts' = attempts,
    }
  }

  /// `refreshLease`, which tells an execution that it was replaced
  action refresh(e: int): bool = all {
    executions.get(e).phase == "running",
    record.exists(r => r.owner != e or not(r.fresh)),
    record' = record.map(r => if (r.owner == e) { ...r, fresh: true } else r),
    setExecution(e, { ...executions.get(e),
      phase: if (record.exists(r => r.owner == e)) "running" else "lost" }),
    log' = log, attempts' = attempts, left' = left,
  }

  /// Its attempts may run in other processes, and go on
  action die(e: int): bool = all {
    left.deaths > 0,
    Set("read", "running").contains(executions.get(e).phase),
    setExecution(e, { ...executions.get(e), phase: "dead" }),
    left' = { ...left, deaths: left.deaths - 1 },
    record' = record, log' = log, attempts' = attempts,
  }

  action expire = all {
    record.exists(r => r.running and r.fresh and executions.get(r.owner).phase == "dead"),
    record' = record.map(r => { ...r, fresh: false }),
    executions' = executions, log' = log, attempts' = attempts, left' = left,
  }

  /// The lease of a live execution expires, as its process stood still
  action stall = all {
    left.stalls > 0,
    record.exists(r => r.running and r.fresh),
    record' = record.map(r => { ...r, fresh: false }),
    left' = { ...left, stalls: left.stalls - 1 },
    executions' = executions, log' = log, attempts' = attempts,
  }

  // ---- Attempts ----

  def requestOf(a: Attempt): int = executions.get(a.by).stages.get(a.stage).request
  def hasCommitted(a: Attempt): bool = UsesRequests and
    log.exists(c => c.stage == a.stage and c.request == requestOf(a))

  action toPhase(a: Attempt, phase: str): bool =
    attempts' = attempts.exclude(Set(a)).union(Set({ ...a, phase: phase }))

  action look(a: Attempt): bool = all {
    a.phase == "started",
    toPhase(a, if (hasCommitted(a)) "succeeded" else "writing"),
    record' = record, log' = log, executions' = executions, left' = left,
  }

  /// One request commits once. An attempt that comes second succeeds and adds nothing
  action commit(a: Attempt): bool = all {
    a.phase == "writing",
    log' = if (hasCommitted(a)) log
      else log.union(Set({ stage: a.stage, request: requestOf(a), by: a.by, n: a.n })),
    toPhase(a, "succeeded"),
    record' = record, executions' = executions, left' = left,
  }

  /// "succeeded" becomes "failed" when the answer to its commit gets lost
  action breaks(a: Attempt): bool = all {
    left.failures > 0,
    a.phase != "failed",
    toPhase(a, "failed"),
    left' = { ...left, failures: left.failures - 1 },
    record' = record, log' = log, executions' = executions,
  }

  action step = any {
    expire,
    stall,
    nondet e = Executions.oneOf()
    any {
      read(e), resumeFailed(e), start(e), skip(e), refresh(e), die(e),
      nondet s = Stages.oneOf()
      any { launch(e, s), attemptEnds(e, s), timeOut(e, s) },
    },
    nondet a = attempts.oneOf()
    any { look(a), commit(a), breaks(a) },
  }

  // ---- Properties ----

  val ended = record.exists(r => not(r.running))

  /// The attempt that execution `e` waits for goes on
  action works(e: int, s: int): bool = {
    nondet a = attempts.oneOf()
    all {
      executions.get(e).phase == "running",
      a.by == e, a.stage == s, a.n == executions.get(e).stages.get(s).ended + 1,
      any { look(a), commit(a) },
    }
  }

  /// All but that somebody starts the run again after its process died, as nothing does by itself
  temporal fairSteps = and {
    expire.weakFair((record, log, executions, attempts, left)),
    Executions.forall(e => and {
      start(e).weakFair((record, log, executions, attempts, left)),
      refresh(e).weakFair((record, log, executions, attempts, left)),
      Stages.forall(s => and {
        launch(e, s).weakFair((record, log, executions, attempts, left)),
        works(e, s).weakFair((record, log, executions, attempts, left)),
        attemptEnds(e, s).weakFair((record, log, executions, attempts, left)),
      }),
    }),
  }

  temporal fair = fairSteps and
    Executions.forall(e => read(e).weakFair((record, log, executions, attempts, left)))

  /// The run succeeds, fails, or is skipped
  temporal runEnds = fair implies eventually(ended)
  /// Must be violated
  temporal runEndsAlone = fairSteps implies eventually(ended)

  /// Rows are added once, and a stage that the record calls a success has added them
  val rowsLandOnce = Stages.forall(s => log.filter(c => c.stage == s).size() <= 1)
  val successIsCommitted = record.forall(r => Stages.forall(s =>
    r.stages.get(s).state == "success" implies log.exists(c => c.stage == s)))
  /// Nobody can resume a skipped run, and a new one would add its rows again
  val skippedIsEmpty = record.exists(r => r.stages.get(0).state == "skipped") implies log == Set()
  val safe = rowsLandOnce and successIsCommitted and skippedIsEmpty
  /// An execution that was replaced doesn't bring back a run that succeeded
  val succeeded = record.exists(r => not(r.running) and Stages.forall(s => r.stages.get(s).state == "success"))
  temporal successStays = always(succeeded implies always(succeeded))

  // Reachable: each of these must be violated
  val neverSucceeds = not(record.exists(r => not(r.running) and r.stages.get(1).state == "success"))
  val neverReplaced = not(executions.keys().exists(e => executions.get(e).phase == "lost"))
  /// Attempts of two executions write at the same time
  val neverRace = not(attempts.exists(a => attempts.exists(b =>
    a.by < b.by and a.stage == b.stage and a.phase == "writing" and b.phase == "writing")))
}

/// A process dies, an attempt times out, and one fails
module RunDies {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = true, RestartKeepsRequests = true, ChecksOwner = true,
    RestartChecksGates = false, Resumes = 0, Deaths = 1, Stalls = 0, Timeouts = 1, Failures = 1).*
}

/// A run that failed is resumed, while a timed-out attempt of it may go on
module RunFails {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = true, RestartKeepsRequests = true, ChecksOwner = true,
    RestartChecksGates = false, Resumes = 1, Deaths = 0, Stalls = 0, Timeouts = 1, Failures = 2).*
}

/// A process stands still for longer than its lease, is replaced, and goes on
module RunStalls {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = true, RestartKeepsRequests = true, ChecksOwner = true,
    RestartChecksGates = false, Resumes = 0, Deaths = 0, Stalls = 1, Timeouts = 1, Failures = 1).*
}

module RunFaults {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = true, RestartKeepsRequests = true, ChecksOwner = true,
    RestartChecksGates = false, Resumes = 0, Deaths = 1, Stalls = 1, Timeouts = 1, Failures = 1).*
}

/// Before wvlet/wvlet#3967
module RestartMakesRequests {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = true, RestartKeepsRequests = false, ChecksOwner = true,
    RestartChecksGates = false, Resumes = 0, Deaths = 1, Stalls = 0, Timeouts = 0, Failures = 0).*
}

/// A replaced execution goes on saving
module StaleSaves {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = true, RestartKeepsRequests = true, ChecksOwner = false,
    RestartChecksGates = false, Resumes = 0, Deaths = 0, Stalls = 1, Timeouts = 0, Failures = 0).*
}

/// Before wvlet/wvlet#4088
module RestartIsSkipped {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = true, RestartKeepsRequests = true, ChecksOwner = true,
    RestartChecksGates = true, Resumes = 0, Deaths = 1, Stalls = 0, Timeouts = 0, Failures = 0).*
}

/// Before wvlet/wvlet#3966
module ResumeMakesRequests {
  import FlowRuns(UsesRequests = true, ResumeKeepsRequests = false, RestartKeepsRequests = true, ChecksOwner = true,
    RestartChecksGates = false, Resumes = 0, Deaths = 1, Stalls = 0, Timeouts = 0, Failures = 0).*
}

/// Before request ids: a retry is enough to add rows twice
module NoRequests {
  import FlowRuns(UsesRequests = false, ResumeKeepsRequests = true, RestartKeepsRequests = true, ChecksOwner = true,
    RestartChecksGates = false, Resumes = 0, Deaths = 0, Stalls = 0, Timeouts = 1, Failures = 0).*
}
