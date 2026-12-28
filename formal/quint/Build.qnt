// One `wvlet build`: the models commit in one transaction at the end, while attempts that were told
// to stop may still run. Can a stopped attempt publish, or change what a later model has read?
//
// The steps follow `FlowExecutor` (with `forBuild`), `FlowRunLauncher.runFlowDef`, and
// `LogWarehouse.stagingOnly`. No Lean model has them. See README.md.
module Build {
  /// Model 0 reads a source file, and model 1 reads model 0
  pure val Models = Set(0, 1)
  pure val Attempts = 2

  /// The rule of wvlet/wvlet#3952: a write that finds the transaction ended fails
  const StagesOnly: bool
  /// The rule of wvlet/wvlet#3954: a stopped attempt fails when it is about to save
  const ChecksStopped: bool
  /// The run's record says "success" only once the models are published
  const RecordsAfterPublish: bool
  const Timeouts: int
  /// How often the build is cancelled, and its commit refused (another writer changed a table)
  const Cancels: int
  const Conflicts: int

  /// `rows` stands for the rows: the version of the source they come from. -1 is none
  type Attempt = { model: int, n: int, phase: str, rows: int, stopped: bool }

  var source: int
  // "open", "published", or "discarded"
  var transaction: str
  var staged: int -> int
  // What each commit published, for each model: the build's, or one of a write by itself
  var published: Set[{ model: int, rows: int, alone: bool }]
  // "pending", "running", "retrying", "success", "failed", or "cancelled"
  var state: int -> str
  var ended: int -> int
  var attempts: Set[Attempt]
  // The state of the run's record: "running", "success", or "failed"
  var record: str
  var left: { timeouts: int, cancels: int, conflicts: int }

  action init = all {
    source' = 0, transaction' = "open", staged' = Models.mapBy(_ => -1), published' = Set(),
    state' = Models.mapBy(_ => "pending"), ended' = Models.mapBy(_ => 0), attempts' = Set(),
    record' = "running", left' = { timeouts: Timeouts, cancels: Cancels, conflicts: Conflicts },
  }

  action tablesStay = all { source' = source, transaction' = transaction, staged' = staged, published' = published }

  action sourceChanges = all {
    source == 0, source' = 1,
    transaction' = transaction, staged' = staged, published' = published,
    state' = state, ended' = ended, attempts' = attempts, record' = record, left' = left,
  }

  action launch(m: int): bool = all {
    Set("pending", "retrying").contains(state.get(m)),
    m == 0 or state.get(0) == "success",
    state' = state.set(m, "running"),
    attempts' = attempts.union(Set({ model: m, n: ended.get(m) + 1, phase: "started", rows: -1, stopped: false })),
    ended' = ended, record' = record, left' = left, tablesStay,
  }

  /// It holds the session's lock from here to its last staged change. A retry waits for it
  action query(a: Attempt): bool = all {
    a.phase == "started",
    attempts.forall(o => o.phase != "saving"),
    val refused = (ChecksStopped and a.stopped) or (a.model == 1 and staged.get(0) == -1)
    attempts' = attempts.exclude(Set(a)).union(Set(
      if (refused) { ...a, phase: "failed" }
      else { ...a, phase: "saving", rows: if (a.model == 0) source else staged.get(0) })),
    state' = state, ended' = ended, record' = record, left' = left, tablesStay,
  }

  action write(a: Attempt): bool = all {
    a.phase == "saving",
    source' = source, transaction' = transaction,
    staged' = if (transaction == "open") staged.set(a.model, a.rows) else staged,
    published' = if (transaction == "open" or StagesOnly) published
      else published.union(Set({ model: a.model, rows: a.rows, alone: true })),
    attempts' = attempts.exclude(Set(a)).union(Set({ ...a,
      phase: if (transaction == "open" or not(StagesOnly)) "succeeded" else "failed" })),
    state' = state, ended' = ended, record' = record, left' = left,
  }

  action attemptEnds(m: int): bool = {
    nondet a = attempts.oneOf()
    all {
      a.model == m, state.get(m) == "running", a.n == ended.get(m) + 1,
      Set("succeeded", "failed").contains(a.phase),
      state' = state.set(m, if (a.phase == "succeeded") "success" else if (a.n < Attempts) "retrying" else "failed"),
      ended' = ended.set(m, a.n),
      attempts' = attempts.exclude(Set(a)),
      record' = record, left' = left, tablesStay,
    }
  }

  action timeOut(m: int): bool = all {
    left.timeouts > 0,
    state.get(m) == "running",
    state' = state.set(m, if (ended.get(m) + 1 < Attempts) "retrying" else "failed"),
    ended' = ended.set(m, ended.get(m) + 1),
    attempts' = attempts.map(a => if (a.model == m) { ...a, stopped: true } else a),
    left' = { ...left, timeouts: left.timeouts - 1 },
    record' = record, tablesStay,
  }

  action cancel = all {
    left.cancels > 0,
    record == "running", transaction == "open",
    state' = state.keys().mapBy(m => if (state.get(m) == "success" and m == 0) "success" else "cancelled"),
    attempts' = attempts.map(a => { ...a, stopped: true }),
    left' = { ...left, cancels: left.cancels - 1 },
    ended' = ended, record' = record, tablesStay,
  }

  val succeeded = Models.forall(m => state.get(m) == "success")
  val over = succeeded or Models.exists(m => Set("failed", "cancelled").contains(state.get(m)))

  /// A failed build is recorded before its changes are dropped
  action recordEnd = all {
    over, record == "running",
    (RecordsAfterPublish and succeeded) implies transaction != "open",
    record' = if (succeeded and (not(RecordsAfterPublish) or transaction == "published")) "success" else "failed",
    state' = state, ended' = ended, attempts' = attempts, left' = left, tablesStay,
  }

  action publish(refused: bool): bool = all {
    over, transaction == "open",
    not(RecordsAfterPublish and succeeded) implies record != "running",
    refused implies (succeeded and left.conflicts > 0),
    transaction' = if (succeeded and not(refused)) "published" else "discarded",
    published' = if (succeeded and not(refused))
        published.union(Models.map(m => { model: m, rows: staged.get(m), alone: false }))
      else published,
    left' = if (refused) { ...left, conflicts: left.conflicts - 1 } else left,
    source' = source, staged' = staged,
    state' = state, ended' = ended, attempts' = attempts, record' = record,
  }

  action step = any {
    sourceChanges, cancel, recordEnd, publish(false), publish(true),
    nondet m = Models.oneOf()
    any { launch(m), attemptEnds(m), timeOut(m) },
    nondet a = attempts.oneOf()
    any { query(a), write(a) },
  }

  /// The end of the build is the only commit
  val nothingAlone = published.forall(p => not(p.alone))
  /// Model 1 was built from the rows of model 0 that are published with it
  val modelsAgree = transaction == "published" implies
    published.exists(p => not(p.alone) and p.model == 0 and
      published.exists(q => not(q.alone) and q.model == 1 and p.rows == q.rows))
  val safe = nothingAlone and modelsAgree
  /// The history doesn't call a build a success that published nothing
  val historyIsTrue = record == "success" implies transaction == "published"

  val neverPublishes = transaction != "published"
  /// A stopped attempt outlives the build
  val neverLate = not(transaction != "open" and attempts.exists(a => a.stopped and a.phase == "saving"))
}

module BuildFaults {
  import Build(StagesOnly = true, ChecksStopped = true, RecordsAfterPublish = true, Timeouts = 2, Cancels = 1, Conflicts = 1).*
}

/// Before wvlet/wvlet#3952
module LateWriteCommits {
  import Build(StagesOnly = false, ChecksStopped = true, RecordsAfterPublish = true, Timeouts = 1, Cancels = 1, Conflicts = 0).*
}

/// Before wvlet/wvlet#3954
module LateSaveReplaces {
  import Build(StagesOnly = true, ChecksStopped = false, RecordsAfterPublish = true, Timeouts = 1, Cancels = 0, Conflicts = 0).*
}

/// The run is recorded as a success, and then its commit is refused
module RecordsBeforePublish {
  import Build(StagesOnly = true, ChecksStopped = true, RecordsAfterPublish = false, Timeouts = 0, Cancels = 0, Conflicts = 1).*
}
