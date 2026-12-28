// The life of one durable query on a cluster whose server may restart: can it get stuck?
//
// It joins what `formal/WvletFormal/Exchange` proves apart: registration, heartbeats, leases, and
// commits, with a server that stops (SIGTERM or SIGKILL), starts again, and resumes the query.
// Lean owns the rules of each step and their safety for any number of tasks and coordinators
// (`Exchange/Protocol.lean`, `Recovery.lean`). This spec owns liveness, for small numbers.
//
// See README.md for the runs, what is left out, and what each constant is for.
module ClusterLifecycle {
  /// Task 0 is a leaf, and task 1 reads its output and gives the query's result
  pure val Tasks = Set(0, 1)

  const Workers: Set[str]
  /// The rule of wvlet/wvlet#3950: a worker that joins a coordinator that doesn't know it forgets
  /// which queries ended
  const ForgetsEndedQueries: bool
  /// A lease call without an answer is made again, and gets the task that the first one leased
  const RepeatsLeaseCalls: bool
  /// The server doesn't wait for the task of a worker that is gone before it delivers the result
  const SkipsGoneWorkers: bool
  /// `putIfAbsent`: the first marker of a task stays
  const FirstCommitWins: bool
  /// How often the server stops
  const Stops: int
  /// How many workers die, how often a live worker is declared lost, and how many answers to a
  /// lease get lost on their way
  const Deaths: int
  const FalseLosses: int
  const LostLeases: int

  /// `n` counts the task's attempts within the epoch
  type Attempt = { task: int, epoch: int, n: int }

  /// "executing", then "written" (its output is in the store), then "committed" (it tried to write
  /// the marker, and reports to the server)
  type Run = { attempt: Attempt, phase: str, stopped: bool }

  type Worker = {
    alive: bool,
    // The heartbeat thread: "idle", "answered" (`ended` and `known` are the answer), or "joining"
    heartbeat: str,
    ended: bool,
    known: bool,
    // The answer to its lease call (at most one)
    lease: Set[Attempt],
    // The task of a lease call whose answer got lost. The worker doesn't know it
    unanswered: Set[Attempt],
    runs: Set[Run],
    // It was told that the query ended
    dropsQuery: bool,
  }

  /// The attempt of a task that the server counts as live
  type Current = { attempt: Attempt, worker: str }

  type Server = {
    // "up", "stopping" (SIGTERM: it failed its queries, and still answers), or "down"
    phase: str,
    // "none", "running", or "done"
    query: str,
    workers: Set[str],
    queue: Set[int],
    attempts: int -> int,
    current: int -> Set[Current],
    // The attempt whose output the server uses (at most one)
    winner: int -> Set[Attempt],
  }

  // The exchange store, which survives the server
  var epoch: int
  var marker: int -> Set[Attempt]
  // "pending", "finished", or "failed"
  var outcome: str
  // How often a result was given to the client
  var delivered: int

  var server: Server
  var workers: str -> Worker
  // How often each fault may still happen
  var left: { stops: int, deaths: int, losses: int, leases: int }

  pure val NoAttempts: int -> Set[Attempt] = Tasks.mapBy(_ => Set())
  pure val NoServer: Server = {
    phase: "down",
    query: "none",
    workers: Set(),
    queue: Set(),
    attempts: Tasks.mapBy(_ => 0),
    current: Tasks.mapBy(_ => Set()),
    winner: NoAttempts,
  }

  val answers = server.phase != "down"
  val running = server.phase == "up" and server.query == "running"

  action storeStays = all { epoch' = epoch, marker' = marker, outcome' = outcome, delivered' = delivered }
  action setWorker(w: str, me: Worker): bool = workers' = workers.set(w, me)

  action init = all {
    epoch' = 0,
    marker' = NoAttempts,
    outcome' = "pending",
    delivered' = 0,
    server' = { ...NoServer, phase: "up", query: "running", queue: Tasks },
    workers' = Workers.mapBy(_ => {
      alive: true, heartbeat: "joining", ended: false, known: false,
      lease: Set(), unanswered: Set(), runs: Set(), dropsQuery: false,
    }),
    left' = { stops: Stops, deaths: Deaths, losses: FalseLosses, leases: LostLeases },
  }

  // ---- Server ----

  /// Whether a consumer may still read the output of task `t`
  pure def needs(s: Server, t: int): bool = s.query == "running" and (t == 1 or s.winner.get(1) == Set())

  /// `workerLost`: the tasks of `w` that didn't commit are queued again, if they are still needed
  pure def lose(s: Server, w: str): Server = {
    val its = Tasks.filter(t => s.winner.get(t) == Set() and s.current.get(t).exists(c => c.worker == w))
    val lost = its.filter(t => needs(s, t))
    // `w` may register again under its name, which doesn't bring its attempts back
    val gone = if (SkipsGoneWorkers) its else lost
    {
      ...s,
      workers: s.workers.exclude(Set(w)),
      queue: s.queue.union(lost),
      current: s.current.keys().mapBy(t => if (gone.contains(t)) Set() else s.current.get(t)),
    }
  }

  /// SIGTERM: the queries fail here, and keep their objects in the store
  action terminate = all {
    left.stops > 0,
    server.phase == "up",
    server' = { ...server, phase: "stopping", query: if (server.query == "running") "done" else server.query, queue: Set() },
    left' = { ...left, stops: left.stops - 1 },
    storeStays, workers' = workers,
  }

  action exit = all {
    server.phase == "stopping",
    server' = NoServer,
    storeStays, workers' = workers, left' = left,
  }

  /// SIGKILL
  action crash = all {
    left.stops > 0,
    server.phase == "up",
    server' = NoServer,
    left' = { ...left, stops: left.stops - 1 },
    storeStays, workers' = workers,
  }

  action boot = all {
    server.phase == "down",
    server' = { ...NoServer, phase: "up" },
    storeStays, workers' = workers, left' = left,
  }

  /// The new server claims the next epoch, and queues the tasks without a marker
  action resume = all {
    server.phase == "up",
    server.query == "none",
    outcome == "pending",
    epoch' = epoch + 1,
    server' = {
      ...server,
      query: "running",
      winner: marker,
      queue: Tasks.filter(t => marker.get(t) == Set()),
    },
    marker' = marker, outcome' = outcome, delivered' = delivered,
    workers' = workers, left' = left,
  }

  /// A task whose attempt may still write to the store, which the server waits for
  def writing(t: int): bool = server.winner.get(t) == Set() and server.current.get(t) != Set()

  action deliver = all {
    running,
    server.winner.get(1) != Set(),
    not(Tasks.exists(writing)),
    outcome == "pending",
    outcome' = "finished",
    delivered' = delivered + 1,
    server' = { ...server, query: "done", queue: Set() },
    epoch' = epoch, marker' = marker, workers' = workers, left' = left,
  }

  /// `failWithoutWorkers`, whose wait is longer than a live worker takes to join
  action failWithoutWorkers = all {
    running,
    Workers.forall(w => not(workers.get(w).alive)),
    outcome' = "failed",
    server' = { ...server, query: "done", queue: Set() },
    epoch' = epoch, marker' = marker, delivered' = delivered, workers' = workers, left' = left,
  }

  /// The lease of a dead worker ends
  action expire(w: str): bool = all {
    server.phase == "up",
    server.workers.contains(w),
    not(workers.get(w).alive),
    server' = lose(server, w),
    storeStays, workers' = workers, left' = left,
  }

  /// A live worker was silent for too long
  action loseLive(w: str): bool = all {
    server.phase == "up",
    left.losses > 0,
    server.workers.contains(w),
    workers.get(w).alive,
    server' = lose(server, w),
    left' = { ...left, losses: left.losses - 1 },
    storeStays, workers' = workers,
  }

  // ---- Heartbeats and registration, one call at a time ----

  /// The server answers a heartbeat. The answer may arrive after the server is gone
  action heartbeat(w: str): bool = all {
    answers,
    workers.get(w).alive,
    workers.get(w).heartbeat == "idle",
    setWorker(w, {
      ...workers.get(w),
      heartbeat: "answered",
      ended: server.query == "done",
      known: server.workers.contains(w),
    }),
    storeStays, server' = server, left' = left,
  }

  action applyAnswer(w: str): bool = {
    val me = workers.get(w)
    val stopsAll = me.ended or not(me.known)
    val told = me.dropsQuery or me.ended
    all {
      me.alive,
      me.heartbeat == "answered",
      setWorker(w, {
        ...me,
        heartbeat: if (me.known) "idle" else "joining",
        ended: false,
        known: false,
        runs: if (stopsAll) me.runs.map(r => { ...r, stopped: true }) else me.runs,
        dropsQuery: if (not(me.known) and ForgetsEndedQueries) false else told,
      }),
      storeStays, server' = server, left' = left,
    }
  }

  action register(w: str): bool = all {
    answers,
    workers.get(w).alive,
    workers.get(w).heartbeat == "joining",
    server' = { ...lose(server, w), workers: server.workers.union(Set(w)) },
    setWorker(w, { ...workers.get(w), heartbeat: "idle" }),
    storeStays, left' = left,
  }

  /// The server is down: a heartbeat finds out later that it must register
  action failToRegister(w: str): bool = all {
    not(answers),
    workers.get(w).alive,
    workers.get(w).heartbeat == "joining",
    setWorker(w, { ...workers.get(w), heartbeat: "idle" }),
    storeStays, server' = server, left' = left,
  }

  // ---- Tasks. A worker has one slot ----

  /// While its task waits for task 0, a worker's slot runs queued tasks that read nothing
  def helps(w: str): bool =
    workers.get(w).runs.forall(r => r.attempt.task == 1 and r.phase == "executing" and not(r.stopped))

  /// The server leases the lowest queued task. Its answer is on its way to `w`
  action lease(w: str): bool = {
    val me = workers.get(w)
    nondet t = server.queue.oneOf()
    val a = { task: t, epoch: epoch, n: server.attempts.get(t) + 1 }
    all {
      running,
      server.workers.contains(w),
      me.alive,
      me.lease == Set(),
      me.unanswered == Set(),
      server.queue.forall(o => t <= o),
      me.runs == Set() or (t == 0 and helps(w)),
      server' = {
        ...server,
        queue: server.queue.exclude(Set(t)),
        attempts: server.attempts.set(t, a.n),
        current: server.current.set(t, Set({ attempt: a, worker: w })),
      },
      setWorker(w, { ...me, lease: Set(a) }),
      storeStays, left' = left,
    }
  }

  /// The connection drops, or the call times out, after the server leased the task
  action loseLease(w: str): bool = all {
    left.leases > 0,
    workers.get(w).lease != Set(),
    setWorker(w, {
      ...workers.get(w),
      lease: Set(),
      unanswered: if (RepeatsLeaseCalls) workers.get(w).lease else Set(),
    }),
    left' = { ...left, leases: left.leases - 1 },
    storeStays, server' = server,
  }

  /// The server repeats its answer, unless it counts the worker or itself as new since
  action repeatLease(w: str): bool = {
    val me = workers.get(w)
    all {
      answers,
      me.alive,
      me.unanswered != Set(),
      setWorker(w, {
        ...me,
        unanswered: Set(),
        lease: me.unanswered.filter(a => running and server.workers.contains(w) and
          server.current.get(a.task).exists(c => c.attempt == a and c.worker == w)),
      }),
      storeStays, server' = server, left' = left,
    }
  }

  /// The worker drops a task of a query that it was told ended
  action start(w: str): bool = {
    val me = workers.get(w)
    all {
      me.alive,
      me.lease != Set(),
      setWorker(w, {
        ...me,
        lease: Set(),
        runs: if (me.dropsQuery) me.runs
              else me.runs.union(me.lease.map(a => { attempt: a, phase: "executing", stopped: false })),
      }),
      storeStays, server' = server, left' = left,
    }
  }

  /// Task 1 may read the output of task 0 from the store, or before its commit from its worker
  def mayRead(a: Attempt): bool = a.task == 0 or marker.get(0) != Set() or
    Workers.exists(v => workers.get(v).runs.exists(r => r.attempt.task == 0 and r.phase != "executing"))
  /// It surely finds the output once the server says where it is
  def surelyReads(a: Attempt): bool = a.task == 0 or (running and server.winner.get(0) != Set())

  action toPhase(w: str, r: Run, phase: str): bool = setWorker(w, {
    ...workers.get(w),
    runs: workers.get(w).runs.exclude(Set(r)).union(Set({ ...r, phase: phase })),
  })

  action endRun(w: str, r: Run): bool =
    setWorker(w, { ...workers.get(w), runs: workers.get(w).runs.exclude(Set(r)) })

  action write(w: str): bool = {
    nondet r = workers.get(w).runs.oneOf()
    all {
      workers.get(w).alive, r.phase == "executing", not(r.stopped), mayRead(r.attempt),
      toPhase(w, r, "written"),
      storeStays, server' = server, left' = left,
    }
  }

  action writeSurely(w: str): bool = {
    nondet r = workers.get(w).runs.oneOf()
    all {
      workers.get(w).alive, r.phase == "executing", not(r.stopped), surelyReads(r.attempt),
      toPhase(w, r, "written"),
      storeStays, server' = server, left' = left,
    }
  }

  /// A stopped task ends, and so does one whose server says that the query doesn't run
  action abandon(w: str): bool = {
    nondet r = workers.get(w).runs.oneOf()
    all {
      workers.get(w).alive,
      r.phase == "executing",
      r.stopped or (r.attempt.task == 1 and answers and server.query != "running"),
      endRun(w, r),
      storeStays, server' = server, left' = left,
    }
  }

  /// The first marker of a task stays. A task stopped at this point still commits
  action commit(w: str): bool = {
    nondet r = workers.get(w).runs.oneOf()
    val t = r.attempt.task
    all {
      workers.get(w).alive,
      r.phase == "written",
      marker' = if ((marker.get(t) == Set() or not(FirstCommitWins)) and outcome == "pending") marker.set(t, Set(r.attempt)) else marker,
      toPhase(w, r, "committed"),
      epoch' = epoch, outcome' = outcome, delivered' = delivered,
      server' = server, left' = left,
    }
  }

  /// `complete`: the server takes the attempt that the marker names. The worker tries again while
  /// the server doesn't answer
  action report(w: str): bool = {
    nondet r = workers.get(w).runs.oneOf()
    val t = r.attempt.task
    all {
      workers.get(w).alive,
      r.phase == "committed",
      answers or r.stopped,
      server' = if (answers and server.query == "running" and server.winner.get(t) == Set())
          { ...server, winner: server.winner.set(t, marker.get(t)) }
        else server,
      endRun(w, r),
      storeStays, left' = left,
    }
  }

  action die(w: str): bool = all {
    left.deaths > 0,
    workers.get(w).alive,
    setWorker(w, { ...workers.get(w), alive: false, heartbeat: "idle", ended: false, known: false,
      lease: Set(), unanswered: Set(), runs: Set(), dropsQuery: false }),
    left' = { ...left, deaths: left.deaths - 1 },
    storeStays, server' = server,
  }

  action workerStep(w: str): bool = any {
    expire(w), loseLive(w), heartbeat(w), applyAnswer(w), register(w), failToRegister(w),
    lease(w), loseLease(w), repeatLease(w), start(w), write(w), abandon(w), commit(w), report(w), die(w),
  }

  action step = any {
    terminate, exit, crash, boot, resume, deliver, failWithoutWorkers,
    nondet w = Workers.oneOf()
    workerStep(w),
  }

  // ---- Liveness ----

  /// What a process that runs does sooner or later: weak fairness, so only a step that stays
  /// possible must happen. Stops, deaths, and losses never have to happen
  temporal fair = and {
    exit.weakFair((epoch, marker, outcome, delivered, server, workers, left)),
    boot.weakFair((epoch, marker, outcome, delivered, server, workers, left)),
    resume.weakFair((epoch, marker, outcome, delivered, server, workers, left)),
    deliver.weakFair((epoch, marker, outcome, delivered, server, workers, left)),
    failWithoutWorkers.weakFair((epoch, marker, outcome, delivered, server, workers, left)),
    Workers.forall(w => and {
      expire(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      heartbeat(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      applyAnswer(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      register(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      failToRegister(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      lease(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      repeatLease(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      start(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      writeSurely(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      abandon(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      commit(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
      report(w).weakFair((epoch, marker, outcome, delivered, server, workers, left)),
    }),
  }

  /// Every query finishes or fails
  temporal queryEnds = fair implies eventually(outcome != "pending")

  // ---- Safety ----

  /// A task's output is committed once: the server uses the attempt that the marker names
  val winnerIsMarked = Tasks.forall(t =>
    server.winner.get(t) == Set() or server.winner.get(t) == marker.get(t))
  /// No two workers run the same attempt
  val attemptsAreOwned = tuples(Workers, Workers).forall(((v, w)) =>
    v == w or workers.get(v).runs.map(r => r.attempt).intersect(workers.get(w).runs.map(r => r.attempt)) == Set())
  val deliveredOnce = delivered <= 1
  val deliversCommitted = outcome == "finished" implies marker.get(1) != Set()
  val failsOnlyWithoutWorkers = outcome == "failed" implies Workers.forall(w => not(workers.get(w).alive))
  val safe = and { winnerIsMarked, attemptsAreOwned, deliveredOnce, deliversCommitted, failsOnlyWithoutWorkers }

  // ---- Reachability: each must be violated, or `queryEnds` could hold for want of runs ----

  val neverFinishes = outcome != "finished"
  val neverFails = outcome != "failed"
  /// A resumed query finishes without any task that ran before the restart
  val neverResumes = not(outcome == "finished" and
    Tasks.forall(t => marker.get(t).forall(a => a.epoch > 0)))
}

/// One stop of the server, and the rule of #3950
module Restart {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = true, RepeatsLeaseCalls = true, SkipsGoneWorkers = true, FirstCommitWins = true,
    Stops = 1, Deaths = 0, FalseLosses = 0, LostLeases = 0).*
}

/// The same without the rule
module RestartWithout3950 {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = false, RepeatsLeaseCalls = true, SkipsGoneWorkers = true, FirstCommitWins = true,
    Stops = 1, Deaths = 0, FalseLosses = 0, LostLeases = 0).*
}

/// A stop, a dead worker, and a live worker declared lost
module Faults {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = true, RepeatsLeaseCalls = true, SkipsGoneWorkers = true, FirstCommitWins = true,
    Stops = 1, Deaths = 1, FalseLosses = 1, LostLeases = 0).*
}

/// A worker dies, and the server waits for its task although nobody needs it
module WaitsForGoneWorker {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = true, RepeatsLeaseCalls = true, SkipsGoneWorkers = false, FirstCommitWins = true,
    Stops = 0, Deaths = 1, FalseLosses = 0, LostLeases = 0).*
}

/// Both workers die
module NoWorkers {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = true, RepeatsLeaseCalls = true, SkipsGoneWorkers = true, FirstCommitWins = true,
    Stops = 1, Deaths = 2, FalseLosses = 0, LostLeases = 0).*
}

/// The answers to two lease calls get lost, and the server stops
module LostLeases {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = true, RepeatsLeaseCalls = true, SkipsGoneWorkers = true, FirstCommitWins = true,
    Stops = 1, Deaths = 0, FalseLosses = 0, LostLeases = 2).*
}

/// One answer gets lost, and the call isn't repeated
module LostLeaseForgotten {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = true, RepeatsLeaseCalls = false, SkipsGoneWorkers = true, FirstCommitWins = true,
    Stops = 0, Deaths = 0, FalseLosses = 0, LostLeases = 1).*
}

/// A later commit replaces an earlier one. Only for `traces.sh`, which must see that Lean refuses it
module LastCommitWins {
  import ClusterLifecycle(Workers = Set("w1", "w2"), ForgetsEndedQueries = true, RepeatsLeaseCalls = true, SkipsGoneWorkers = true, FirstCommitWins = false,
    Stops = 0, Deaths = 0, FalseLosses = 2, LostLeases = 0).*
}
