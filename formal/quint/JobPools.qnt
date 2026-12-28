// Tasks of a pool, for each of which the server launches a process, a querier: does every task that
// was accepted end, when launches get lost, come late, or come twice, and the server restarts?
//
// It joins what Lean proves apart: one task's launch (`JobQueue/Launch.lean`) and the line for the
// pool's slots (`JobQueue/Placement.lean`), with queriers that go on without the server. The steps
// follow `MachineTasks`, `TaskPlacement`, and the class `Querier` of `scripts/runner/runner.py`.
//
// See README.md for the runs, and what is left out.
module JobPools {
  /// Accepted in this order. The pool has room for one of them at a time
  pure val Tasks = Set(0, 1)
  pure val Slots = 1
  /// `MachineTasks.MaxLaunches`, which is 3 in the code
  pure val MaxLaunches = 2

  /// A launch that nobody answers is given up after a while
  const HasDeadline: bool
  /// Only one process gets a launch and starts its task. Without it, any process of the attempt does
  const ChecksHolder: bool
  /// The end of a process that was refused says nothing about the task
  const TellsQueriersApart: bool
  /// A launch that reports an error although its querier runs the task doesn't stop that querier
  const SparesRunning: bool
  /// `QuerierLauncher.showsCode`: others may read the code of a launch
  const IsExposed: bool
  /// `QuerierLauncher.check` finds processes that ended. Lambda tells nothing
  const CanCheck: bool
  /// How often the server stops; a launch starts no process, or reports an error; one starts two;
  /// an answer to a querier gets lost; a querier dies; a live one loses its lease; a task is canceled
  const Stops: int
  const Losses: int
  const Repeats: int
  const LostAnswers: int
  const Deaths: int
  const FalseLosses: int
  const Cancels: int

  /// The process that claimed the launch, and the one that started the task
  type Job = { state: str, attempt: int, claimed: Set[int], querier: Set[int], contested: bool, cancels: bool }
  /// "launched", "claimed", "running", or "reporting"
  type Querier = { id: int, task: int, attempt: int, phase: str }
  /// `asked`: its process may have started, but the answer got lost, and an error will follow
  type Launch = { task: int, attempt: int, asked: bool }

  // What the store keeps
  var jobs: int -> Job
  // What the server has in memory: the tasks that have a slot, their launches, and the launches that
  // a thread has yet to request
  var isUp: bool
  var placed: Set[int]
  var launches: int -> int
  var requests: Set[Launch]
  var queriers: Set[Querier]
  // Those that ended
  var gone: Set[Querier]
  // Those that were told to run the command, over all times
  var ran: Set[{ id: int, task: int }]
  var left: { stops: int, losses: int, repeats: int, answers: int, deaths: int, leases: int, cancels: int }

  pure val NoLaunches: int -> int = Tasks.mapBy(_ => 0)

  action init = all {
    jobs' = Tasks.mapBy(_ => { state: "QUEUED", attempt: 0, claimed: Set(), querier: Set(), contested: false, cancels: false }),
    isUp' = true, placed' = Set(), launches' = NoLaunches, requests' = Set(),
    queriers' = Set(), gone' = Set(), ran' = Set(),
    left' = { stops: Stops, losses: Losses, repeats: Repeats, answers: LostAnswers, deaths: Deaths,
      leases: FalseLosses, cancels: Cancels },
  }

  def isOpen(j: Job): bool = j.state == "QUEUED" or j.state == "RUNNING"
  /// `MachineTasks.held`
  def held(task: int, attempt: int): bool =
    isUp and placed.contains(task) and jobs.get(task).attempt == attempt and isOpen(jobs.get(task))

  // ---- The server ----

  /// `dispatch`: the oldest task that waits gets a free slot
  action place(t: int): bool = all {
    isUp,
    jobs.get(t).state == "QUEUED", not(placed.contains(t)),
    Tasks.forall(o => o < t implies (jobs.get(o).state != "QUEUED" or placed.contains(o))),
    placed.size() < Slots,
    placed' = placed.union(Set(t)),
    launches' = launches.set(t, launches.get(t) + 1),
    requests' = requests.union(Set({ task: t, attempt: jobs.get(t).attempt, asked: false })),
    jobs' = jobs, isUp' = isUp, queriers' = queriers, gone' = gone, ran' = ran, left' = left,
  }

  def renewed(j: Job): Job = { ...j, attempt: j.attempt + 1, claimed: Set(), querier: Set(), contested: false }

  /// The task's slot is free again, and `job` is its new record
  action release(t: int, job: Job): bool = all {
    jobs' = jobs.set(t, job),
    placed' = placed.exclude(Set(t)),
  }

  /// `launchFailed`: back in the line under a new attempt, a few times at most
  action launchFails(t: int): bool =
    release(t, if (launches.get(t) >= MaxLaunches) { ...jobs.get(t), state: "FAILED" } else renewed(jobs.get(t)))

  /// The thread of a launch asks for a process. `n` start, now or later: each takes its steps when it likes
  action request(r: Launch, n: int, isLost: bool): bool = all {
    isUp, not(r.asked),
    requests' = requests.exclude(Set(r)).union(if (isLost) Set({ ...r, asked: true }) else Set()),
    if (held(r.task, r.attempt)) all {
      (n == 0 or isLost) implies left.losses > 0,
      n == 2 implies left.repeats > 0,
      queriers' = queriers.union(1.to(n).map(i =>
        { id: 100 * r.task + 10 * r.attempt + i, task: r.task, attempt: r.attempt, phase: "launched" })),
      left' = { ...left, losses: left.losses - (if (n == 0 or isLost) 1 else 0), repeats: left.repeats - (if (n == 2) 1 else 0) },
    } else all { n == 1, not(isLost), queriers' = queriers, left' = left },
    jobs' = jobs, isUp' = isUp, placed' = placed, launches' = launches, gone' = gone, ran' = ran,
  }

  /// The launcher reports an error. Either it started nothing, or only its answer got lost
  action requestFails(r: Launch): bool = {
    val j = jobs.get(r.task)
    val runs = held(r.task, r.attempt) and j.state == "RUNNING"
    all {
      isUp,
      r.asked or (left.losses > 0 and held(r.task, r.attempt)),
      if (held(r.task, r.attempt) and j.state == "QUEUED") launchFails(r.task) else all { jobs' = jobs, placed' = placed },
      val stopped = if (runs and not(SparesRunning)) queriers.filter(q => q.task == r.task and q.attempt == r.attempt) else Set()
      all { queriers' = queriers.exclude(stopped), gone' = gone.union(stopped) },
      requests' = requests.exclude(Set(r)),
      left' = if (r.asked) left else { ...left, losses: left.losses - 1 },
      isUp' = isUp, launches' = launches, ran' = ran,
    }
  }

  /// The deadline of a launch passes, perhaps while its process still tries
  action expire(t: int): bool = all {
    HasDeadline,
    isUp, placed.contains(t), jobs.get(t).state == "QUEUED",
    launchFails(t),
    isUp' = isUp, launches' = launches, requests' = requests, queriers' = queriers, gone' = gone, ran' = ran, left' = left,
  }

  /// `checkQueriers`. What a process that ended was told to run has stopped
  action check(t: int): bool = all {
    CanCheck,
    isUp, placed.contains(t),
    val j = jobs.get(t)
    val ended = gone.filter(q => q.task == t and q.attempt == j.attempt)
    if (j.state == "QUEUED") all {
      ended != Set(),
      queriers.forall(q => q.task != t or q.attempt != j.attempt),
      launchFails(t),
    } else all {
      ended.exists(q => not(TellsQueriersApart) or j.querier.contains(q.id)),
      release(t, { ...j, state: "LOST" }),
    },
    isUp' = isUp, launches' = launches, requests' = requests, queriers' = queriers, gone' = gone, ran' = ran, left' = left,
  }

  def holds(j: Job, q: Querier): bool = j.querier.contains(q.id) and q.attempt == j.attempt

  /// The querier that has the task sends no heartbeats, or the server no longer takes them
  action loseLease(t: int): bool = all {
    isUp, placed.contains(t),
    val j = jobs.get(t)
    val isSilent = j.contested or not(queriers.exists(q => q.task == t and holds(j, q)))
    all {
      j.state == "RUNNING",
      isSilent or left.leases > 0,
      release(t, { ...j, state: "LOST" }),
      left' = if (isSilent) left else { ...left, leases: left.leases - 1 },
    },
    isUp' = isUp, launches' = launches, requests' = requests, queriers' = queriers, gone' = gone, ran' = ran,
  }

  action cancel(t: int): bool = all {
    left.cancels > 0, isUp, isOpen(jobs.get(t)), not(jobs.get(t).cancels),
    if (jobs.get(t).state == "RUNNING") all {
      jobs' = jobs.set(t, { ...jobs.get(t), cancels: true }),
      placed' = placed,
    } else release(t, { ...jobs.get(t), state: "CANCELED" }),
    left' = { ...left, cancels: left.cancels - 1 },
    isUp' = isUp, launches' = launches, requests' = requests, queriers' = queriers, gone' = gone, ran' = ran,
  }

  action stop = all {
    isUp, left.stops > 0,
    isUp' = false, placed' = Set(), launches' = NoLaunches, requests' = Set(),
    left' = { ...left, stops: left.stops - 1 },
    jobs' = jobs, queriers' = queriers, gone' = gone, ran' = ran,
  }

  action boot = all {
    not(isUp), isUp' = true,
    jobs' = Tasks.mapBy(t => if (jobs.get(t).state == "QUEUED") renewed(jobs.get(t)) else jobs.get(t)),
    placed' = Tasks.filter(t => jobs.get(t).state == "RUNNING"),
    launches' = launches, requests' = requests, queriers' = queriers, gone' = gone, ran' = ran, left' = left,
  }

  // ---- Queriers. They ask until the server answers ----

  action leaves(q: Querier): bool = all {
    queriers' = queriers.exclude(Set(q)),
    // Nobody asks about the others any more
    gone' = gone.union(Set(q)).filter(g => jobs.get(g.task).attempt == g.attempt and isOpen(jobs.get(g.task))),
  }

  /// The answer arrives and `after` follows, or it gets lost and the querier asks again
  action answered(q: Querier, isLost: bool, after: Set[Querier]): bool = if (isLost) all {
    left.answers > 0,
    left' = { ...left, answers: left.answers - 1 },
    queriers' = queriers, gone' = gone, ran' = ran,
  } else all {
    left' = left,
    if (after == Set()) leaves(q) else all { queriers' = queriers.exclude(Set(q)).union(after), gone' = gone },
    ran' = ran.union(after.filter(n => n.phase == "running").map(n => { id: n.id, task: n.task })),
  }

  action claim(q: Querier, isLost: bool): bool = {
    val j = jobs.get(q.task)
    val isFirst = j.claimed == Set() and j.state == "QUEUED"
    all {
      isUp, q.phase == "launched",
      if (not(held(q.task, q.attempt))) all { jobs' = jobs, placed' = placed, answered(q, isLost, Set()) }
      else if (isFirst or j.claimed.contains(q.id) or not(ChecksHolder)) all {
        jobs' = jobs.set(q.task, { ...j, claimed: Set(q.id) }),
        placed' = placed,
        answered(q, isLost, Set({ ...q, phase: "claimed" })),
      }
      else all {
        if (not(IsExposed)) all { jobs' = jobs, placed' = placed }
        else if (j.state == "RUNNING") all { jobs' = jobs.set(q.task, { ...j, contested: true }), placed' = placed }
        else launchFails(q.task),
        answered(q, isLost, Set()),
      },
      isUp' = isUp, launches' = launches, requests' = requests,
    }
  }

  action start(q: Querier, isLost: bool): bool = {
    val j = jobs.get(q.task)
    // The token of a launch that is over, or contested, is refused
    val isKnown = held(q.task, q.attempt) and not(j.contested) and (not(ChecksHolder) or j.claimed.contains(q.id))
    val may = isKnown and (j.state == "QUEUED" or not(ChecksHolder) or j.querier.contains(q.id))
    all {
      isUp, q.phase == "claimed",
      jobs' = if (may and j.state == "QUEUED") jobs.set(q.task, { ...j, state: "RUNNING", querier: Set(q.id) }) else jobs,
      answered(q, isLost, if (may) Set({ ...q, phase: "running" }) else Set()),
      isUp' = isUp, placed' = placed, launches' = launches, requests' = requests,
    }
  }

  action commandEnds(q: Querier): bool = all {
    q.phase == "running",
    queriers' = queriers.exclude(Set(q)).union(Set({ ...q, phase: "reporting" })),
    jobs' = jobs, isUp' = isUp, placed' = placed, launches' = launches, requests' = requests,
    gone' = gone, ran' = ran, left' = left,
  }

  action report(q: Querier, isLost: bool): bool = {
    val j = jobs.get(q.task)
    all {
      isUp, q.phase == "reporting",
      if (held(q.task, q.attempt) and holds(j, q) and not(j.contested))
        release(q.task, { ...j, state: if (j.cancels) "CANCELED" else "FINISHED" })
      else all { jobs' = jobs, placed' = placed },
      answered(q, isLost, Set()),
      isUp' = isUp, launches' = launches, requests' = requests,
    }
  }

  /// The heartbeat's answer tells it to stop: it was given up, or its task canceled
  action heartbeat(q: Querier): bool = {
    val j = jobs.get(q.task)
    val isOver = not(held(q.task, q.attempt)) or j.contested or not(holds(j, q))
    all {
      isUp, q.phase == "running", isOver or j.cancels,
      if (isOver) leaves(q) else all {
        queriers' = queriers.exclude(Set(q)).union(Set({ ...q, phase: "reporting" })), gone' = gone,
      },
      jobs' = jobs, isUp' = isUp, placed' = placed, launches' = launches, requests' = requests, ran' = ran, left' = left,
    }
  }

  action die(q: Querier): bool = all {
    left.deaths > 0,
    leaves(q),
    left' = { ...left, deaths: left.deaths - 1 },
    jobs' = jobs, isUp' = isUp, placed' = placed, launches' = launches, requests' = requests, ran' = ran,
  }

  action step = any {
    stop, boot,
    nondet t = Tasks.oneOf()
    any { place(t), expire(t), check(t), loseLease(t), cancel(t) },
    nondet r = requests.oneOf()
    nondet n = Set(0, 1, 2).oneOf()
    nondet isLost = Set(true, false).oneOf()
    any { request(r, n, isLost), requestFails(r) },
    nondet q = queriers.oneOf()
    nondet isLost = Set(true, false).oneOf()
    any { claim(q, isLost), start(q, isLost), report(q, isLost), commandEnds(q), heartbeat(q), die(q) },
  }

  // ---- Properties ----

  /// Any thread that asks for a launch gets to it
  action requestsGoOn = { nondet r = requests.oneOf() request(r, 1, false) }
  /// The queriers of task `t` go on, whatever they do next. They may run at any pace
  action queriersGoOn(t: int): bool = {
    nondet q = queriers.oneOf()
    all { q.task == t, any { claim(q, false), start(q, false), report(q, false), commandEnds(q) } }
  }

  temporal fair = and {
    boot.weakFair((jobs, isUp, placed, launches, requests, queriers, gone, ran, left)),
    requestsGoOn.weakFair((jobs, isUp, placed, launches, requests, queriers, gone, ran, left)),
    Tasks.forall(t => and {
      place(t).weakFair((jobs, isUp, placed, launches, requests, queriers, gone, ran, left)),
      expire(t).weakFair((jobs, isUp, placed, launches, requests, queriers, gone, ran, left)),
      loseLease(t).weakFair((jobs, isUp, placed, launches, requests, queriers, gone, ran, left)),
      queriersGoOn(t).weakFair((jobs, isUp, placed, launches, requests, queriers, gone, ran, left)),
    }),
  }

  temporal tasksEnd = fair implies Tasks.forall(t => eventually(not(isOpen(jobs.get(t)))))

  /// A command runs in one process at most, ever, and the store knows which
  val runsOnce = Tasks.forall(t => ran.filter(r => r.task == t).size() <= 1)
  val storeKnows = ran.forall(r => jobs.get(r.task).querier == Set(r.id))
  /// Whoever runs a LOST task again may trust that its command has stopped, unless its querier is out
  /// of reach
  val lostHasStopped = (left.leases == FalseLosses and not(jobs.keys().exists(t => jobs.get(t).contested))) implies
    queriers.forall(q => q.phase == "running" implies jobs.get(q.task).state != "LOST")
  /// A task is LOST only if its querier died, lost its lease, or may be a stranger
  val lostHasReason = (left.leases == FalseLosses and left.deaths == Deaths) implies
    jobs.keys().forall(t => jobs.get(t).state == "LOST" implies jobs.get(t).contested)
  val safe = runsOnce and storeKnows and lostHasStopped and lostHasReason

  // Reachable: each of these must be violated
  val neverFinish = not(Tasks.forall(t => jobs.get(t).state == "FINISHED"))
  /// One that ran while the server restarted reports to the new one
  val neverOutlives = not(left.stops < Stops and isUp and jobs.keys().exists(t =>
    jobs.get(t).state == "FINISHED" and jobs.get(t).attempt == 0))
  val neverLate = not(queriers.exists(q => q.phase == "launched" and q.attempt < jobs.get(q.task).attempt))
}

/// The server stops, and a launch gets lost or fails
module PoolLosses {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = true, CanCheck = true, Stops = 1, Losses = 1, Repeats = 0, LostAnswers = 0, Deaths = 0, FalseLosses = 0, Cancels = 0).*
}

/// A launch starts two processes that show the same code, and an answer gets lost
module PoolRepeats {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = true, CanCheck = true, Stops = 0, Losses = 0, Repeats = 1, LostAnswers = 1, Deaths = 0, FalseLosses = 0, Cancels = 0).*
}

/// The server stops, and a querier dies
module PoolDeaths {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = true, CanCheck = true, Stops = 1, Losses = 0, Repeats = 0, LostAnswers = 0, Deaths = 1, FalseLosses = 0, Cancels = 0).*
}

/// A live querier loses its lease, and a task is canceled
module PoolCancels {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = true, CanCheck = true, Stops = 0, Losses = 0, Repeats = 0, LostAnswers = 1, Deaths = 0, FalseLosses = 1, Cancels = 1).*
}

/// A cloud that delivers events twice, and tells nothing about its processes
module PoolLambda {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = false, CanCheck = false, Stops = 0, Losses = 0, Repeats = 1, LostAnswers = 0, Deaths = 1, FalseLosses = 0, Cancels = 0).*
}

module PoolFaults {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = true, CanCheck = true, Stops = 1, Losses = 0, Repeats = 1, LostAnswers = 1, Deaths = 1, FalseLosses = 0, Cancels = 0).*
}

module NoDeadline {
  import JobPools(HasDeadline = false, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = true, CanCheck = true, Stops = 0, Losses = 1, Repeats = 0, LostAnswers = 0, Deaths = 0, FalseLosses = 0, Cancels = 0).*
}

module AnyProcessStarts {
  import JobPools(HasDeadline = true, ChecksHolder = false, TellsQueriersApart = true, SparesRunning = true,
    IsExposed = false, CanCheck = true, Stops = 0, Losses = 0, Repeats = 1, LostAnswers = 1, Deaths = 0, FalseLosses = 0, Cancels = 0).*
}

module RefusedEndsTask {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = false, SparesRunning = true,
    IsExposed = false, CanCheck = true, Stops = 0, Losses = 0, Repeats = 1, LostAnswers = 0, Deaths = 0, FalseLosses = 0, Cancels = 0).*
}

module StopsRunning {
  import JobPools(HasDeadline = true, ChecksHolder = true, TellsQueriersApart = true, SparesRunning = false,
    IsExposed = true, CanCheck = true, Stops = 0, Losses = 1, Repeats = 0, LostAnswers = 0, Deaths = 0, FalseLosses = 0, Cancels = 0).*
}
