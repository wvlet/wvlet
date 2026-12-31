// The OLTP store on its replicated log, while writers are replaced: does an acknowledged or visible
// commit survive, does no update get lost across a failover, and does every commit get an answer?
//
// It joins what Lean proves apart: the check of a commit (`Oltp/Commit.lean`), the checks that go on
// while the log syncs (`Oltp/Pipeline.lean`), and the epochs of the log (`Oltp/Epoch.lean`). The
// steps follow `OltpStore`, `LogWriter`, `ReplicatedCommitLog`, `EpochWriter`, and `LogNode`.
//
// See README.md for the runs, and what is left out.
module OltpFailover {
  pure val Nodes = Set(0, 1, 2)

  /// A node takes nothing of an epoch before the one it promised
  const ChecksPromise: bool
  /// Recovery starts from the log of the latest epoch, and only then from the longest one
  const PrefersEpoch: bool
  /// The recovered log is made durable in the new epoch before anyone reads it
  const SyncsRecovered: bool
  /// The resolvers reject a read version from before their first check
  const RejectsOldReads: bool
  /// Commits become readable, and are acknowledged, only once a majority has them
  const WaitsForSync: bool
  /// A node is known by its disk: only the disks that the last claim names count for a majority
  const ChecksDisk: bool
  /// A node refuses the end of a log whose start it doesn't hold
  const ChecksStart: bool
  /// A writer makes a new disk a member by taking the next claim, so not once it was replaced
  const AdmitsByClaim: bool
  /// For random traces, which else hardly ever have a commit at a failover: a writer dies only with a
  /// commit in its log, and the next one starts after that
  const DiesLate: bool
  /// Transactions, each of which reads the only key and writes it
  const Txns: Set[int]
  /// How many writers there are. The last one doesn't die
  const Writers: int
  /// How often an answer of a node gets lost. A node that is down stays down
  const LostAnswers: int
  const DownNodes: int
  /// How often a node loses its disk, and comes back empty
  const Wipes: int

  pure val Epochs = 1.to(Writers)

  /// A commit: its transaction, and the version it read at
  type Commit = { txn: int, read: int }
  /// What a log has where its node never got a commit
  pure val Hole: Commit = { txn: 0, read: -1 }
  type Node = { disk: int, promised: int, epoch: int, log: List[Commit] }
  type Disk = { node: int, disk: int }
  type Reply = { node: int, epoch: int, log: List[Commit] }
  /// "none", "sealing", "syncing" (the recovered log), "open", or "stopped". `log` has every checked
  /// commit, the log threads sent the first `sent`, and reads see the first `applied`. `members` are
  /// the disks that count, and `holds` is how much each node said that it has. Only a writer whose
  /// nodes take any end of a log needs `holds`: else it sends again from the start, as one step here
  type Writer = { members: int -> int, holds: int -> int, phase: str, recovered: bool, replies: Set[Reply], base: int, log: List[Commit], sent: int, took: Set[Disk], applied: int }
  /// "idle", "read" (at version `read`), "sent" (to writer `to`), "committed", or "unknown"
  type Client = { phase: str, read: int, to: int }

  var nodes: int -> Node
  var writers: int -> Writer
  var clients: int -> Client
  /// The writer of the last claim, and the members it names
  var last: { writer: int, members: int -> int }
  var left: { answers: int, down: int, wipes: int }
  var down: Set[int]

  action init = all {
    nodes' = Nodes.mapBy(_ => { disk: 0, promised: 0, epoch: 0, log: List() }),
    writers' = Epochs.mapBy(_ =>
      { members: Nodes.mapBy(_ => 0), holds: Nodes.mapBy(_ => 0), phase: "none", recovered: false,
        replies: Set(), base: 0, log: List(), sent: 0, took: Set(), applied: 0 }),
    clients' = Txns.mapBy(_ => { phase: "idle", read: 0, to: 0 }),
    last' = { writer: 0, members: Nodes.mapBy(_ => 0) },
    left' = { answers: LostAnswers, down: DownNodes, wipes: Wipes },
    down' = Set(),
  }

  def isMajority(s: Set[int]): bool = 2 * s.size() > Nodes.size()
  def isAlive(w: Writer): bool = Set("sealing", "syncing", "open").contains(w.phase)

  /// The nodes of `took` that count for a majority of `members`
  def counted(members: int -> int, took: Set[Disk]): Set[int] =
    took.filter(t => ChecksDisk implies t.disk == members.get(t.node)).map(t => t.node)
  def isNew(w: Writer, i: int): bool = ChecksDisk and nodes.get(i).disk != w.members.get(i)

  // ---- Writers ----

  /// `LogArchive.claimNext`
  action claim(e: int): bool = all {
    writers.get(e).phase == "none",
    1.to(e - 1).forall(x => writers.get(x).phase != "none" and (DiesLate implies not(isAlive(writers.get(x))))),
    writers' = writers.set(e, { ...writers.get(e), phase: "sealing", members: last.members }),
    last' = { ...last, writer: e },
    nodes' = nodes, clients' = clients, left' = left, down' = down,
  }

  action seal(e: int, i: int, isLost: bool): bool = {
    val w = writers.get(e)
    val n = nodes.get(i)
    all {
      w.phase == "sealing", not(down.contains(i)), n.promised <= e,
      w.replies.forall(r => r.node != i),
      isLost implies left.answers > 0,
      nodes' = nodes.set(i, { ...n, promised: e }),
      // A new disk may hold nothing, so its answer doesn't count
      writers' = if (isLost or isNew(w, i)) writers
        else writers.set(e, { ...w, replies: w.replies.union(Set({ node: i, epoch: n.epoch, log: n.log })) }),
      left' = if (isLost) { ...left, answers: left.answers - 1 } else left,
      clients' = clients, down' = down, last' = last,
    }
  }

  def isBetter(a: Reply, b: Reply): bool =
    if (PrefersEpoch) a.epoch > b.epoch or (a.epoch == b.epoch and a.log.length() >= b.log.length())
    else a.log.length() >= b.log.length()

  action recover(e: int): bool = {
    val w = writers.get(e)
    nondet best = w.replies.oneOf()
    all {
      w.phase == "sealing",
      isMajority(w.replies.map(r => r.node)),
      w.replies.forall(r => isBetter(best, r)),
      val base = best.log.length()
      writers' = writers.set(e, { ...w, phase: if (SyncsRecovered) "syncing" else "open",
        recovered: true, replies: Set(), base: base, log: best.log, sent: base, applied: if (SyncsRecovered) 0 else base }),
      nodes' = nodes, clients' = clients, left' = left, down' = down, last' = last,
    }
  }

  /// The threads that send go on when their writer is gone, so a delivery may come late
  action deliver(e: int, i: int, isLost: bool): bool = {
    val w = writers.get(e)
    val n = nodes.get(i)
    val sent = w.log.slice(0, w.sent)
    val start = w.holds.get(i)
    val held = if (n.epoch == e) n.log.length() else 0
    val log = if (start <= held) sent
      else sent.slice(0, start).foldl(List(), (l, _) => l.append(Hole)).concat(sent.slice(start, w.sent))
    val taker = { node: i, disk: n.disk }
    all {
      w.recovered, not(down.contains(i)),
      not(w.took.contains(taker)),
      ChecksPromise implies n.promised <= e,
      isLost implies left.answers > 0,
      nodes' = if (n.epoch != e or n.log.length() < w.sent)
        nodes.set(i, { ...n, promised: if (n.promised > e) n.promised else e, epoch: e, log: log }) else nodes,
      writers' = if (isLost) writers else writers.set(e, { ...w, took: w.took.union(Set(taker)),
        holds: if (ChecksStart) w.holds else w.holds.set(i, w.sent) }),
      left' = if (isLost) { ...left, answers: left.answers - 1 } else left,
      clients' = clients, down' = down, last' = last,
    }
  }

  def withAnswers(e: int, log: List[Commit], through: int): int -> Client = Txns.mapBy(t =>
    val c = clients.get(t)
    if (c.phase == "sent" and c.to == e and log.slice(0, through).select(x => x.txn == t).length() > 0)
      { ...c, phase: "committed" } else c)

  /// `publish`, and the end of the open
  action publish(e: int): bool = {
    val w = writers.get(e)
    all {
      w.phase == "syncing" or (w.phase == "open" and w.applied < w.sent),
      isMajority(counted(w.members, w.took)) or (not(WaitsForSync) and w.phase == "open"),
      writers' = writers.set(e, { ...w, phase: "open", applied: w.sent }),
      clients' = withAnswers(e, w.log, w.sent),
      nodes' = nodes, left' = left, down' = down, last' = last,
    }
  }

  /// The log takes the next group once the last one is published
  action sendGroup(e: int): bool = {
    val w = writers.get(e)
    all {
      w.phase == "open", w.applied == w.sent, w.sent < w.log.length(),
      writers' = writers.set(e, { ...w, sent: w.log.length(), took: Set() }),
      nodes' = nodes, clients' = clients, left' = left, down' = down, last' = last,
    }
  }

  /// `ReplicatedCommitLog.admit`: a new disk took the log through everything acknowledged
  action admit(e: int, i: int, d: int): bool = {
    val w = writers.get(e)
    val members = w.members.set(i, d)
    all {
      w.phase == "open", d != w.members.get(i), w.took.contains({ node: i, disk: d }),
      isMajority(counted(members, w.took)),
      AdmitsByClaim implies last.writer == e,
      writers' = writers.set(e, { ...w, members: members }),
      last' = if (last.writer == e) { ...last, members: members } else last,
      nodes' = nodes, clients' = clients, left' = left, down' = down,
    }
  }

  action stops(e: int): bool = all {
    writers' = writers.set(e, { ...writers.get(e), phase: "stopped" }),
    // Whether the commit is in the log isn't known
    clients' = clients.keys().mapBy(t => if (clients.get(t).phase == "sent" and clients.get(t).to == e)
      { ...clients.get(t), phase: "unknown" } else clients.get(t)),
    nodes' = nodes, left' = left, down' = down, last' = last,
  }

  /// Too few nodes can answer, as a later epoch sealed them or they are down
  action giveUp(e: int): bool = {
    val w = writers.get(e)
    val lost = Nodes.filter(i => (down.contains(i) or nodes.get(i).promised > e or isNew(w, i)) and
      not(counted(w.members, w.took).contains(i)) and w.replies.forall(r => r.node != i))
    all {
      w.phase == "sealing" or w.phase == "syncing" or (w.phase == "open" and w.applied < w.sent),
      isMajority(lost),
      stops(e),
    }
  }

  action die(e: int): bool = all {
    e < Writers, isAlive(writers.get(e)),
    DiesLate implies writers.get(e).log.length() > writers.get(e).base,
    stops(e),
  }

  action goDown(i: int): bool = all {
    left.down > 0, not(down.contains(i)),
    down' = down.union(Set(i)), left' = { ...left, down: left.down - 1 },
    nodes' = nodes, writers' = writers, clients' = clients, last' = last,
  }

  action wipe(i: int): bool = all {
    left.wipes > 0, not(down.contains(i)),
    nodes' = nodes.set(i, { disk: nodes.get(i).disk + 1, promised: 0, epoch: 0, log: List() }),
    left' = { ...left, wipes: left.wipes - 1 },
    writers' = writers, clients' = clients, last' = last, down' = down,
  }

  // ---- Clients. A transaction may read from one writer, and commit at another ----

  action read(t: int, e: int): bool = all {
    clients.get(t).phase == "idle", writers.get(e).phase == "open",
    clients' = clients.set(t, { phase: "read", read: writers.get(e).applied, to: 0 }),
    nodes' = nodes, writers' = writers, left' = left, down' = down, last' = last,
  }

  /// `check`. A conflict sends the client back to read again, once it can read what it conflicts with
  action commit(t: int, e: int): bool = {
    val c = clients.get(t)
    val w = writers.get(e)
    val checked = w.log.length()
    // The resolvers know only the writes since their first check. A client may have read a version
    // at a later writer that this one doesn't have
    val accepted = c.read <= checked and (if (c.read >= w.base) c.read == checked
      else not(RejectsOldReads) and w.base == checked)
    all {
      c.phase == "read", w.phase == "open",
      if (accepted) all {
        writers' = writers.set(e, { ...w, log: w.log.append({ txn: t, read: c.read }) }),
        clients' = clients.set(t, { ...c, phase: "sent", to: e }),
      } else all {
        w.applied == w.log.length(),
        writers' = writers,
        clients' = clients.set(t, { phase: "idle", read: 0, to: 0 }),
      },
      nodes' = nodes, left' = left, down' = down, last' = last,
    }
  }

  action step = any {
    nondet e = Epochs.oneOf()
    any {
      claim(e), recover(e), publish(e), sendGroup(e), giveUp(e), die(e),
      nondet i = Nodes.oneOf()
      nondet isLost = Set(true, false).oneOf()
      any { seal(e, i, isLost), deliver(e, i, isLost), admit(e, i, nodes.get(i).disk) },
      nondet t = Txns.oneOf()
      any { read(t, e), commit(t, e) },
    },
    nondet i = Nodes.oneOf()
    any { goDown(i), wipe(i) },
  }

  // ---- Properties ----

  def isPrefix(a: List[Commit], b: List[Commit]): bool =
    a.length() <= b.length() and a.indices().forall(k => a[k] == b[k])
  def visible(w: Writer): List[Commit] = w.log.slice(0, w.applied)

  /// What a writer let anyone read, or acknowledged, is in every later writer's log
  val visibleSurvives = Epochs.forall(a => Epochs.forall(b =>
    (a < b and Set("syncing", "open").contains(writers.get(b).phase)) implies
      isPrefix(visible(writers.get(a)), writers.get(b).log)))
  /// Each commit that anyone can see read the version right before its own, as all write the same key
  val noLostUpdate = Epochs.forall(e =>
    visible(writers.get(e)).indices().forall(k => visible(writers.get(e))[k].read == k))
  /// A client that was told "committed" finds its commit
  val committedIsThere = Txns.forall(t => clients.get(t).phase == "committed" implies
    Epochs.exists(e => visible(writers.get(e)).select(x => x.txn == t).length() == 1))
  val safe = visibleSurvives and noLostUpdate and committedIsThere

  /// Another writer comes when there is none
  action replace(e: int): bool = all { Epochs.forall(x => not(isAlive(writers.get(x)))), claim(e) }

  temporal fair = Epochs.forall(e => and {
    replace(e).weakFair((nodes, writers, clients, last, left, down)),
    recover(e).weakFair((nodes, writers, clients, last, left, down)),
    publish(e).weakFair((nodes, writers, clients, last, left, down)),
    sendGroup(e).weakFair((nodes, writers, clients, last, left, down)),
    giveUp(e).weakFair((nodes, writers, clients, last, left, down)),
    Nodes.forall(i => and {
      seal(e, i, false).weakFair((nodes, writers, clients, last, left, down)),
      deliver(e, i, false).weakFair((nodes, writers, clients, last, left, down)),
    }),
  })
  /// Every commit that was accepted is answered
  temporal commitsEnd = fair implies
    Txns.forall(t => always(clients.get(t).phase == "sent" implies eventually(clients.get(t).phase != "sent")))

  // Reachable: each of these must be violated
  val neverAllCommit = not(Txns.forall(t => clients.get(t).phase == "committed"))
  /// Two writers believe that they are open
  val neverTwoOpen = not(Epochs.exists(a => Epochs.exists(b =>
    a < b and writers.get(a).phase == "open" and writers.get(b).phase == "open")))
  /// A commit whose client doesn't know its fate is in the next writer's log
  val neverRevives = not(Txns.exists(t => clients.get(t).phase == "unknown" and
    Epochs.exists(e => e > clients.get(t).to and visible(writers.get(e)).select(x => x.txn == t).length() > 0)))
  /// A commit is acknowledged by a majority that needs a new disk
  val neverNeedsNew = not(Epochs.exists(e => writers.get(e).applied > 0 and
    writers.get(e).applied == writers.get(e).sent and Nodes.exists(i => writers.get(e).members.get(i) > 0 and
      not(isMajority(counted(writers.get(e).members, writers.get(e).took).exclude(Set(i)))))))
}

module TwoWriters {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1, 2), Writers = 2, LostAnswers = 1, DownNodes = 1, Wipes = 0).*
}

module ThreeWriters {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1, 2), Writers = 3, LostAnswers = 0, DownNodes = 0, Wipes = 0).*
}

module LateDeaths {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = true, Txns = Set(1, 2), Writers = 3, LostAnswers = 1, DownNodes = 0, Wipes = 0).*
}

module NoPromise {
  import OltpFailover(ChecksPromise = false, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 0).*
}

module LongestLogWins {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = false, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1, 2, 3), Writers = 3, LostAnswers = 0, DownNodes = 0, Wipes = 0).*
}

module ReadsBeforeSync {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = false, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1), Writers = 3, LostAnswers = 0, DownNodes = 0, Wipes = 0).*
}

module OldReadsPass {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = false,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1, 2), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 0).*
}

module AnswersBeforeSync {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = false, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 0).*
}

module LostDisk {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1, 2), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 1).*
}

module LostDisks {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 2).*
}

module LateLostDisk {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = true, Txns = Set(1, 2), Writers = 3, LostAnswers = 0, DownNodes = 0, Wipes = 1).*
}

module EmptyNodeAnswers {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = false, ChecksStart = true, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 1).*
}

module HolesPass {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = false, AdmitsByClaim = true,
    DiesLate = false, Txns = Set(1, 2), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 1).*
}

module AdmitsWithoutClaim {
  import OltpFailover(ChecksPromise = true, PrefersEpoch = true, SyncsRecovered = true, RejectsOldReads = true,
    WaitsForSync = true, ChecksDisk = true, ChecksStart = true, AdmitsByClaim = false,
    DiesLate = false, Txns = Set(1), Writers = 2, LostAnswers = 0, DownNodes = 0, Wipes = 1).*
}
