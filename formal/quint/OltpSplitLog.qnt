// A design, not code: an OLTP store whose log is split by key range, with one order of versions
// (plans/2026-12-31-oltp-writes-on-several-machines.md). Is a commit over two ranges seen whole or
// not at all, also after a failover?
//
// One sequencer checks the commits and numbers them, as today. The log of each key range takes the
// part of the commit that writes there, and each part names all ranges of its commit. A new writer
// keeps the versions up to the first one that misses a part.
//
// A range's log stands for three nodes with epochs, which `Oltp/Epoch.lean` proves and
// `OltpFailover.qnt` has step by step: `sure` is on a majority, so each recovery finds it or a
// better one, and `seen` are logs that only some node has, so a recovery may find them or not.
//
// See README.md for the runs, and what is left out.
module OltpSplitLog {
  pure val Ranges = Set(0, 1)

  /// A new writer keeps only versions of which it found every part, and none after a gap
  const CutsAtGaps: bool
  /// A new writer opens only once the recovered log of every range is on a majority
  const SyncsAllRanges: bool
  /// A commit is acknowledged only once every version before it is durable too
  const AnswersInOrder: bool
  /// A read of a range returns the rows at the read version, not all that the range has
  const ReadsAtVersion: bool
  /// The ranges that each transaction reads and writes
  const Touches: int -> Set[int]
  const Writers: int

  pure val Epochs = 1.to(Writers)
  pure val Txns = Touches.keys()

  /// `to` are the ranges that have a part of it
  type Commit = { txn: int, read: int, to: Set[int] }
  /// What a log without the cut has where every part of a version is lost
  pure val Hole: Commit = { txn: 0, read: 0, to: Set() }
  type Part = { version: int, commit: Commit }
  type Log = { epoch: int, parts: List[Part] }
  type Range = { promised: int, sure: Log, seen: Set[Log] }
  /// "none", "sealing", "syncing" (the recovered logs), "open", or "stopped". `log` has every
  /// checked commit, and reads see the first `applied`. `took` is how many parts a majority of each
  /// range has, or -1 before it has the recovered log
  type Writer = { phase: str, found: int -> List[Log], base: int, log: List[Commit], took: int -> int, applied: int }
  /// "idle", "read" (at version `read`), "sent" (to writer `to`), "committed", or "unknown"
  type Client = { phase: str, read: int, to: int }

  var ranges: int -> Range
  var writers: int -> Writer
  var clients: int -> Client
  /// A transaction that only reads: its version, and the transactions whose rows it saw per range
  var reader: { version: int, saw: int -> Set[int], done: Set[int] }

  action init = all {
    ranges' = Ranges.mapBy(_ => { promised: 0, sure: { epoch: 0, parts: List() }, seen: Set() }),
    writers' = Epochs.mapBy(_ => { phase: "none", found: Ranges.mapBy(_ => List()), base: 0, log: List(),
      took: Ranges.mapBy(_ => -1), applied: 0 }),
    clients' = Txns.mapBy(_ => { phase: "idle", read: 0, to: 0 }),
    reader' = { version: -1, saw: Ranges.mapBy(_ => Set()), done: Set() },
  }

  def isAlive(w: Writer): bool = Set("sealing", "syncing", "open").contains(w.phase)
  def isBetter(a: Log, b: Log): bool =
    a.epoch > b.epoch or (a.epoch == b.epoch and a.parts.length() >= b.parts.length())

  /// The parts of the first `n` commits of `log` in range `r`
  def partsOf(log: List[Commit], r: int, n: int): List[Part] =
    range(0, n).foldl(List(), (l, k) =>
      if (log[k].to.contains(r)) l.append({ version: k + 1, commit: log[k] }) else l)

  // ---- Writers ----

  action claim(e: int): bool = all {
    writers.get(e).phase == "none",
    1.to(e - 1).forall(x => writers.get(x).phase != "none"),
    writers' = writers.set(e, { ...writers.get(e), phase: "sealing" }),
    ranges' = ranges, clients' = clients, reader' = reader,
  }

  /// A majority of the range's nodes promises to refuse older writers, and tells its best log
  action seal(e: int, r: int): bool = {
    val w = writers.get(e)
    val s = ranges.get(r)
    nondet best = s.seen.union(Set(s.sure)).oneOf()
    all {
      w.phase == "sealing", s.promised < e, isBetter(best, s.sure),
      ranges' = ranges.set(r, { ...s, promised: e }),
      writers' = writers.set(e, { ...w, found: w.found.set(r, List(best)) }),
      clients' = clients, reader' = reader,
    }
  }

  def partsAt(found: int -> List[Log], v: int): Set[{ range: int, commit: Commit }] =
    Ranges.map(r => found.get(r)[0].parts.select(p => p.version == v).foldl(Set(), (s, p) =>
      s.union(Set({ range: r, commit: p.commit })))).flatten()

  /// The commits to go on from: up to the first version that misses a part
  def recovered(found: int -> List[Log]): List[Commit] = {
    val newest = Ranges.fold(0, (m, r) => found.get(r)[0].parts.foldl(m, (n, p) => if (p.version > n) p.version else n))
    range(1, newest + 1).foldl({ log: List(), ended: false }, (a, v) => {
      val parts = partsAt(found, v)
      val there = parts.map(p => p.range)
      val isWhole = parts != Set() and parts.forall(p => p.commit.to == there)
      if (a.ended or (CutsAtGaps and not(isWhole))) { ...a, ended: true }
      else { ...a, log: a.log.append(parts.fold(Hole, (_, p) => { ...p.commit, to: there })) }
    }).log
  }

  action recover(e: int): bool = {
    val w = writers.get(e)
    all {
      w.phase == "sealing", Ranges.forall(r => w.found.get(r).length() > 0),
      val log = recovered(w.found)
      writers' = writers.set(e, { ...w, phase: "syncing", found: Ranges.mapBy(_ => List()), base: log.length(), log: log }),
      ranges' = ranges, clients' = clients, reader' = reader,
    }
  }

  /// Some node of range `r` takes the first `n` parts, also from a writer that was replaced since:
  /// that node may not have heard of it
  action arrive(e: int, r: int, n: int): bool = {
    val w = writers.get(e)
    val s = ranges.get(r)
    val log = { epoch: e, parts: partsOf(w.log, r, w.log.length()).slice(0, n) }
    all {
      Set("syncing", "open").contains(w.phase),
      isBetter(log, s.sure), log != s.sure, not(s.seen.contains(log)),
      ranges' = ranges.set(r, { ...s, seen: s.seen.union(Set(log)) }),
      writers' = writers, clients' = clients, reader' = reader,
    }
  }

  /// A majority of range `r` has the first `n` parts, and the writer knows it. Not once a majority
  /// promised itself to a later writer
  action settle(e: int, r: int, n: int): bool = {
    val w = writers.get(e)
    val s = ranges.get(r)
    val log = { epoch: e, parts: partsOf(w.log, r, w.log.length()).slice(0, n) }
    all {
      Set("syncing", "open").contains(w.phase), s.promised <= e, n > w.took.get(r),
      ranges' = ranges.set(r, { ...s, sure: log, seen: s.seen.filter(l => isBetter(l, log) and l != log) }),
      writers' = writers.set(e, { ...w, took: w.took.set(r, n) }),
      clients' = clients, reader' = reader,
    }
  }

  /// Every range has its parts of the first `v` commits
  def isDurable(w: Writer, v: int): bool = Ranges.forall(r => w.took.get(r) >= partsOf(w.log, r, v).length())
  def hasPartsOf(w: Writer, v: int): bool =
    w.log[v - 1].to.forall(r => w.took.get(r) >= partsOf(w.log, r, v).length())

  action open(e: int): bool = {
    val w = writers.get(e)
    all {
      w.phase == "syncing",
      if (SyncsAllRanges) isDurable(w, w.base) else Ranges.exists(r => w.took.get(r) >= partsOf(w.log, r, w.base).length()),
      writers' = writers.set(e, { ...w, phase: "open", applied: w.base }),
      ranges' = ranges, clients' = clients, reader' = reader,
    }
  }

  /// Makes the next version readable. Without the order, a commit is answered on its own
  action publish(e: int): bool = {
    val w = writers.get(e)
    all {
      w.phase == "open", w.applied < w.log.length(), isDurable(w, w.applied + 1),
      writers' = writers.set(e, { ...w, applied: w.applied + 1 }),
      clients' = answered(e, w.log[w.applied].txn),
      ranges' = ranges, reader' = reader,
    }
  }

  def answered(e: int, t: int): int -> Client =
    if (Txns.contains(t) and clients.get(t).phase == "sent" and clients.get(t).to == e)
      clients.set(t, { ...clients.get(t), phase: "committed" })
    else clients

  action answerEarly(e: int, v: int): bool = {
    val w = writers.get(e)
    all {
      not(AnswersInOrder), w.phase == "open", w.applied < v, v <= w.log.length(), hasPartsOf(w, v),
      answered(e, w.log[v - 1].txn) != clients,
      clients' = answered(e, w.log[v - 1].txn),
      ranges' = ranges, writers' = writers, reader' = reader,
    }
  }

  action die(e: int): bool = all {
    e < Writers, isAlive(writers.get(e)),
    writers' = writers.set(e, { ...writers.get(e), phase: "stopped" }),
    clients' = clients.keys().mapBy(t => if (clients.get(t).phase == "sent" and clients.get(t).to == e)
      { ...clients.get(t), phase: "unknown" } else clients.get(t)),
    ranges' = ranges, reader' = reader,
  }

  // ---- Clients ----

  action read(t: int, e: int): bool = all {
    clients.get(t).phase == "idle", writers.get(e).phase == "open",
    clients' = clients.set(t, { phase: "read", read: writers.get(e).applied, to: 0 }),
    ranges' = ranges, writers' = writers, reader' = reader,
  }

  /// The check of `Oltp/Commit.lean`: no later version wrote a range that the transaction read
  action commit(t: int, e: int): bool = {
    val c = clients.get(t)
    val w = writers.get(e)
    val n = w.log.length()
    val accepted = w.base <= c.read and c.read <= n and
      w.log.slice(c.read, n).select(x => x.to.intersect(Touches.get(t)) != Set()).length() == 0
    all {
      c.phase == "read", w.phase == "open", c.read <= n,
      if (accepted) all {
        writers' = writers.set(e, { ...w, log: w.log.append({ txn: t, read: c.read, to: Touches.get(t) }) }),
        clients' = clients.set(t, { ...c, phase: "sent", to: e }),
      } else all {
        w.applied == n,
        writers' = writers,
        clients' = clients.set(t, { phase: "idle", read: 0, to: 0 }),
      },
      ranges' = ranges, reader' = reader,
    }
  }

  action startReader(e: int): bool = all {
    reader.version == -1, writers.get(e).phase == "open",
    reader' = { ...reader, version: writers.get(e).applied },
    ranges' = ranges, writers' = writers, clients' = clients,
  }

  /// Reads one range, from the server that has it under writer `e`. The other range may be read
  /// later, and after a failover
  action readRange(e: int, r: int): bool = {
    val w = writers.get(e)
    // Any writer has applied the version that an earlier one gave out (`visibleSurvives`)
    val v = if (ReadsAtVersion) reader.version else w.log.length()
    val parts = if (ReadsAtVersion) partsOf(w.log, r, v)
      else partsOf(w.log, r, v).slice(0, if (w.took.get(r) < 0) 0 else w.took.get(r))
    all {
      reader.version >= 0, not(reader.done.contains(r)), w.phase == "open", reader.version <= w.applied,
      reader' = { ...reader, done: reader.done.union(Set(r)),
        saw: reader.saw.set(r, parts.foldl(Set(), (s, p) => s.union(Set(p.commit.txn)))) },
      ranges' = ranges, writers' = writers, clients' = clients,
    }
  }

  action step = any {
    nondet e = Epochs.oneOf()
    any {
      claim(e), recover(e), open(e), publish(e), die(e), startReader(e),
      nondet r = Ranges.oneOf()
      nondet n = 0.to(Txns.size()).oneOf()
      any {
        seal(e, r), readRange(e, r),
        all { n <= partsOf(writers.get(e).log, r, writers.get(e).log.length()).length(),
          writers.get(e).phase == "syncing" implies n == partsOf(writers.get(e).log, r, writers.get(e).base).length(),
          any { arrive(e, r, n), settle(e, r, n) } },
      },
      nondet v = 1.to(Txns.size()).oneOf()
      answerEarly(e, v),
      nondet t = Txns.oneOf()
      any { read(t, e), commit(t, e) },
    },
  }

  // ---- Properties ----

  def isPrefix(a: List[Commit], b: List[Commit]): bool =
    a.length() <= b.length() and a.indices().forall(k => a[k] == b[k])
  def visible(w: Writer): List[Commit] = w.log.slice(0, w.applied)
  def hasRecovered(w: Writer): bool = Set("syncing", "open").contains(w.phase)

  /// A reader sees each commit in all ranges that it wrote, or in none
  val seenWhole = reader.done == Ranges implies Txns.forall(t => {
    val at = Ranges.filter(r => reader.saw.get(r).contains(t))
    at == Set() or at == Touches.get(t)
  })
  /// So does anyone who reads the log of a writer
  val keptWhole = Epochs.forall(e => visible(writers.get(e)).indices().forall(k => {
    val c = writers.get(e).log[k]
    c.txn != 0 and c.to == Touches.get(c.txn)
  }))
  /// What a writer let anyone read is in every later writer's log
  val visibleSurvives = Epochs.forall(a => Epochs.forall(b =>
    (a < b and hasRecovered(writers.get(b))) implies isPrefix(visible(writers.get(a)), writers.get(b).log)))
  /// So is a commit that a client was told about
  val committedSurvives = Txns.forall(t => clients.get(t).phase == "committed" implies
    Epochs.forall(e => (e >= clients.get(t).to and hasRecovered(writers.get(e))) implies
      writers.get(e).log.select(c => c.txn == t).length() == 1))
  /// No version between a commit's read and itself wrote a range that it read
  val noLostUpdate = Epochs.forall(e => {
    val log = visible(writers.get(e))
    log.indices().forall(k => log.indices().forall(j =>
      (log[k].read <= j and j < k) implies log[j].to.intersect(log[k].to) == Set()))
  })
  val safe = and { seenWhole, keptWhole, visibleSurvives, committedSurvives, noLostUpdate }

  // Reachable: each of these must be violated
  val neverAllCommit = not(Txns.forall(t => clients.get(t).phase == "committed"))
  /// A new writer drops a part whose commit misses another one
  val neverCuts = not(Epochs.exists(e => writers.get(e).phase == "sealing" and
    Ranges.forall(r => writers.get(e).found.get(r).length() > 0) and
    Ranges.exists(r => writers.get(e).found.get(r)[0].parts.length() >
      partsOf(recovered(writers.get(e).found), r, recovered(writers.get(e).found).length()).length())))
  /// A reader reads its ranges from two writers, and sees a commit over both
  val neverReadsAcross = not(reader.done == Ranges and writers.get(1).phase == "stopped" and
    Txns.exists(t => Touches.get(t) == Ranges and Ranges.forall(r => reader.saw.get(r).contains(t))) and
    reader.version < Epochs.fold(0, (m, e) => if (writers.get(e).applied > m) writers.get(e).applied else m))
}

module SplitTwoWriters {
  import OltpSplitLog(CutsAtGaps = true, SyncsAllRanges = true, AnswersInOrder = true, ReadsAtVersion = true,
    Touches = Map(1 -> Set(0, 1), 2 -> Set(0), 3 -> Set(1)), Writers = 2).*
}

module SplitThreeWriters {
  import OltpSplitLog(CutsAtGaps = true, SyncsAllRanges = true, AnswersInOrder = true, ReadsAtVersion = true,
    Touches = Map(1 -> Set(0, 1), 2 -> Set(1)), Writers = 3).*
}

module KeepsHalves {
  import OltpSplitLog(CutsAtGaps = false, SyncsAllRanges = true, AnswersInOrder = true, ReadsAtVersion = true,
    Touches = Map(1 -> Set(0, 1), 2 -> Set(1)), Writers = 2).*
}

module OpensWithOneRange {
  import OltpSplitLog(CutsAtGaps = true, SyncsAllRanges = false, AnswersInOrder = true, ReadsAtVersion = true,
    Touches = Map(1 -> Set(0, 1), 2 -> Set(1)), Writers = 3).*
}

module AnswersOutOfOrder {
  import OltpSplitLog(CutsAtGaps = true, SyncsAllRanges = true, AnswersInOrder = false, ReadsAtVersion = true,
    Touches = Map(1 -> Set(0), 2 -> Set(1)), Writers = 2).*
}

module ReadsNewestRows {
  import OltpSplitLog(CutsAtGaps = true, SyncsAllRanges = true, AnswersInOrder = true, ReadsAtVersion = false,
    Touches = Map(1 -> Set(0, 1)), Writers = 1).*
}
