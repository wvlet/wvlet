// The checkpoints and claims of an OLTP store on shared storage, while writers replace each other and
// the replaced ones go on for a while: can the next writer always open?
//
// Lean proves the rules with each deletion as one step (`Oltp/SharedCheckpoints.lean`,
// `Oltp/SharedLog.lean`). Here a writer can stop between any two requests. The steps follow
// `LogArchive.claim`, `OwnClaims`, and `ClaimedCheckpoints`.
module OltpSharedStore {
  /// A writer deletes no object that a later epoch made
  const ChecksEpoch: bool
  /// After it put a claim, a writer checks that its claim before that is still there
  const ChecksBefore: bool
  /// Objects are deleted only once a claim that doesn't need them was made
  const ClaimsFirst: bool
  /// The files of large commits that a collection keeps (`SharedTxnFiles.lean`): those that records
  /// after the newest checkpoint name ("log"), and those of commits without an answer ("sent")
  const Keeps: Set[str]
  const Writers: Set[int]
  /// How many checkpoints are published in all
  const Publishes: int
  /// How many large transactions are committed in all
  const Larges: int

  type Obj = { epoch: int, id: int }
  /// `id` is also the version. `file` is the newest file that it needs, `old` an earlier one or itself
  type Ckpt = { epoch: int, id: int, file: Obj, old: Obj }
  type Claim = { by: int, cks: Set[Ckpt] }
  /// "new", "put" (the claim `next`), "check" (it was put), "idle", "list", "delete" (the objects
  /// `doomed`), "trim" (old claims), or "gone". `after` follows the claim
  /// The log's record of a large transaction at version `at`
  type LogRec = { at: int, file: Obj }
  /// `sent` are the files of its large commits without an answer, and `known` the records that it
  /// read or wrote
  type Writer = { sent: Set[Obj], known: Set[LogRec], epoch: int, number: int, made: Claim, next: Claim, phase: str, after: str, doomed: Set[Obj] }

  var claims: int -> Claim
  /// The claims that are there. A deleted one stays in `claims`
  var present: Set[int]
  var objs: Set[Obj]
  /// The archive has the log after this version
  var low: int
  var writers: int -> Writer
  /// The checkpoints that a claim was made for
  var published: Set[int]
  var count: int
  var log: Set[LogRec]
  var larges: int
  /// The epoch that the log nodes promised
  var sealed: int

  pure val Nobody: Claim = { by: 0, cks: Set() }
  pure def max(s: Set[int]): int = s.fold(0, (a, b) => if (a > b) a else b)
  pure def newest(cks: Set[Ckpt]): int = max(cks.map(c => c.id))
  pure def oldest(cks: Set[Ckpt]): int = cks.map(c => c.id).fold(newest(cks), (a, b) => if (a < b) a else b)
  pure def needed(cks: Set[Ckpt]): Set[Obj] =
    cks.map(c => Set({ epoch: c.epoch, id: -c.id }, c.file, c.old)).flatten()

  action init = all {
    claims' = Map(0 -> Nobody),
    present' = Set(),
    objs' = Set(),
    low' = 0,
    writers' = Writers.mapBy(_ => { sent: Set(), known: Set(), epoch: 0, number: 0, made: Nobody, next: Nobody, phase: "new", after: "idle", doomed: Set() }),
    published' = Set(),
    count' = 0,
    log' = Set(),
    larges' = 0,
    sealed' = 0,
  }

  action become(w: int, x: Writer): bool = writers' = writers.set(w, x)
  action logStays = all { log' = log, larges' = larges, sealed' = sealed }
  action storageStays = all { logStays, claims' = claims, present' = present, objs' = objs, low' = low, published' = published, count' = count }

  /// `claimNext`: a new writer reads the last claim, and wants the one after it
  action open(w: int): bool = {
    val last = max(present)
    all {
      writers.get(w).phase == "new",
      become(w, { ...writers.get(w), number: last, made: claims.get(last), next: { by: w, cks: claims.get(last).cks }, phase: "put", after: "seal" }),
      storageStays,
    }
  }

  def failed(x: Writer): Writer = { ...x, phase: if (x.epoch == 0) "new" else "gone" }

  /// The put of a claim. The number is free also when its claim was deleted
  action putClaim(w: int): bool = {
    val x = writers.get(w)
    val n = x.number + 1
    all {
      x.phase == "put",
      if (present.contains(n)) all { become(w, failed(x)), storageStays }
      else all {
        become(w, { ...x, phase: "check" }),
        claims' = claims.put(n, x.next),
        present' = present.union(Set(n)),
        objs' = objs, low' = low, published' = published, count' = count, logStays,
      },
    }
  }

  action checkClaim(w: int): bool = {
    val x = writers.get(w)
    val n = x.number + 1
    val isNext = if (x.number == 0) max(present) == 1
      else present.contains(x.number) and claims.get(x.number) == x.made
    all {
      x.phase == "check",
      if (ChecksBefore implies isNext) all {
        become(w, { ...x, epoch: if (x.epoch == 0) n else x.epoch, number: n, made: x.next, phase: x.after }),
        published' = published.union(x.next.cks.map(c => c.id)),
        claims' = claims, present' = present, objs' = objs, low' = low, count' = count, logStays,
      } else all { become(w, failed(x)), storageStays },
    }
  }

  /// The records after the newest of the checkpoints `cks`
  pure def recordsAfter(recs: Set[LogRec], cks: Set[Ckpt]): Set[LogRec] = recs.filter(r => r.at > newest(cks))

  /// A new writer's epoch at the log nodes, which refuse older ones then, and the replay of the log
  action seal(w: int): bool = {
    val x = writers.get(w)
    all {
      x.phase == "seal",
      if (x.epoch < sealed) all { become(w, { ...x, phase: "gone" }), storageStays }
      else all {
        become(w, { ...x, phase: "idle", known: log }),
        sealed' = x.epoch, log' = log, larges' = larges,
        claims' = claims, present' = present, objs' = objs, low' = low, published' = published, count' = count,
      },
    }
  }

  /// A client uploads the file of a large transaction. The commits don't wait for the publishing thread
  action sendLarge(w: int): bool = {
    val x = writers.get(w)
    val file = { epoch: x.epoch, id: count + 1 }
    all {
      x.epoch > 0, x.phase != "seal", larges < Larges,
      become(w, { ...x, sent: x.sent.union(Set(file)) }),
      objs' = objs.union(Set(file)), count' = count + 1, larges' = larges + 1,
      log' = log, sealed' = sealed,
      claims' = claims, present' = present, low' = low, published' = published,
    }
  }

  /// The log nodes take its record
  action land(w: int): bool = {
    val x = writers.get(w)
    nondet file = x.sent.oneOf()
    all {
      x.epoch == sealed, log.forall(r => r.file != file),
      log' = log.union(Set({ at: count + 1, file: file })), count' = count + 1,
      larges' = larges, sealed' = sealed, writers' = writers,
      claims' = claims, present' = present, objs' = objs, low' = low, published' = published,
    }
  }

  /// The writer hears that the record is in the log, or refuses the commit before the log gets it
  action answer(w: int): bool = {
    val x = writers.get(w)
    nondet file = x.sent.oneOf()
    all {
      become(w, { ...x, sent: x.sent.exclude(Set(file)), known: x.known.union(log.filter(r => r.file == file)) }),
      storageStays,
    }
  }

  /// Uploads a new run and a checkpoint, which may need the run of the one before, too
  action publish(w: int): bool = {
    val x = writers.get(w)
    val id = count + 1
    val file = { epoch: x.epoch, id: id }
    val before = x.made.cks.filter(c => c.id == newest(x.made.cks)).map(c => c.file)
    // The file of a large transaction becomes a run as it is
    val large = recordsAfter(x.known, x.made.cks).map(r => r.file)
    nondet old = before.union(large).union(Set(file)).oneOf()
    val c = { epoch: x.epoch, id: id, file: file, old: old }
    all {
      x.phase == "idle", count - larges - log.size() < Publishes,
      // A checkpoint has only versions that the store applied, all of them before its own
      log.forall(r => not(x.sent.contains(r.file))),
      become(w, { ...x, next: { by: w, cks: x.made.cks.union(Set(c)) }, phase: "put", after: "idle" }),
      objs' = objs.union(Set(file, { epoch: x.epoch, id: -id })),
      count' = id, logStays,
      claims' = claims, present' = present, low' = low, published' = published,
    }
  }

  /// Keeps only the newest checkpoint
  action collect(w: int): bool = {
    val x = writers.get(w)
    val wanted = { by: w, cks: x.made.cks.filter(c => c.id == newest(x.made.cks)) }
    all {
      x.phase == "idle", x.made.cks != Set(),
      if (wanted == x.made) become(w, { ...x, next: wanted, phase: "list" })
      else if (ClaimsFirst) become(w, { ...x, next: wanted, phase: "put", after: "list" })
      else become(w, { ...x, made: wanted, phase: "list" }),
      storageStays,
    }
  }

  action listObjects(w: int): bool = {
    val x = writers.get(w)
    val large = Set("log").intersect(Keeps).map(_ => recordsAfter(x.known, x.made.cks).map(r => r.file))
      .union(Set("sent").intersect(Keeps).map(_ => x.sent)).flatten()
    all {
      x.phase == "list",
      become(w, { ...x, phase: "delete", doomed: objs.exclude(needed(x.made.cks)).exclude(large).filter(o => ChecksEpoch implies o.epoch <= x.epoch) }),
      storageStays,
    }
  }

  action deleteOne(w: int): bool = {
    val x = writers.get(w)
    nondet o = x.doomed.oneOf()
    all {
      x.phase == "delete",
      objs' = objs.exclude(Set(o)), become(w, { ...x, doomed: x.doomed.exclude(Set(o)) }),
      claims' = claims, present' = present, low' = low, published' = published, count' = count, logStays,
    }
  }

  /// `deleteOld`: the archived log before the oldest checkpoint
  action cut(w: int): bool = {
    val x = writers.get(w)
    all {
      x.phase == "delete", x.doomed == Set(),
      low' = max(Set(low, oldest(x.made.cks))),
      become(w, { ...x, phase: "trim" }),
      claims' = claims, present' = present, objs' = objs, published' = published, count' = count, logStays,
    }
  }

  /// Deletes the claims before the writer's last one, the oldest first
  action trim(w: int): bool = {
    val x = writers.get(w)
    val old = present.filter(n => n < x.number)
    all {
      x.phase == "trim",
      if (old == Set()) all { become(w, { ...x, phase: "idle" }), storageStays }
      else all {
        present' = present.filter(n => old.exists(m => m < n) or n >= x.number),
        become(w, x),
        claims' = claims, objs' = objs, low' = low, published' = published, count' = count, logStays,
      },
    }
  }

  action step = {
    nondet w = Writers.oneOf()
    any { open(w), putClaim(w), checkClaim(w), seal(w), sendLarge(w), land(w), answer(w), publish(w), collect(w), listObjects(w), deleteOne(w), cut(w), trim(w) }
  }

  // ---- Properties ----

  val last = claims.get(max(present))
  /// The next writer finds the checkpoints of the last claim, with their files and the log after them,
  /// and the files that this log names
  val opens = needed(last.cks).union(recordsAfter(log, last.cks).map(r => r.file)).subseteq(objs) and (last.cks != Set() implies low <= oldest(last.cks))
  /// It starts from the newest checkpoint that was ever published
  val goesOn = newest(last.cks) >= max(published)
  /// No two writers believe that they made the same claim
  val oneOwner = Writers.forall(a => Writers.forall(b => (a != b and writers.get(a).epoch > 0 and
    writers.get(b).epoch > 0) implies writers.get(a).number != writers.get(b).number))
  val safe = opens and goesOn and oneOwner

  // Reachable: each of these must be violated
  /// A replaced writer is about to delete, after the new one published
  val neverLateDelete = not(Writers.exists(a => writers.get(a).doomed != Set() and
    writers.get(a).phase == "delete" and last.by != a and
    last.cks.exists(c => c.epoch > writers.get(a).epoch)))
  /// A writer that was replaced before it heard of its commit is about to delete
  val neverLateAnswer = not(Writers.exists(a => writers.get(a).epoch < sealed and
    writers.get(a).phase == "delete" and log.exists(r => writers.get(a).sent.contains(r.file))))
  /// A writer finds a number free that others had taken
  val neverFreed = not(Writers.exists(a => writers.get(a).phase == "check" and
    writers.get(a).number + 1 < max(present)))
}

module Shared {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = true, ClaimsFirst = true, Keeps = Set("log", "sent"),
    Writers = Set(1, 2), Publishes = 3, Larges = 0).*
}

module SharedThree {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = true, ClaimsFirst = true, Keeps = Set("log", "sent"),
    Writers = Set(1, 2, 3), Publishes = 2, Larges = 0).*
}

module DeletesNewer {
  import OltpSharedStore(ChecksEpoch = false, ChecksBefore = true, ClaimsFirst = true, Keeps = Set("log", "sent"),
    Writers = Set(1, 2), Publishes = 2, Larges = 0).*
}

module TakesFreeNumber {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = false, ClaimsFirst = true, Keeps = Set("log", "sent"),
    Writers = Set(1, 2), Publishes = 2, Larges = 0).*
}

module DeletesBeforeClaim {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = true, ClaimsFirst = false, Keeps = Set("log", "sent"),
    Writers = Set(1, 2), Publishes = 3, Larges = 0).*
}

module Large {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = true, ClaimsFirst = true, Keeps = Set("log", "sent"),
    Writers = Set(1, 2), Publishes = 2, Larges = 1).*
}

module LargeTwo {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = true, ClaimsFirst = true, Keeps = Set("log", "sent"),
    Writers = Set(1, 2), Publishes = 2, Larges = 2).*
}

module ForgetsUnanswered {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = true, ClaimsFirst = true, Keeps = Set("log"),
    Writers = Set(1, 2), Publishes = 2, Larges = 1).*
}

module ForgetsLog {
  import OltpSharedStore(ChecksEpoch = true, ChecksBefore = true, ClaimsFirst = true, Keeps = Set("sent"),
    Writers = Set(1, 2), Publishes = 2, Larges = 1).*
}
