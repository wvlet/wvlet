/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.oltp.sim

import wvlet.lang.oltp.*

import scala.collection.immutable.TreeMap
import scala.collection.mutable

import SimCheck.*

/**
  * Transactions over the simulated log tier. Each serving writer has a sequencer with a real
  * [[Resolver]] that checks commits in groups while earlier ones are appended, as [[OltpStore]]
  * does, and answers a client once the writer acknowledged its version, or for a rejection the
  * versions it was checked against. Replicas follow the acknowledged log into their own
  * [[LsmStore]]s, and clients run real [[Transaction]]s on a replica's snapshot: transfers between
  * accounts of an [[IndexedTable]] whose index is on the account's branch (SSI), branch moves that
  * read only what they write (SI), branch reports that scan the index and write a count (SSI), and
  * audits.
  *
  * Checks:
  *   - An audit's snapshot keeps the bank's total, and its index entries are exactly its rows'.
  *   - Replicas never apply different records at a version.
  *   - Each writer's first commit starts a history mark at its own version ([[HistoryMarks]]).
  *   - At the end, replaying the final log: every record is one transaction that `Commit.accept`
  *     admits against the log before it; every transaction that read what it writes, or ran under
  *     SSI, read what it would read at the version before its own (serial execution in version
  *     order); every acknowledged transaction is at its version; no rejected one is; and the last
  *     state keeps the total and the index.
  *
  * A transaction writes a marker key, so a log record names the transaction it came from.
  */
class TxnSim(loop: SimLoop, net: SimNet, tier: LogTierSim):
  import TxnSim.*

  private val rng = loop.rng

  // ---------------------------------------------------------------- transactions

  /** What a client did: its snapshot reads, as the snapshot answered them, and its writes */
  private class Txn(
      val id: Int,
      val iso: Isolation,
      val rv: Long,
      val points: Vector[(Bytes, Option[Bytes])],
      val ranges: Vector[(KeyRange, Vector[(Bytes, Bytes)])],
      val req: CommitRequest
  ):
    var outcome: Outcome = Outcome.Pending
    // Frees the client once it hears back
    var onAnswer: () => Unit = () => ()

  private val txns = mutable.ArrayBuffer.empty[Txn]

  /** Reads a replica's snapshot and remembers what it answered */
  private class RecordingSource(replica: SimReplica) extends TransactionSource:
    val points                      = mutable.ArrayBuffer.empty[(Bytes, Option[Bytes])]
    val ranges                      = mutable.ArrayBuffer.empty[(KeyRange, Vector[(Bytes, Bytes)])]
    var sent: Option[CommitRequest] = None

    override def get(key: Bytes, v: Long): Option[Bytes] =
      val value = replica.lsm.get(key, v)
      points += key -> value
      value

    override def scan(range: KeyRange, v: Long): SnapshotScan =
      val entries = replica.lsm.scan(range.from, range.until, v).toVector
      ranges += range -> entries
      SnapshotScan(entries.iterator)

    override private[oltp] def commit(req: CommitRequest): Long =
      sent = Some(req)
      0L

    override private[oltp] def closeSnapshot(v: Long): Unit = ()

  end RecordingSource

  // ---------------------------------------------------------------- replicas

  // The record each version holds, as the first replica to apply it saw it
  private val applied = mutable.HashMap.empty[Long, TxnRecord]

  /** A replica following the acknowledged log; a crash loses it, and it starts again from 0 */
  class SimReplica(val id: Int):
    val name: String     = s"r${id}"
    var lsm: LsmStore    = LsmStore.inMemory()
    var version: Long    = 0L
    private var inflight = false

    def crash(): Unit =
      loop.note(s"${name} crash")
      lsm = LsmStore.inMemory()
      version = 0L

    def pull(): Unit =
      if !inflight then
        val w    = tier.current
        val from = version + 1
        inflight = true
        net.send(name, w.name, s"pull ${from}") {
          val acked = w.writer.acknowledged
          if w.isServing && acked >= from then
            val rs = tier.records(w, from, acked)
            net.send(w.name, name, s"records ${from}+${rs.size}")(receive(from, rs))
        }
        loop.after(20000, s"${name} pull timeout") {
          inflight = false
        }

    private def receive(from: Long, rs: IndexedSeq[TxnRecord]): Unit =
      inflight = false
      if from == version + 1 then
        rs.foreach { r =>
          applied.get(r.version) match
            case Some(prev) =>
              expect(prev == r, s"${name} applied ${r} at ${r.version}; another replica ${prev}")
            case None =>
              applied(r.version) = r
        }
        lsm.apply(rs)
        version = rs.lastOption.map(_.version).getOrElse(version)

  end SimReplica

  val replicas: IndexedSeq[SimReplica] = (0 until 2).map(SimReplica(_))

  // ---------------------------------------------------------------- sequencers

  /** The commit path of one epoch's writer: a resolver and group commit */
  private class Sequencer(w: tier.SimWriter):
    private val resolver = Resolver.evenSplits(3, Some(window))
    private val marker   = HistoryMarker(() => w.epoch + 1)
    private val group    = mutable.ArrayBuffer.empty[(Txn, String)]
    private var flushing = false
    // Versions waiting for the writer's acknowledgement
    private val waiting = mutable.TreeMap.empty[Long, (Txn, String)]
    // Rejections, each with the last version it was checked against, which it waits for
    private val rejected = mutable.ArrayDeque.empty[(Long, Txn, String)]

    def submit(t: Txn, client: String): Unit =
      group += t -> client
      if !flushing then
        flushing = true
        loop.after(500, s"${w.name} commit group")(flush())

    private def flush(): Unit =
      flushing = false
      if w.isServing then
        var version = w.writer.length
        val records = mutable.ArrayBuffer.empty[TxnRecord]
        group.foreach { (t, client) =>
          resolver.check(t.req, version + 1) match
            case None =>
              version += 1
              records += TxnRecord(version, marker(version, t.req.writes)())
              waiting(version) = t -> client
            case Some(reason) =>
              loop.note(s"${w.name} rejects txn ${t.id}: ${reason}")
              rejected += ((version, t, client))
        }
        w.append(records.toIndexedSeq)
        answerRejected(w.writer.acknowledged)
      group.clear()

    def acked(n: Long): Unit =
      while waiting.nonEmpty && waiting.head._1 <= n do
        val (v, (t, client)) = waiting.head
        waiting.remove(v)
        net.send(w.name, client, s"committed ${t.id} at ${v}")(answer(t, Some(v)))
      answerRejected(n)

    private def answerRejected(n: Long): Unit =
      while rejected.nonEmpty && rejected.head._1 <= n do
        val (_, t, client) = rejected.removeHead()
        net.send(w.name, client, s"rejected ${t.id}")(answer(t, None))

  end Sequencer

  private val sequencers = mutable.HashMap.empty[Long, Sequencer]

  private def sequencer(w: tier.SimWriter): Sequencer = sequencers.getOrElseUpdate(
    w.epoch,
    Sequencer(w)
  )

  tier.onAck = (epoch, n) => sequencers.get(epoch).foreach(_.acked(n))

  private def answer(t: Txn, version: Option[Long]): Unit =
    t.outcome match
      case Outcome.Pending | Outcome.Unknown =>
        t.outcome =
          version match
            case Some(v) =>
              Outcome.Committed(v)
            case None =>
              Outcome.Rejected
        t.onAnswer()
      case other =>
        violation(s"Txn ${t.id} answered twice: ${other}, then ${version}")

  // ---------------------------------------------------------------- clients

  /** A client: one transaction at a time, on a random replica's latest version */
  private class Client(val id: Int):
    val name: String     = s"c${id}"
    private var busy     = false
    var running: Boolean = true

    def loopOnce(): Unit =
      loop.after(1000 + rng.nextLong(5000), s"${name} next") {
        if running then
          if !busy then
            runOne()
          loopOnce()
      }

    private def runOne(): Unit =
      val replica = replicas(rng.nextInt(replicas.size))
      val rv      = replica.version
      val roll    = rng.nextInt(10)
      val iso     =
        if roll < 2 then
          Isolation.SI
        else
          Isolation.SSI
      val src   = RecordingSource(replica)
      val t     = Transaction(src, rv, iso)
      val id    = txns.size + 1
      var wrote = false
      if roll >= 8 then
        audit(t, rv, replica)
      else if roll == 7 then
        // A branch report reads a range of the index, so SSI checks its range
        val branch = rng.nextInt(branches)
        val n      = index.lookup(t, Bytes(branch.toString)).size
        t.put(reportKey(branch), Bytes(n.toString))
        wrote = true
      else if iso == Isolation.SI then
        // A branch move reads only the row it writes
        val a = pk(rng.nextInt(accounts))
        table
          .get(t, a)
          .foreach { r =>
            table.upsert(t, a, row(rng.nextInt(branches), balanceOf(r)))
            wrote = true
          }
      else
        val a = rng.nextInt(accounts)
        val b = (a + 1 + rng.nextInt(accounts - 1)) % accounts
        (table.get(t, pk(a)), table.get(t, pk(b))) match
          case (Some(ra), Some(rb)) =>
            val amount = rng.nextInt(50).toLong.min(balanceOf(ra))
            val branch =
              if rng.nextInt(3) == 0 then
                rng.nextInt(branches)
              else
                branchOf(ra)
            table.upsert(t, pk(a), row(branch, balanceOf(ra) - amount))
            table.upsert(t, pk(b), row(branchOf(rb), balanceOf(rb) + amount))
            wrote = true
          case (None, None) =>
            // Open the bank; clients racing here conflict under SSI
            (0 until accounts).foreach(i => table.upsert(t, pk(i), row(i % branches, initial)))
            wrote = true
          case _ =>
            violation(s"${name} saw only one of accounts ${a} and ${b} at ${rv}")
      end if
      if wrote then
        t.put(marker(id), Bytes.empty)
      t.commit()
      src.sent match
        case Some(req) =>
          val txn = Txn(id, iso, rv, src.points.toVector, src.ranges.toVector, req)
          txns += txn
          val w = tier.current
          busy = true
          txn.onAnswer = () => busy = false
          loop.note(s"${name} sends txn ${id} at ${rv}")
          net.send(name, w.name, s"commit ${id}")(sequencer(w).submit(txn, name))
          loop.after(60000, s"${name} timeout ${id}") {
            if txn.outcome == Outcome.Pending then
              // The outcome stays unknown to the client, which moves on
              txn.outcome = Outcome.Unknown
              txn.onAnswer = () => ()
              busy = false
          }
        case _ =>
          ()

    end runOne

    private def audit(t: Transaction, rv: Long, replica: SimReplica): Unit =
      val rows = table.rows(t)
      if rows.nonEmpty then
        val sum = rows.map((_, r) => balanceOf(r)).sum
        expect(
          rows.size == accounts && sum == total,
          s"${name} saw ${rows.size} accounts holding ${sum} at ${rv} on ${replica.name}"
        )
      val expected = rows.map((k, r) => Bytes(branchOf(r).toString) -> k).toSet
      val entries  = index.entries(t).toSet
      expect(
        entries == expected,
        s"${name} saw index entries ${entries} for rows ${rows} at ${rv} on ${replica.name}"
      )

  end Client

  private val clients = (0 until 4).map(Client(_))

  /** Starts the clients and replicas */
  def start(): Unit =
    clients.foreach(_.loopOnce())
    replicas.foreach { r =>
      def follow(): Unit =
        loop.after(2000 + rng.nextLong(3000), s"${r.name} follow") {
          r.pull()
          follow()
        }
      follow()
    }

  /** Crashes a replica at random */
  def crashReplica(): Unit = replicas(rng.nextInt(replicas.size)).crash()

  /** Stops issuing transactions */
  def stopClients(): Unit = clients.foreach(_.running = false)

  // ---------------------------------------------------------------- final check

  /** Replays the final log (versions 1 to `last`) and checks the history against it */
  def finalCheck(log: IndexedSeq[TxnRecord]): Unit =
    var state                                        = TreeMap.empty[Bytes, Bytes]
    val lastWrite                                    = mutable.HashMap.empty[Bytes, Long]
    val seen                                         = mutable.HashSet.empty[Int]
    def rangeOf(r: KeyRange): Vector[(Bytes, Bytes)] =
      (
        r.until match
          case Some(u) =>
            state.range(r.from, u)
          case None =>
            state.rangeFrom(r.from)
      ).toVector
    def writtenAfter(rv: Long)(k: Bytes): Boolean = lastWrite.get(k).exists(_ > rv)
    val marks                                     = log.flatMap { r =>
      val own = r.writes.filter(w => HistoryMarks.isMark(w.key))
      expect(
        own.forall(w => w.key == HistoryMarks.write(r.version, 0).key) && own.size <= 1,
        s"Version ${r.version} writes the marks ${own}"
      )
      own.flatMap(_.value).map(Bytes.readLong(_, 0))
    }
    expect(
      marks == marks.distinct.sorted && log.headOption.forall(_ != HistoryMarks.hide(log.head)),
      s"The marks of the log are ${marks}"
    )
    log.foreach { logged =>
      val r  = HistoryMarks.hide(logged)
      val id = r
        .writes
        .collectFirst {
          case w if w.key.startsWith(markerPrefix) =>
            w.key.slice(markerPrefix.length, w.key.length).utf8.toInt
        }
        .getOrElse(violation(s"Version ${r.version} has no transaction marker"))
      expect(seen.add(id), s"Txn ${id} is in the log twice")
      val t = txns(id - 1)
      expect(t.req.writes == r.writes, s"Version ${r.version} differs from txn ${id}'s writes")
      t.outcome match
        case Outcome.Rejected =>
          violation(s"Txn ${id} was rejected but is at version ${r.version}")
        case Outcome.Committed(v) =>
          expect(v == r.version, s"Txn ${id} was acknowledged at ${v} but is at ${r.version}")
        case _ =>
      // Commit.accept against the log before this version
      val n = r.version - 1
      expect(t.rv <= n && n <= t.rv + window, s"Txn ${id} read at ${t.rv} but is at ${r.version}")
      val conflict =
        t.iso match
          case Isolation.SSI =>
            t.points.exists((k, _) => writtenAfter(t.rv)(k)) ||
            t.ranges.exists((rg, _) => lastWrite.exists((k, v) => v > t.rv && rg.contains(k)))
          case Isolation.SI =>
            r.writes.exists(w => writtenAfter(t.rv)(w.key))
      expect(!conflict, s"Txn ${id} at ${r.version} conflicts with a write after ${t.rv}")
      // Serial execution: what it read at rv is what it would read at the version before its own
      t.points
        .foreach { (k, v) =>
          expect(state.get(k) == v, s"Txn ${id} read ${k}=${v} but serially reads ${state.get(k)}")
        }
      t.ranges
        .foreach { (rg, es) =>
          expect(rangeOf(rg) == es, s"Txn ${id} scanned ${rg} unlike a serial run")
        }
      r.writes
        .foreach { w =>
          state =
            w.value match
              case Some(v) =>
                state.updated(w.key, v)
              case None =>
                state.removed(w.key)
          lastWrite(w.key) = r.version
        }
    }
    txns.foreach { t =>
      t.outcome match
        case Outcome.Committed(v) =>
          expect(seen.contains(t.id), s"Txn ${t.id}, acknowledged at ${v}, is not in the final log")
        case _ =>
    }
    val rows = state.rangeFrom(table.prefix).takeWhile(_._1.startsWith(table.prefix)).toVector
    if rows.nonEmpty then
      expect(rows.map((_, r) => balanceOf(r)).sum == total, s"The final total is not ${total}")
    val entries  = state.rangeFrom(index.prefix).keySet.takeWhile(_.startsWith(index.prefix)).toSet
    val expected =
      rows
        .map((k, r) =>
          index.entryKey(Bytes(branchOf(r).toString), k.slice(table.prefix.length, k.length))
        )
        .toSet
    expect(entries == expected, s"The final index ${entries} does not match the rows")

  end finalCheck

  def committed: Long = txns.count(_.outcome.isInstanceOf[Outcome.Committed])
  def rejected: Long  = txns.count(_.outcome == Outcome.Rejected)

  def summary: String = s"txns ${txns.size}, committed ${committed}, rejected ${rejected}"

end TxnSim

object TxnSim:
  enum Outcome:
    case Pending,
      Unknown,
      Rejected

    case Committed(version: Long)

  private val accounts = 6
  private val branches = 3
  private val initial  = 100L
  private val window   = 200L
  private val total    = accounts * initial

  private val markerPrefix = Bytes(Array[Byte](0))

  private def marker(id: Int): Bytes = markerPrefix ++ Bytes(id.toString)

  private def reportKey(branch: Int): Bytes = Bytes(s"s/${branch}")

  private val index = SecondaryIndex(Bytes("i/"), r => Bytes(branchOf(r).toString))
  private val table = IndexedTable(Bytes("t/"), Seq(index))

  private def pk(i: Int): Bytes = Bytes(f"${i}%03d")

  private def row(branch: Int, balance: Long): Bytes = Bytes(s"${branch}:${balance}")

  private def branchOf(r: Bytes): Int   = r.utf8.takeWhile(_ != ':').toInt
  private def balanceOf(r: Bytes): Long = r.utf8.dropWhile(_ != ':').drop(1).toLong
