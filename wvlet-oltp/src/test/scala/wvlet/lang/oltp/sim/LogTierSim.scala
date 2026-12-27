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

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.oltp.*
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.IOPath

import scala.collection.mutable

import SimCheck.*

/**
  * Fault rates of one run, drawn from its seed so that different seeds stress different faults.
  *
  * @param dropRate
  *   the chance a message is lost
  * @param maxDelayMicros
  *   the longest a message takes to arrive
  * @param crashRate
  *   the chance a file change crashes its node
  * @param keepUnsynced
  *   the chance an unsynced file change survives a crash
  * @param nodeCrashEvery
  *   the mean time between power losses of a node, in microseconds
  * @param failoverEvery
  *   the mean time between new writers, in microseconds
  * @param partitionEvery
  *   the mean time between partitions, in microseconds
  * @param zombieRate
  *   the chance that a replaced writer keeps running, unaware that it was replaced
  */
case class LogFaults(
    dropRate: Double,
    maxDelayMicros: Long,
    crashRate: Double,
    keepUnsynced: Double,
    nodeCrashEvery: Long,
    failoverEvery: Long,
    partitionEvery: Long,
    zombieRate: Double
)

object LogFaults:
  def draw(rng: scala.util.Random): LogFaults = LogFaults(
    dropRate = Seq(0.0, 0.01, 0.05, 0.2)(rng.nextInt(4)),
    maxDelayMicros = Seq(500L, 2000L, 20000L)(rng.nextInt(3)),
    crashRate = Seq(0.0, 0.002, 0.01, 0.05)(rng.nextInt(4)),
    keepUnsynced = Seq(0.0, 0.5, 1.0)(rng.nextInt(3)),
    nodeCrashEvery = Seq(50000L, 200000L, 1000000L)(rng.nextInt(3)),
    failoverEvery = Seq(30000L, 150000L, 600000L)(rng.nextInt(3)),
    partitionEvery = Seq(40000L, 200000L, 1000000L)(rng.nextInt(3)),
    zombieRate = Seq(0.0, 0.5, 1.0)(rng.nextInt(3))
  )

/**
  * The replicated log tier under simulation: three real [[LogNode]]s, each over its own
  * [[SimFileSystem]], and a real [[EpochWriter]] per epoch with epochs claimed in a [[LogArchive]].
  * The writers' threads of [[ReplicatedCommitLog]] become events: seals and deliveries travel over
  * a [[SimNet]], and a writer acknowledges a prefix once a majority answered that it holds it.
  *
  * Every step the code takes is replayed on [[EpochModel]] (`Epoch.step`) and must apply exactly
  * when the model's does, with each node's state equal to the model's, also across crashes in the
  * middle of a step. Every acknowledged prefix must be in the log each later epoch recovers.
  *
  * The layer above appends records through a serving writer; [[onAck]] tells it which versions
  * became durable.
  */
class LogTierSim(loop: SimLoop, net: SimNet, val faults: LogFaults, nodeCount: Int = 3):
  private val rng     = loop.rng
  private val archive = LogArchive(MemoryObjectStore(), ObjectUri("sim", "log"))

  /** Whether crashes in file calls are injected; off once the run heals */
  var faultsOn: Boolean = true

  /** The model state the code's steps must follow */
  var model: EpochModel = EpochModel.init(nodeCount)

  // Model entries for records: the model's logs are numbers
  private val entryIds                   = mutable.HashMap.empty[TxnRecord, Int]
  private def entryOf(r: TxnRecord): Int = entryIds.getOrElseUpdate(r, entryIds.size + 1)

  // Acknowledged prefixes as (epoch, entries)
  private val acks = mutable.ArrayBuffer.empty[(Long, Vector[Int])]

  /** Called with the writer's epoch and its acknowledged prefix, as records, when it grows */
  var onAck: (Long, Long) => Unit = (_, _) => ()

  // ---------------------------------------------------------------- nodes

  private val stubs: IndexedSeq[LogNodeClient] = (0 until nodeCount).map { i =>
    new LogNodeClient:
      override def id: Int                              = i
      override def seal(epoch: Long): Option[SealReply] =
        throw UnsupportedOperationException("simulated")
      override def deliver(epoch: Long, start: Long, records: IndexedSeq[TxnRecord]): Delivery =
        throw UnsupportedOperationException("simulated")
      override def truncateBefore(version: Long): Unit =
        throw UnsupportedOperationException("simulated")
  }

  /** A log node and its disk; down after a crash until it restarts */
  class SimNode(val id: Int):
    val name: String          = s"n${id}"
    val fs                    = SimFileSystem(rng, faults.crashRate, faults.keepUnsynced)
    private val dir           = IOPath.parse(s"/node-${id}")
    var node: Option[LogNode] = Some(LogNode(id, dir, segmentBytes = 256, fs = fs))
    fs.armed = faultsOn

    def isUp: Boolean = node.nonEmpty

    private def open(): LogNode = LogNode(id, dir, segmentBytes = 256, fs = fs)

    /** The node's state equals the model's node */
    def checkState(n: LogNode, what: String): Unit = expect(
      matches(n, model.nodes(id)),
      s"Node ${id} ${what}: ${describe(n)} but the model has ${show(model.nodes(id))}"
    )

    private def matches(n: LogNode, m: EpochModel.Node): Boolean =
      val local = n.readFrom(1)
      n.promised == m.promised && n.epoch == m.epoch && n.length == m.log.length &&
      local.map(entryOf) == m.log.takeRight(local.size) &&
      local.headOption.forall(_.version == n.length - local.size + 1)

    private def describe(n: LogNode): String =
      val local = n.readFrom(1).map(entryOf)
      s"promised ${n.promised}, epoch ${n.epoch}, length ${n.length}, ${local
          .size} local ending ${local.takeRight(5)}"

    private def show(m: EpochModel.Node): String =
      s"promised ${m.promised}, epoch ${m.epoch}, length ${m.log.size} ending ${m.log.takeRight(5)}"

    /**
      * Runs a step on the node. When it crashes midway, the node must come back in the state before
      * the step or in one of the states `posts` it may leave, and the model follows.
      */
    def step[A](what: String, posts: => Seq[EpochModel])(f: LogNode => A): Option[A] =
      node match
        case None =>
          loop.note(s"${name} down: ${what}")
          None
        case Some(n) =>
          try
            Some(f(n))
          catch
            case e: SimCrash =>
              loop.note(s"${name} ${e.getMessage} during ${what}")
              crashed(posts)
              None

    /** A power loss now; with `posts`, in the middle of a step that may leave one of them */
    def crashed(posts: Seq[EpochModel]): Unit =
      node = None
      fs.armed = false
      fs.crash()
      val n = open()
      posts.find(p => matches(n, p.nodes(id))) match
        case Some(p) =>
          model = p
        case None =>
          checkState(n, "after a crash")
      n.close()
      loop.after(10000 + rng.nextLong(100000), s"${name} restart")(restart())

    def restart(): Unit =
      if node.isEmpty then
        fs.armed = faultsOn
        try
          val n = open()
          node = Some(n)
          checkState(n, "after a restart")
        catch
          case e: SimCrash =>
            loop.note(s"${name} ${e.getMessage} while opening")
            crashed(Nil)

    def powerLoss(): Unit = node.foreach { n =>
      loop.note(s"${name} power loss")
      crashed(Nil)
    }

  end SimNode

  val nodes: IndexedSeq[SimNode] = (0 until nodeCount).map(SimNode(_))

  private def onSeal(i: Int, w: SimWriter): Unit =
    val nd   = nodes(i)
    val e    = w.epoch
    val late = model.wlog.contains(e)
    val post =
      if late then
        model.lateSeal(e, i)
      else
        model.sealNode(e, i)
    nd.step(s"seal ${e}", post.toSeq)(_.seal(e))
      .foreach { reply =>
        expect(
          reply.isDefined == post.isDefined,
          s"Node ${i} answered the seal of ${e} with ${reply} but the model's step gives ${post.map(
              _ => "a reply"
            )}"
        )
        post.foreach(model = _)
        reply.foreach { r =>
          val m = model.replies.getOrElse(e, Vector.empty).lastOption
          if !late then
            expect(
              m.exists(x => x.epoch == r.epoch && x.log.length == r.length) &&
                r.records.map(entryOf) == m.get.log.drop(r.start.toInt),
              s"Node ${i}'s seal reply ${r} differs from the model's ${m}"
            )
          net.send(nd.name, w.name, s"sealed ${e} by ${i}")(w.onSealReply(r))
        }
        nd.node.foreach(nd.checkState(_, s"after the seal of ${e}"))
      }

  end onSeal

  private def onDeliver(
      i: Int,
      w: SimWriter,
      start: Long,
      records: IndexedSeq[TxnRecord],
      sentAt: Long
  ): Unit =
    val nd   = nodes(i)
    val e    = w.epoch
    val n    = start + records.size
    val post = model.deliver(e, i, n)
    // A torn append may keep some whole records: the node then took a shorter prefix
    val partial = (start + 1 until n).flatMap(model.deliver(e, i, _))
    nd.step(s"deliver ${e} ${start}+${records.size}", post.toSeq ++ partial)(
        _.deliver(e, start, records)
      )
      .foreach { d =>
        d match
          case Delivery.Taken(len) =>
            expect(
              post.nonEmpty && len == n,
              s"Node ${i} took ${len} of epoch ${e}; model: ${post}"
            )
            model = post.get
          case other =>
            expect(
              post.isEmpty,
              s"Node ${i} answered ${other} to epoch ${e} at ${n}; the model takes it"
            )
        nd.node.foreach(nd.checkState(_, s"after a delivery of epoch ${e}"))
        net.send(nd.name, w.name, s"delivered ${e} to ${i}: ${d}")(w.onDelivery(i, d, sentAt))
      }

  end onDeliver

  private def onTruncate(i: Int, v: Long): Unit =
    val nd = nodes(i)
    nd.step(s"truncate ${v}", Nil)(_.truncateBefore(v))
      .foreach(_ => nd.node.foreach(nd.checkState(_, s"after truncating ${v}")))

  // ---------------------------------------------------------------- writers

  private enum Phase:
    case Sealing,
      Syncing,
      Serving,
      Stopped

  /** The writer of one epoch: [[ReplicatedCommitLog]]'s steps as events */
  class SimWriter(val epoch: Long):
    val name: String        = s"w${epoch}"
    val writer: EpochWriter =
      if epoch == 0 then
        EpochWriter.first(stubs)
      else
        EpochWriter(epoch, stubs)

    private var phase =
      if epoch == 0 then
        Phase.Serving
      else
        Phase.Sealing

    // The log as model entries
    private var entries = Vector.empty[Int]
    // When the request in flight to each node was sent, or -1
    private val inflight = Array.fill(nodeCount)(-1L)
    private val timeout  = 20000L
    // The truncate each node gets once it took this epoch's log up to it, or 0
    private val truncates = Array.fill(nodeCount)(0L)

    def isServing: Boolean = phase == Phase.Serving
    def isStopped: Boolean = phase == Phase.Stopped

    def stop(): Unit =
      loop.note(s"${name} stops")
      phase = Phase.Stopped

    def start(): Unit = tick()

    private def sendSeals(): Unit =
      val replied = writer.sealedNodes
      nodes
        .filterNot(n => replied.contains(n.id))
        .foreach(n => net.send(name, n.name, s"seal ${epoch}")(onSeal(n.id, this)))

    private def tick(): Unit =
      if phase != Phase.Stopped then
        if phase == Phase.Sealing then
          sendSeals()
        else
          pump()
        loop.after(timeout, s"${name} tick")(tick())

    def onSealReply(r: SealReply): Unit =
      if phase == Phase.Sealing && writer.recordSeal(r) && writer.isQuorum(writer.sealedNodes) then
        recover(writer.sealedNodes)

    private def recover(m: Seq[Int]): Unit =
      val r    = writer.recover(m)
      val post = model.recover(epoch, m)
      expect(r.isDefined == post.isDefined, s"${name} recovered ${r}; the model gives ${post}")
      r.foreach { reply =>
        val (next, rb) = post.get
        val log        =
          archive.read(1, reply.start).map(entryOf).toIndexedSeq ++ reply.records.map(entryOf)
        expect(
          log == rb.log,
          s"${name} recovered ${log} from node ${reply.node}; the model recovers ${rb.log}"
        )
        model = next
        entries = log.toVector
        // No acknowledged commit is lost: every prefix an earlier epoch acknowledged is in this log
        acks.foreach { (e, p) =>
          if e < epoch then
            expect(
              entries.startsWith(p),
              s"${name} recovered ${entries}, losing the prefix ${p} epoch ${e} acknowledged"
            )
        }
        loop.note(s"${name} recovered ${entries.size} from node ${reply.node}")
        phase = Phase.Syncing
        pump()
      }

    /** Appends records that continue the log, while serving */
    def append(records: IndexedSeq[TxnRecord]): Unit =
      if phase == Phase.Serving && records.nonEmpty then
        expect(writer.append(records), s"${name} could not append")
        model = model.append(epoch, records.map(entryOf)).get
        entries = entries ++ records.map(entryOf)
        pump()

    /** Sends each node the log it lacks, when no request to it is in flight */
    private def pump(): Unit =
      if phase == Phase.Syncing || phase == Phase.Serving then
        val n = writer.length
        nodes.foreach { nd =>
          val i    = nd.id
          val busy = inflight(i) >= 0 && loop.now - inflight(i) < timeout
          if !busy && writer.tookBy(i) < n then
            writer
              .deliveryFor(i, n)
              .foreach { (start, records) =>
                val sentAt = loop.now
                inflight(i) = sentAt
                net.send(name, nd.name, s"deliver ${epoch} ${start}+${records.size}")(
                  onDeliver(i, this, start, records, sentAt)
                )
              }
        }

    def onDelivery(i: Int, d: Delivery, sentAt: Long): Unit =
      if phase != Phase.Stopped then
        // A late answer to a timed-out request leaves the newer request in flight
        if inflight(i) == sentAt then
          inflight(i) = -1
        writer.recordDelivery(i, d)
        d match
          case Delivery.Fenced(p) =>
            loop.note(s"${name} fenced by epoch ${p}")
            phase = Phase.Stopped
          case _ =>
            sendTruncate(i)
            tryAck()
            pump()

    private def tryAck(): Unit =
      val took  = nodes.map(nd => writer.tookBy(nd.id)).sorted.reverse
      val n     = took(nodeCount / 2)
      val ready =
        if phase == Phase.Syncing then
          // The recovered log must be durable in this epoch before it serves, even when empty
          n >= writer.baseLength
        else
          n > writer.acknowledged
      if ready then
        val m = nodes.map(_.id).filter(i => writer.tookBy(i) >= n)
        expect(writer.ack(n, m), s"${name} could not acknowledge ${n} with ${m}")
        model.ack(epoch, n, m) match
          case Some(next) =>
            model = next
          case None =>
            violation(s"${name} acknowledged ${n} with nodes ${m}; the model does not")
        val prefix = entries.take(n.toInt)
        acks += epoch -> prefix
        loop.note(s"${name} acked ${n}")
        if phase == Phase.Syncing then
          phase = Phase.Serving
        onAck(epoch, n)

    /** Archives the acknowledged prefix and lets the nodes drop it, as truncateBefore does */
    def archiveAcked(): Unit =
      if phase == Phase.Serving then
        val cut  = writer.acknowledged
        var done = false
        while !done && writer.archived < cut do
          val from    = writer.archived
          val records = writer.tailFrom(from + 1).takeWhile(_.version <= cut)
          val end     = archive.write(from, records)
          if end <= writer.length then
            writer.archivedThrough(end)
          else
            done = true
        val through = writer.archived
        nodes.foreach { nd =>
          truncates(nd.id) = through + 1
          sendTruncate(nd.id)
        }

    private def sendTruncate(i: Int): Unit =
      val v = truncates(i)
      if v > 0 && writer.tookBy(i) >= v - 1 then
        truncates(i) = 0
        net.send(name, nodes(i).name, s"truncate ${v}")(onTruncate(i, v))

  end SimWriter

  val writers = mutable.ArrayBuffer[SimWriter](SimWriter(0))

  /** The newest writer */
  def current: SimWriter = writers.last

  /** Writer `w`'s records from `from` through `to`: the archive, then its tail */
  def records(w: SimWriter, from: Long, to: Long): IndexedSeq[TxnRecord] =
    val archived = w.writer.archived
    archive.read(from, to.min(archived)).toIndexedSeq ++
      w.writer.tailFrom(from.max(archived + 1)).takeWhile(_.version <= to)

  /** Starts the writer of the next epoch; the current one stops, or runs on as a zombie */
  def failover(zombie: Boolean): SimWriter =
    val e = archive.latestEpoch + 1
    expect(archive.claim(e, s"w${e}"), s"Epoch ${e} could not be claimed")
    model = model.start(e).getOrElse(violation(s"The model can't start epoch ${e}"))
    if !zombie then
      current.stop()
    val w = SimWriter(e)
    writers += w
    loop.note(
      s"failover to ${w.name}${
          if zombie then
            " with a zombie"
          else
            ""
        }"
    )
    w.start()
    w

  /** The archive and the acknowledged prefixes agree with the newest writer's log */
  def finalCheck(): Unit =
    val w = current
    expect(w.isServing, s"${w.name} did not recover after the faults healed")
    val log =
      archive.read(1, w.writer.archived).map(entryOf).toIndexedSeq ++
        w.writer.tailFrom(w.writer.archived + 1).map(entryOf)
    acks.foreach { (e, p) =>
      expect(log.startsWith(p), s"The final log ${log} lost the prefix ${p} acknowledged in ${e}")
    }
    nodes.foreach(nd => nd.node.foreach(nd.checkState(_, "at the end")))

  /** The number of acknowledged prefixes, crashes, and epochs, for the run summary */
  def summary: String =
    val crashes = nodes.map(_.fs.injectedCrashes).sum
    s"epochs ${writers.size}, acks ${acks.size}, acked length ${acks
        .map(_._2.size)
        .maxOption
        .getOrElse(0)}, crashes in calls ${crashes}"

end LogTierSim
