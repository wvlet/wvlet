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

import wvlet.lang.api.WvletLangException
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
  * @param wipeEvery
  *   the mean time between losses of a node's disk, in microseconds
  * @param partBytes
  *   the size of the parts that logs are sent and read in
  */
case class LogFaults(
    dropRate: Double,
    maxDelayMicros: Long,
    crashRate: Double,
    keepUnsynced: Double,
    nodeCrashEvery: Long,
    failoverEvery: Long,
    partitionEvery: Long,
    zombieRate: Double,
    wipeEvery: Long,
    partBytes: Long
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
    zombieRate = Seq(0.0, 0.5, 1.0)(rng.nextInt(3)),
    wipeEvery = Seq(60000L, 200000L, 1000000L)(rng.nextInt(3)),
    partBytes = Seq(1L, 300L, EpochWriter.partBytes)(rng.nextInt(3))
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
  var model: EpochModel = EpochModel.init((0 until nodeCount).toVector)

  // The k-th disk of node i is `i.k`, and node `i + nodeCount * k` of the model
  private def diskName(node: Int, k: Int): String = s"${node}.${k}"
  private def modelNode(disk: String): Int        =
    disk.split('.') match
      case Array(i, k) =>
        i.toInt + nodeCount * k.toInt
      case _ =>
        violation(s"Unknown disk ${disk}")

  private val group = "sim"

  /** The disks lost and the new ones made members so far */
  var wipes: Int      = 0
  var admissions: Int = 0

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
      private def simulated: Nothing = throw UnsupportedOperationException("simulated")
      override def id: Int           = i
      override def info(by: Option[LogEpoch]): LogNodeInfo           = simulated
      override def seal(to: LogEpoch)                                = simulated
      override def read(to: LogEpoch, version: Long, maxBytes: Long) = simulated
      override def deliver(to: LogEpoch, part: LogPart)              = simulated
      override def truncateBefore(to: LogEpoch, version: Long)       = simulated
  }

  /** A log node and its disk; down after a crash until it restarts */
  class SimNode(val id: Int):
    val name: String          = s"n${id}"
    private def newDisk()     = SimFileSystem(rng, faults.crashRate, faults.keepUnsynced)
    private var disks         = 0
    var fs                    = newDisk()
    private val dir           = IOPath.parse(s"/node-${id}")
    var node: Option[LogNode] = Some(open())
    fs.armed = faultsOn

    def isUp: Boolean = node.nonEmpty

    /** The node's disk as a node of the model */
    def inModel: Int = id + nodeCount * disks

    private def open(): LogNode = LogNode(
      id,
      dir,
      segmentBytes = 256,
      fs = fs,
      newDisk = () => diskName(id, disks)
    )

    /** The disk is gone, and the node comes back with an empty one */
    def wipe(): Unit = node.foreach { n =>
      loop.note(s"${name} loses its disk")
      wipes += 1
      n.close()
      fs = newDisk()
      disks += 1
      node = Some(open())
      fs.armed = faultsOn
    }

    /** The node's state equals the model's node */
    def checkState(n: LogNode, what: String): Unit = expect(
      matches(n, model.node(inModel)),
      s"Node ${id} ${what}: ${describe(n)} but the model has ${show(model.node(inModel))}"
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
      posts.find(p => matches(n, p.node(inModel))) match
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

  /** Whether a node can lose its disk: the log is lost, too, once a majority of the members are */
  def canWipe: Boolean = nodes.forall(nd => nd.isUp && model.members.contains(nd.inModel))

  private def onSeal(i: Int, w: SimWriter): Unit =
    val nd   = nodes(i)
    val d    = nd.inModel
    val e    = w.epoch
    val late = model.wlog.contains(e)
    val post =
      if late then
        model.lateSeal(e, d)
      else
        model.sealNode(e, d)
    nd.step(s"seal ${e}", post.toSeq)(_.seal(w.to))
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
              m.exists(x => x.epoch == r.epoch && x.log.length == r.length),
              s"Node ${i}'s seal reply ${r} differs from the model's ${m}"
            )
          net.send(nd.name, w.name, s"sealed ${e} by ${i}")(w.onSealReply(r))
        }
        nd.node.foreach(nd.checkState(_, s"after the seal of ${e}"))
      }

  end onSeal

  private def onDeliver(i: Int, w: SimWriter, part: LogPart, sentAt: Long): Unit =
    val nd   = nodes(i)
    val d    = nd.inModel
    val e    = w.epoch
    val post = model.deliver(e, d, part.end)
    // A torn append may keep some whole records: the node then took a shorter prefix
    val partial = (part.start until part.end).flatMap(model.deliver(e, d, _))
    nd.step(s"deliver ${e} ${part.start}+${part.records.size}", post.toSeq ++ partial)(
        _.deliver(w.to, part)
      )
      .foreach { reply =>
        reply.delivery match
          case Delivery.Taken(len) =>
            expect(
              post.nonEmpty && len == part.end,
              s"Node ${i} took ${len} of epoch ${e}; model: ${post}"
            )
            model = post.get
          case Delivery.Staged(len) =>
            // The node keeps its older log until it has the new one's base
            expect(len < part.base, s"Node ${i} kept its log at ${len} of epoch ${e}: ${part.base}")
          case Delivery.Missing =>
            expect(!part.fromArchive, s"Node ${i} refused what follows the archive's end")
          case other =>
            expect(
              post.isEmpty,
              s"Node ${i} answered ${other} to epoch ${e} at ${part.end}; the model takes it"
            )
        nd.node.foreach(nd.checkState(_, s"after a delivery of epoch ${e}"))
        net.send(nd.name, w.name, s"delivered ${e} to ${i}: ${reply}")(
          w.onDelivery(i, reply, sentAt)
        )
      }

  end onDeliver

  private def onNodeRead(i: Int, w: SimWriter, r: SealReply, version: Long): Unit =
    val nd = nodes(i)
    nd.step(s"read ${version} for ${w.epoch}", Nil)(n =>
        try
          Some(n.read(w.to, version, faults.partBytes))
        catch
          case e: WvletLangException =>
            loop.note(s"${nd.name} can't be read: ${e.getMessage}")
            None
      )
      .flatten
      .foreach(rs => net.send(nd.name, w.name, s"read ${rs.size} from ${i}")(w.onRead(r, rs)))

  private def onCheck(i: Int, w: SimWriter): Unit =
    val nd = nodes(i)
    nd.step("info", Nil)(_.info())
      .foreach(info => net.send(nd.name, w.name, s"disk ${info.disk}")(w.onDisk(i, info.disk)))

  private def onTruncate(i: Int, w: SimWriter, v: Long): Unit =
    val nd = nodes(i)
    nd.step(s"truncate ${v}", Nil)(_.truncateBefore(w.to, v))
      .foreach(_ => nd.node.foreach(nd.checkState(_, s"after truncating ${v}")))

  // ---------------------------------------------------------------- writers

  private enum Phase:
    case Sealing,
      Syncing,
      Serving,
      Stopped

  /** The writer of one epoch: [[ReplicatedCommitLog]]'s steps as events */
  class SimWriter(val epoch: Long, claim: EpochClaim):
    val name: String        = s"w${epoch}"
    val to: LogEpoch        = LogEpoch(group, epoch)
    val writer: EpochWriter =
      if epoch == 0 then
        EpochWriter.first(stubs, group, claim.members)
      else
        EpochWriter(epoch, stubs, group, claim.members)

    // The last claim of this writer, or None once another writer took the one after it
    private var lastClaim: Option[Long] = Some(epoch)
    private var claiming                = false
    // The log being read for the recovery: whose, the majority that chose it, and what came so far
    private var reading: Option[(SealReply, Seq[Int], Vector[TxnRecord])] = None
    private var readSinceTick                                             = false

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
          // The node being read doesn't answer: another one, or it again, once it is sealed again
          if !readSinceTick then
            reading.foreach((r, _, _) => writer.forgetSeal(r.node))
            reading = None
          readSinceTick = false
          sendSeals()
        else
          checkDisks()
          pump()
        loop.after(timeout, s"${name} tick")(tick())

    def onSealReply(r: SealReply): Unit =
      if phase == Phase.Sealing then
        writer.recordSeal(r)
        val m = writer.sealedNodes
        if reading.isEmpty && writer.isQuorum(m) then
          writer
            .mostUpToDate(m)
            .foreach { best =>
              reading = Some((best, m, Vector.empty))
              readMore()
            }

    private def readMore(): Unit = reading.foreach { (r, m, records) =>
      readSinceTick = true
      val next = r.start + records.size + 1
      if next > r.length then
        recover(m, r, records)
      else
        net.send(name, nodes(r.node).name, s"read ${epoch} ${next}")(
          onNodeRead(r.node, this, r, next)
        )
    }

    def onRead(r: SealReply, part: IndexedSeq[TxnRecord]): Unit =
      if phase == Phase.Sealing then
        reading
          .filter((of, _, records) =>
            of == r && part.headOption.exists(_.version == r.start + records.size + 1)
          )
          .foreach { (_, m, records) =>
            reading = Some((r, m, records ++ part))
            readMore()
          }

    private def recover(m: Seq[Int], r: SealReply, records: IndexedSeq[TxnRecord]): Unit =
      val post = model.recover(epoch, m.map(i => modelNode(writer.members(i))))
      expect(post.isDefined, s"${name} recovered ${r}; the model does not")
      expect(writer.startFrom(r, records), s"${name} recovered twice")
      Some(r).foreach { reply =>
        val (next, rb) = post.get
        val log = archive.read(1, reply.start).map(entryOf).toIndexedSeq ++ records.map(entryOf)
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
              .deliveryFor(i, n, faults.partBytes)
              .foreach { part =>
                val sentAt = loop.now
                inflight(i) = sentAt
                net.send(name, nd.name, s"deliver ${epoch} ${part.start}+${part.records.size}")(
                  onDeliver(i, this, part, sentAt)
                )
              }
        }

    /** Asks the nodes that lack nothing for their disk, as one may have lost it since */
    private def checkDisks(): Unit = nodes
      .filter(nd => writer.tookBy(nd.id) >= writer.length)
      .foreach(nd => net.send(name, nd.name, "check")(onCheck(nd.id, this)))

    def onDisk(i: Int, disk: String): Unit =
      if phase == Phase.Syncing || phase == Phase.Serving then
        writer.observe(i, disk)
        disks(i) = disk
        admit()
        pump()

    /** Claims the next epoch for a new disk, some time after the writer decided to */
    private def admit(): Unit =
      // An empty node answers that it is at epoch 0 and length 0, which the model doesn't count as
      // having taken epoch 0's empty log. Real logs start with epoch 1
      val hasTaken = epoch > 0 || writer.acknowledged > 0
      if !claiming && phase == Phase.Serving && lastClaim.nonEmpty && hasTaken then
        writer
          .admission()
          .foreach { members =>
            claiming = true
            loop.after(1 + rng.nextLong(20000), s"${name} claims for ${members}") {
              claiming = false
              if phase != Phase.Stopped then
                val e       = lastClaim.get + 1
                val claimed = archive.claim(e, claim.copy(members = members))
                if claimed then
                  val n = writer.acknowledged.max(writer.baseLength)
                  val c = members.map(modelNode).toVector
                  model.admit(epoch, c, n, c.filter(model.took(epoch, _, n))) match
                    case Some(next) =>
                      model = next
                    case None =>
                      violation(s"${name} made ${members} members at ${n}; the model does not")
                  admissions += 1
                else
                  expect(archive.latestEpoch >= e, s"${name} could not claim ${e}")
                writer.admitted(claimed)
                lastClaim = Option.when(claimed)(e)
                tryAck()
            }
          }

    end admit

    // The disk of each node by its last answer
    private val disks = Array.fill(nodeCount)("")

    def onDelivery(i: Int, reply: DeliveryReply, sentAt: Long): Unit =
      if phase != Phase.Stopped then
        // A late answer to a timed-out request leaves the newer request in flight
        if inflight(i) == sentAt then
          inflight(i) = -1
        disks(i) = reply.disk
        writer.recordDelivery(i, reply) match
          case Delivery.Fenced(p) =>
            loop.note(s"${name} fenced by epoch ${p}")
            phase = Phase.Stopped
          case _ =>
            sendTruncate(i)
            tryAck()
            admit()
            pump()

    private def tryAck(): Unit =
      // The recovered log must be durable in this epoch before it serves, even when empty
      val from =
        if phase == Phase.Syncing then
          writer.baseLength
        else
          writer.acknowledged + 1
      val lengths = nodes.map(nd => writer.tookBy(nd.id)).filter(_ >= from).distinct.sorted.reverse
      lengths
        .find(writer.ackIfHeld)
        .foreach { n =>
          val m = nodes.indices.filter(i => writer.tookBy(i) >= n).map(i => modelNode(disks(i)))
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
        }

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
        net.send(name, nodes(i).name, s"truncate ${v}")(onTruncate(i, this, v))

  end SimWriter

  val writers = mutable.ArrayBuffer[SimWriter](
    SimWriter(0, EpochClaim(group, "w0", "w0", (0 until nodeCount).map(diskName(_, 0))))
  )

  /** The newest writer */
  def current: SimWriter = writers.last

  /** Writer `w`'s records from `from` through `to`: the archive, then its tail */
  def records(w: SimWriter, from: Long, to: Long): IndexedSeq[TxnRecord] =
    val archived = w.writer.archived
    archive.read(from, to.min(archived)).toIndexedSeq ++
      w.writer.tailFrom(from.max(archived + 1)).takeWhile(_.version <= to)

  /** Starts the writer of the next epoch; the current one stops, or runs on as a zombie */
  def failover(zombie: Boolean): SimWriter =
    val e      = archive.latestEpoch + 1
    val before =
      if e == 1 then
        EpochClaim(group, "", "", (0 until nodeCount).map(diskName(_, 0)))
      else
        archive.claimOf(e - 1)
    val claim = before.copy(writer = s"w${e}", token = s"w${e}")
    expect(archive.claim(e, claim), s"Epoch ${e} could not be claimed")
    model = model.start(e).getOrElse(violation(s"The model can't start epoch ${e}"))
    if !zombie then
      current.stop()
    val w = SimWriter(e, claim)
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
    expect(
      nodes.forall(nd => model.members.contains(nd.inModel)),
      s"A new disk is not a member at the end: ${w.writer.members}"
    )

  def epochs: Long      = writers.size
  def ackedLength: Long = acks.map(_._2.size.toLong).maxOption.getOrElse(0L)

  /** The crashes injected in file calls */
  def crashes: Long = nodes.map(_.fs.injectedCrashes.toLong).sum

  /** The number of acknowledged prefixes, crashes, and epochs, for the run summary */
  def summary: String =
    s"epochs ${epochs}, acks ${acks
        .size}, acked length ${ackedLength}, crashes in calls ${crashes}, disks lost ${wipes}, admitted ${admissions}"

end LogTierSim
