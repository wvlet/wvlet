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
package wvlet.lang.oltp.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.oltp.LogArchive
import wvlet.lang.oltp.LogNode
import wvlet.lang.oltp.LogNodeClient
import wvlet.lang.oltp.LogNodeServer
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.RemoteLogNode
import wvlet.lang.oltp.ReplicatedCommitLog
import wvlet.lang.oltp.StoreLock
import wvlet.lang.oltp.Transaction
import wvlet.lang.oltp.WriterWatch
import wvlet.lang.oltp.table.IndexBuilder
import wvlet.lang.oltp.table.OltpTable
import wvlet.lang.oltp.table.StoreSchema
import wvlet.lang.oltp.table.TableError
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.net.URI
import java.nio.file.Path
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.util.control.NonFatal

/**
  * The servers that keep one OLTP store together: each runs a log node, one of them writes, and the
  * others stand by. All but `self` must be the same on every server.
  *
  * @param nodes
  *   the URLs of the servers' log nodes
  * @param self
  *   the one of this server
  * @param shared
  *   the folder of an object store for checkpoints and the older log
  * @param token
  *   what requests between the servers carry
  * @param takeover
  *   how long the writer must be silent before another server takes over
  */
private[connector] case class Replication(
    nodes: Seq[String],
    self: String,
    shared: String,
    token: Option[String],
    takeover: FiniteDuration = Replication.DefaultTakeover
):
  // The token must not get into a message
  override def toString: String = s"Replication(${nodes.mkString(",")}, ${self}, ${shared})"

private[connector] object Replication:
  val DefaultTakeover: FiniteDuration = 10.seconds
  // The writer renews its lease five times in it, over a network that may pause
  val MinTakeover: FiniteDuration = 1.second

/**
  * One server's part of a replicated store: its log node, and the store itself while this server is
  * the writer. A thread waits until the writer is gone ([[WriterWatch]]), opens the store then, and
  * closes it once another server took over.
  *
  * @param objects
  *   the shared storage, and the folder of the store there
  */
private[connector] class ReplicatedStore(
    path: String,
    val tables: Seq[OltpTable],
    config: OltpConfig,
    replication: Replication,
    objects: => (ObjectStore, ObjectUri)
) extends AutoCloseable
    with LogSupport:
  import ReplicatedStore.*

  private class Writer(val log: ReplicatedCommitLog, val store: OltpStore)

  private val dir            = IOPath.of(path)
  private val takeoverMillis = replication.takeover.toMillis
  private val selfIndex      = replication.nodes.indexOf(replication.self)
  private val lock           = StoreLock.acquire(path)
  // What close() closes, the last one first
  private val opened = mutable.Stack.empty[AutoCloseable]
  @volatile
  private var writer: Option[Writer] = None

  // The epoch that another server claimed but no node promised yet, and when this one saw it
  private var claimedByOther = Option.empty[(Long, Long)]
  // The writer of the last epoch that this server knows of
  @volatile
  private var lastWriter = Option.empty[(Long, String)]

  // Why this server could not take over since then, or at all ([[isRefusal]])
  @volatile
  private var lastFailure: Option[Throwable] = None

  // When a server that was refused may try again
  private var retryAt = Option.empty[Long]

  private var closed = false

  private def keep[A <: AutoCloseable](a: A): A =
    opened.push(a)
    a

  private lazy val (archive, checkpointRoot, store) =
    val (s, root) = objects
    (LogArchive(s, root.resolve("log")), root.resolve("checkpoints"), s)

  private val (nodes, watch) =
    try
      if FileSystem.exists(dir.resolve("log")) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${path} holds an OLTP store of a single server, which logNodes can't take over: use " +
              "another folder"
          )
      val own = keep(LogNode(selfIndex, dir.resolve(NodeFolder)))
      val uri = URI.create(replication.self)
      keep(
        LogNodeServer.start(
          own,
          if ConnectorConfig.isLoopbackHost(uri.getHost) then
            "127.0.0.1"
          else
            "0.0.0.0"
          ,
          uri.getPort,
          replication.token
        )
      )
      def clients(timeoutMillis: Long): IndexedSeq[LogNodeClient] =
        replication
          .nodes
          .zipWithIndex
          .map { (n, i) =>
            if i == selfIndex then
              own
            else
              keep(RemoteLogNode(i, n, timeoutMillis, replication.token))
          }
          .toIndexedSeq
      val log = clients(10000)
      // An unreachable server must not count as an answer for longer than the takeover may take
      val asked = clients((takeoverMillis / 4).max(250).min(5000))
      (log, keep(WriterWatch(asked, takeoverMillis, askMillis = (takeoverMillis / 20).min(500))))
    catch
      case e: Throwable =>
        closeAll()
        throw e

  private val thread = Thread(() => run(), "oltp-standby")
  thread.setDaemon(true)
  thread.start()

  private def isClosed: Boolean = synchronized(closed)

  private def pause(millis: Long): Unit = synchronized {
    if !closed then
      wait(millis)
  }

  private def run(): Unit =
    // The first request takes seconds, which a takeover shouldn't. It also finds a wrong setting
    try
      archive.latestEpoch
    catch
      case NonFatal(e) =>
        warn(
          s"Can't read the shared storage of the OLTP store at ${path}, without which this server " +
            s"can't take over: ${e.getMessage}"
        )
    while !isClosed do
      val isSilent = watch.awaitSilence(1000)
      findWriter()
      if isSilent && retryAt.exists(System.nanoTime() - _ < 0) then
        pause(100)
      else if isSilent then
        try
          claimToFollow() match
            case Some(e) =>
              takeOver(e)
              lastFailure = None
            case None =>
              pause(100)
        catch
          case e: WvletLangException if e.statusCode == StatusCode.LOG_FENCED =>
            info(s"Another server takes over the OLTP store at ${path}: ${e.getMessage}")
            pause(500)
          case NonFatal(e) =>
            lastFailure = Some(e)
            warn(s"Could not take over the OLTP store at ${path}: ${e.getMessage}")
            if isRefusal(e) then
              // Its next claim would make the others wait for `takeover` again. So let those that
              // may have the right columns go first
              retryAt = Some(System.nanoTime() + 2 * replication.takeover.toNanos)
            else
              pause(500)
      writer.foreach { w =>
        while !isClosed && !w.store.hasFailed && !w.log.isReplaced && !isStuck(w) do
          pause(100)
        if !isClosed then
          warn(s"This server no longer writes the OLTP store at ${path}")
        stepDown(w)
      }
    end while

  end run

  /** Whether this server fails again until its columns or its version change */
  private def isRefusal(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        w.getCause.isInstanceOf[TableError] || w.statusCode == StatusCode.UNSUPPORTED_LOG_FORMAT
      case _ =>
        false

  /**
    * The last claim, once this server may take the next. A server that claimed an epoch needs some
    * time until the nodes hear from it. Another claim right then would fence it, and the servers
    * could go on like this
    */
  private def claimToFollow(): Option[Long] =
    val latest = archive.latestEpoch
    // A writer also takes claims for its checkpoints, in the epoch that the nodes know
    val epoch =
      if latest == 0 then
        0L
      else
        archive.claimOf(latest).epoch
    // After the claim was read: its writer may have reached the nodes just now
    if watch.silentEpoch.exists(epoch <= _) then
      Some(latest)
    else
      val now = System.nanoTime()
      if !claimedByOther.exists(_._1 == epoch) then
        claimedByOther = Some((epoch, now))
      Option.when(now - claimedByOther.get._2 >= replication.takeover.toNanos)(latest)

  // When the writer last had its lease
  private var heldAt = 0L

  /**
    * Whether the writer has had too few nodes for a while, and one of them follows a later epoch.
    * That one never comes back to it, so only another takeover helps, which this server's own node
    * would keep from happening as long as the writer goes on
    */
  private def isStuck(w: Writer): Boolean =
    val now = System.nanoTime()
    if w.log.isHeld then
      heldAt = now
    w.log.isContested && now - heldAt >= replication.takeover.toNanos

  /** Finds the name of a new writer, for messages */
  private def findWriter(): Unit =
    val epoch = watch.promised
    if lastWriter.forall(_._1 < epoch) && epoch > 0 then
      try
        val claim = archive.claimOf(archive.latestEpoch)
        lastWriter = Some((epoch, claim.writer))
        lastFailure = lastFailure.filter(isRefusal)
      catch
        case NonFatal(e) =>
          debug(s"Could not read the last claim: ${e.getMessage}")

  private def takeOver(after: Long): Unit =
    val log = ReplicatedCommitLog.open(
      nodes,
      archive,
      replication.self,
      checkMillis = takeoverMillis / 5,
      leaseMillis = takeoverMillis,
      after = Some(after)
    )
    val s = OltpStore.openShared(dir, log, store, checkpointRoot, config)
    try
      OltpConnector.checked {
        // First, since the index entries are read from the rows
        StoreSchema.inStore(s).align(s, tables)
        tables.foreach(IndexBuilder(s).align)
      }
      heldAt = System.nanoTime()
      writer = Some(Writer(log, s))
      info(s"This server writes the OLTP store at ${path} from now on, in epoch ${log.epoch}")
    catch
      case e: Throwable =>
        closeStore(s)
        throw e

  private def stepDown(w: Writer): Unit =
    writer = None
    closeStore(w.store)

  private def closeStore(s: OltpStore): Unit =
    try
      s.close()
    catch
      case NonFatal(e) =>
        warn(s"Could not close the OLTP store at ${path}: ${e.getMessage}")
    // Its files must be free before this server opens them again
    while !s.hasStopped do
      Thread.sleep(50)

  /** Whether this server writes the store now */
  def isWriter: Boolean = writer.exists(_.log.isHeld)

  /**
    * A new transaction on the store's last state
    *
    * @throws wvlet.lang.api.WvletLangException
    *   UNEXPECTED_STATE when this server isn't the writer
    */
  def begin(): Transaction =
    val w  = writer.getOrElse(throw notWriter)
    val tx = w.store.begin()
    // After it read the version, so that no later writer had committed by then
    if !w.log.isHeld then
      tx.rollback()
      throw notWriter
    tx

  private def notWriter: Throwable =
    val other   = lastWriter.map(_._2).filter(_ != replication.self)
    val failure = lastFailure.fold("")(e => s" Its last try to take over failed: ${e.getMessage}")
    StatusCode
      .UNEXPECTED_STATE
      .newException(
        other match
          case Some(o) =>
            s"This server doesn't write the OLTP store at ${path}. The last one that did has the " +
              s"log node ${o}: run the query there, or try again once a server took over.${failure}"
          case None =>
            s"No server writes the OLTP store at ${path} yet. One starts about " +
              s"${replication.takeover} after most of the log nodes run: try again.${failure}"
      )

  end notWriter

  private def closeAll(): Unit =
    try
      while opened.nonEmpty do
        val c = opened.pop()
        try
          c.close()
        catch
          case NonFatal(e) =>
            warn(s"Could not close a part of the OLTP store at ${path}: ${e.getMessage}")
    finally lock.release()

  override def close(): Unit =
    synchronized {
      closed = true
      notifyAll()
    }
    thread.join()
    closeAll()

end ReplicatedStore

private[connector] object ReplicatedStore:
  /** The folder of the server's log node in the store's folder */
  val NodeFolder = "log-node"

  private class Entry(val setup: AnyRef, val store: ReplicatedStore):
    var users = 0
    // While the last connector closes it, which may take long
    var closing = false

  private val entries = mutable.HashMap.empty[String, Entry]

  /**
    * The replicated store in the folder `path`, which connectors of this process share. The
    * function it returns gives it back; the last one closes it
    */
  def acquire(path: String, setup: AnyRef)(
      open: => ReplicatedStore
  ): (ReplicatedStore, () => Unit) =
    val key   = Path.of(path).toAbsolutePath.normalize.toString
    val entry = synchronized {
      while entries.get(key).exists(_.closing) do
        wait()
      val e = entries.getOrElseUpdate(key, Entry(setup, open))
      if e.setup != setup then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The OLTP store at ${path} is already open in this process with other settings: use " +
              "the same ones, or close it first"
          )
      e.users += 1
      e
    }
    var released        = false
    def release(): Unit =
      val isLast = synchronized {
        val last = !released && entry.users == 1
        if !released then
          released = true
          entry.users -= 1
        entry.closing = entry.closing || last
        last
      }
      if isLast then
        try entry.store.close()
        finally synchronized {
            entries.remove(key)
            notifyAll()
          }
    (entry.store, () => release())

  end acquire

end ReplicatedStore
