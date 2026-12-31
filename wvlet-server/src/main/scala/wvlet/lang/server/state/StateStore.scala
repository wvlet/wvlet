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
package wvlet.lang.server.state

import wvlet.lang.runner.activity.ItemJournal
import wvlet.lang.runner.activity.JournaledItemStore
import wvlet.lang.server.job.TaskLogArchive
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.exec.Uninterruptible
import wvlet.lang.lstore.LogStorage
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.ObjectCommitLog
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.Transaction
import wvlet.lang.server.job.JobStore
import wvlet.uni.http.RxHttpHandler
import wvlet.uni.log.LogSupport

import java.util.concurrent.CompletableFuture

/**
  * What a server keeps on an object store instead of its disk (`stateStore`), so that a server on
  * another host goes on with it. The layout is in `design/server.md`.
  *
  * The state log holds what must change in one order: grants, API tokens, and the revisions of
  * projects. [[open]] claims it, which takes it over from the server that had it before.
  */
class StateStore(uri: String) extends AutoCloseable with LogSupport:
  import StateStore.*

  private val root = uri.stripSuffix("/")

  private case class Opened(log: ObjectCommitLog, store: OltpStore)

  @volatile
  private var opened = Option.empty[Opened]

  @volatile
  private var grantChanges = 0L

  /** The files of the folder `name` */
  def storage(name: String): LogStorage = LogDatabases.operatorStorage(s"${root}/${name}")

  /** Takes the state over. Nothing can be read before, since another server may still change it */
  def open(): Unit = synchronized {
    if opened.isEmpty then
      val isNew = checkComplete()
      val log   = ObjectCommitLog.open(
        storage(LogFolder),
        LogContent,
        parallel = LogCatalog.parallelRequests
      )
      val store = OltpStore(OltpConfig(), log, LsmStore.inMemory())
      opened = Some(Opened(log, store))
      if isNew then
        info(s"${root} is empty: the server starts with no projects, tokens, or granted privileges")
      else
        info(s"The server's state is in ${root} (log ${log.format.id})")
  }

  /**
    * Whether the folder is new. Without its log, the rest would run without the grants and tokens
    */
  private def checkComplete(): Boolean =
    val log = storage(LogFolder)
    // A first start that crashed may have left the format alone
    def hasLog =
      log.read(LogStorage.logPath(1)).isDefined || log.list("", limit = 2).exists(_ != FormatFile)
    if hasLog then
      false
    else if LogDatabases
        .operatorStorage(root)
        .list("", limit = 2)
        .forall(_ == s"${LogFolder}/${FormatFile}")
    then
      true
    // Another new server may have made the log just now
    else if hasLog then
      false
    else
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(
          s"stateStore ${root} has files, but no log in ${LogFolder}: a part of the server's state " +
            "is lost. Restore the folder from a copy, or name an empty one"
        )

  private def current: Opened = opened.getOrElse(
    throw StatusCode.UNEXPECTED_STATE.newException(s"The state in ${root} isn't open yet")
  )

  def isOpen: Boolean = opened.isDefined

  /** Made with the log, so it names what is kept of it on this host */
  def id: String = current.log.format.id

  /** Changes when a [[write]] changes grants */
  def grantVersion: Long = grantChanges

  def get(key: String): Option[String] = reading(_.get(Bytes(key)).map(_.utf8))

  /** The entries whose keys start with `prefix`, without it, in key order */
  def list(prefix: String): Seq[(String, String)] = reading(
    _.scanPrefix(Bytes(prefix)).map((k, v) => k.utf8.stripPrefix(prefix) -> v.utf8)
  )

  private def reading[A](body: Transaction => A): A =
    val tx = current.store.begin()
    try body(tx)
    finally tx.rollback()

  /**
    * Sets each key to its value, or deletes it, all in one commit. Fails, and changes nothing, once
    * another server took the state over. An interrupt, such as that of a canceled statement, waits
    * for the commit, so that a stored change of the grants always counts
    */
  def write(entries: Seq[(String, Option[String])]): Unit = synchronized {
    Uninterruptible {
      commit(entries)
      if entries.exists(_._1.startsWith(StateStore.GrantPrefix)) then
        grantChanges += 1
    }
  }

  private def commit(entries: Seq[(String, Option[String])]): Unit =
    if entries.nonEmpty then
      val tx = current.store.begin()
      try
        entries.foreach {
          case (k, Some(v)) =>
            tx.put(Bytes(k), Bytes(v))
          case (k, None) =>
            tx.delete(Bytes(k))
        }
        tx.commit()
      finally
        tx.rollback()

  /**
    * The activity items. Unlike [[write]], writes at the same time share a commit, since the items
    * of a fan-out change together; [[JournaledItemStore]] writes one item at a time
    */
  def itemJournal: ItemJournal =
    new ItemJournal:
      override def load(): Seq[(String, String)] = list(ItemPrefix)

      override def write(entries: Seq[(String, Option[String])]): Unit = commit(
        entries.map((k, v) => s"${ItemPrefix}${k}" -> v)
      )

  /** Whether no other server took the state over */
  def isOwned(): Boolean = current.log.isOwned()

  /** What the tasks of this server wrote, in the folder `name` */
  def taskLogs(name: String): TaskLogArchive = TaskLogArchive(storage(name), () => isOwned())

  /**
    * How this server lost the state, if so. Throws when it can't tell.
    *
    * @param canWriteJobs
    *   whether the job log is still this server's
    */
  def lookForLoss(canWriteJobs: () => Boolean): Option[StateLoss] =
    val o = current
    // Looked at before the claim: another server that takes over claims the state first, so what
    // it breaks here is never mistaken for a reason to restart, which would take the state back
    val hasFailed  = o.store.hasFailed
    val losesJobs  = !canWriteJobs()
    val isReplaced = !o.log.isOwned()
    if isReplaced then
      Some(StateStore.TakenOver)
    else if losesJobs then
      Some(StateStore.JobsLost)
    else if hasFailed then
      Some(StateStore.UnknownWrite)
    else
      None

  override def close(): Unit = synchronized {
    opened.foreach(_.store.close())
  }

end StateStore

object StateStore:
  /** The version of the keys and values in the state log. A log of another one is refused */
  val FormatVersion: Int = 1

  /** What `format.json` of the state log names as its content */
  val LogContent: String = s"wvlet-server-state/${FormatVersion}"

  /** The folder of the state log, with the version of the log's layout */
  val LogFolder: String = s"state/v${ObjectCommitLog.LayoutVersion}"

  private val FormatFile = "format.json"

  // The keys of the state log
  private[state] val GrantPrefix    = "grant/"
  private[state] val TokensKey      = "tokens"
  private[state] val RevisionPrefix = "revision/"
  private[state] val ActivePrefix   = "active/"
  private[state] val DatabasePrefix = "database/"
  private[state] val ItemPrefix     = "item/"

  val TakenOver: StateLoss = StateLoss(
    "Another server took over the state of this one. Use that server, or restart this one to take " +
      "the state back",
    needsRestart = false
  )

  val UnknownWrite: StateLoss = StateLoss(
    "The server doesn't know whether its last change was stored, and has to start again to read it",
    needsRestart = true
  )

  /**
    * After an unknown write, or when two servers started at once and the other one was last there
    */
  val JobsLost: StateLoss = StateLoss(
    "The server can't write its job log any more, and has to start again to read it",
    needsRestart = true
  )

  /** The folder of the job log of the state store at `uri`, which has its own format */
  def jobLogOf(uri: String): String = s"${uri.stripSuffix("/")}/jobs"

end StateStore

/** The state store of a server that may have none, and what stops the server when it is lost */
class StateStores(val store: Option[StateStore]) extends AutoCloseable:
  @volatile
  private var ownership = Option.empty[StateOwnership]

  private val broken = CompletableFuture[String]()

  /** Takes the state over */
  def open(): Unit = store.foreach(_.open())

  /** Looks from now on whether the state is still this server's. Fails when it already isn't */
  def watch(jobs: JobStore): Unit = store.foreach { s =>
    val o = StateOwnership(
      () => s.lookForLoss(() => jobs.isOwned()),
      reason => broken.complete(reason)
    )
    ownership = Some(o)
    o.start()
      .foreach { loss =>
        throw StatusCode
          .LOG_FENCED
          .newException(s"Another server started at the same time. ${loss.reason}")
      }
  }

  /** `handler`, which refuses requests once the state is lost */
  def guard(handler: RxHttpHandler): RxHttpHandler = ownership.fold(handler)(_.guard(handler))

  /** Calls `stop`, on a thread of its own, when the server has to start again */
  def onBroken(stop: () => Unit): Unit = broken.thenAcceptAsync(_ => stop())

  /** Why the server has to start again, if so */
  def brokenBecause: Option[String] = Option(broken.getNow(null))

  override def close(): Unit =
    ownership.foreach(_.close())
    store.foreach(_.close())

end StateStores
