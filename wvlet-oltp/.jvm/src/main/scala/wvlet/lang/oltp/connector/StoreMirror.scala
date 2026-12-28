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
import wvlet.lang.api.UrlRedaction
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.MirrorSnapshot
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.mirror.MirrorConfig
import wvlet.lang.oltp.mirror.MirrorReader
import wvlet.lang.oltp.mirror.MirrorSubscriber
import wvlet.lang.oltp.mirror.MirrorTable
import wvlet.lang.oltp.table.OltpTable
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogSupport

import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.util.control.NonFatal

/**
  * Where the tables of a store are mirrored
  *
  * @param database
  *   the L-Store database: a folder, or an object store URL
  * @param source
  *   the store's name in that database, which no other store mirrored there may have
  * @param interval
  *   how long to wait between cuts
  * @param s3
  *   how to reach a database on S3
  */
private[connector] case class MirrorSetup(
    database: String,
    source: String,
    interval: FiniteDuration = MirrorSetup.DefaultInterval,
    s3: S3Settings = S3Settings.default
):
  def withDatabase(d: String): MirrorSetup         = copy(database = d)
  def withSource(s: String): MirrorSetup           = copy(source = s)
  def withInterval(i: FiniteDuration): MirrorSetup = copy(interval = i)
  def withS3(s: S3Settings): MirrorSetup           = copy(s3 = s)

  /** The database without the secrets its URL may hold, for messages */
  def shownDatabase: String = UrlRedaction.redact(database)

private[connector] object MirrorSetup:
  val DefaultInterval: FiniteDuration = 5.seconds

/**
  * How a store's mirror is doing
  *
  * @param version
  *   the store's version that the mirror holds, None until this process has read it
  * @param storeVersion
  *   the store's latest version
  * @param upToDateAt
  *   when the mirror last had every commit of the store
  * @param lastError
  *   why the last cut failed, None when it didn't
  */
private[connector] case class MirrorStatus(
    database: String,
    version: Option[Long],
    storeVersion: Long,
    upToDateAt: Option[Instant],
    lastError: Option[String]
):
  /** The commits that the mirror doesn't have yet, if its version is known */
  def behind: Option[Long] = version.map(storeVersion - _)

  def toJson: JSONObject =
    def orNull[A](v: Option[A])(f: A => JSONValue): JSONValue = v.map(f).getOrElse(JSONNull())
    JSONObject(
      Seq(
        "database"      -> JSONString(database),
        "version"       -> orNull(version)(JSONLong(_)),
        "store_version" -> JSONLong(storeVersion),
        "behind"        -> orNull(behind)(JSONLong(_)),
        "up_to_date_at" -> orNull(upToDateAt)(t => JSONString(t.toString)),
        "last_error"    -> orNull(lastError)(JSONString(_))
      )
    )

/**
  * The one mirror of an open store: cuts the store's changes into its L-Store database on a thread
  * of its own, so that commits never wait for it. A cut that fails is tried again after the
  * interval, with a warning while the store's log keeps growing for it.
  *
  * @param store
  *   the open store, which changes when a failed one is reopened
  */
private[connector] class StoreMirror(
    val setup: MirrorSetup,
    tables: Seq[OltpTable],
    store: () => OltpStore
) extends AutoCloseable
    with LogSupport:
  import StoreMirror.*

  private val config = MirrorConfig(setup.source, tables.map(MirrorTable.of)).withReplaceExisting(
    false
  )

  private val timer = Executors.newSingleThreadScheduledExecutor { r =>
    val t = Thread(r, s"oltp-mirror-${setup.source}")
    t.setDaemon(true)
    t
  }

  // Cuts, rebuilds, and close take turns by this lock
  private val cutLock                     = Object()
  private var followed: Option[OltpStore] = None
  private var subscriber                  = Option.empty[MirrorSubscriber]
  private var closed                      = false
  private var warned                      = Option.empty[(String, Long)]
  private var nextExpiry                  = System.nanoTime() + ExpiryInterval.toNanos

  // Reads the mirror of the store it is paired with, without waiting for a cut
  @volatile
  private var reader = Option.empty[(OltpStore, MirrorReader)]

  @volatile
  private var version = Option.empty[Long]

  @volatile
  private var upToDateAt = Option.empty[Instant]

  @volatile
  private var lastError = Option.empty[String]

  def status: MirrorStatus = MirrorStatus(
    setup.shownDatabase,
    version,
    store().currentVersion,
    upToDateAt,
    lastError
  )

  /** The mirror as it is now, for reads; None before this process has opened it */
  def open(): Option[MirrorSnapshot] = reader.filter(_._1 eq store()).flatMap(_._2.open())

  /** Starts the cuts, the first one at once */
  def start(): Unit = timer.scheduleWithFixedDelay(
    () => cutOrWarn(),
    0,
    setup.interval.toMillis,
    TimeUnit.MILLISECONDS
  )

  /** Cuts every commit so far into the mirror */
  def cut(): Unit = cutLock.synchronized {
    // Read before the cut, which may miss the commits during it
    val now = Instant.now()
    val s   = store()
    val sub = subscriberOf(s)
    // Not up to the cut below: a statement may have opened the mirror before it
    version.foreach(v => reader.foreach(_._2.release(v)))
    // An unchanged store needs no look at the database, which may be on an object store
    if version.isEmpty || lastError.isDefined || !version.contains(s.currentVersion) then
      val to = s.currentVersion
      sub.cutAt(to)
      version = Some(to)
    upToDateAt = Some(now)
    lastError = None
    if System.nanoTime() - nextExpiry >= 0 then
      nextExpiry = System.nanoTime() + ExpiryInterval.toNanos
      sub.expire()
  }

  /**
    * Replaces the mirrored tables by new ones with the store's rows, for a mirror that can't follow
    * its store any more; returns the version they hold
    */
  def rebuild(): Long = cutLock.synchronized {
    if closed then
      throw StatusCode.UNEXPECTED_STATE.newException("The connector is closed")
    val now = Instant.now()
    val v   = subscriberOf(store()).rebuild()
    version = Some(v)
    upToDateAt = Some(now)
    lastError = None
    v
  }

  // The subscriber of the store that is open now. A failed store has been closed by then, and the
  // one opened after it has the same history and pins
  private def subscriberOf(s: OltpStore): MirrorSubscriber = subscriber
    .filter(_ => followed.exists(_ eq s))
    .getOrElse {
      subscriber.foreach(_.close())
      subscriber = None
      version = None
      reader = None
      val warehouse =
        new LogWarehouse(setup.database, LogWarehouse.openOrCreate(setup.database, s3 = setup.s3))
      val sub = MirrorSubscriber(s, warehouse, config)
      reader = Some((s, MirrorReader(s, warehouse.sibling(), config)))
      subscriber = Some(sub)
      followed = Some(s)
      sub
    }

  private def cutOrWarn(): Unit = cutLock.synchronized {
    if !closed then
      try
        cut()
        warned = None
      catch
        // Also an error such as a lack of memory: thrown here, it would end the timer without a word
        case e: Throwable =>
          val why = reasonOf(e)
          lastError = Some(why)
          // The same reason again only from time to time
          val now = System.nanoTime()
          if !warned.exists((w, at) => w == why && now - at < WarnInterval.toNanos) then
            warned = Some((why, now))
            val s = status
            warn(
              s"Could not mirror the OLTP store '${setup.source}' into ${setup
                  .shownDatabase}, which is " +
                s"${s.behind.fold("an unknown number of")(_.toString)} commits behind. The " +
                s"store's log keeps growing until it catches up: ${why}"
            )
  }

  private def reasonOf(e: Throwable): String =
    val mismatched =
      try
        subscriber.exists(_.mismatch.isDefined)
      catch
        case NonFatal(_) =>
          false
    val message = UrlRedaction.redact(Option(e.getMessage).getOrElse(e.toString))
    if mismatched then
      s"${message} To rebuild it, run call <connector>.${RebuildTool}()"
    else
      message

  /** Cuts what is left, and stops */
  override def close(): Unit =
    timer.shutdown()
    cutLock.synchronized {
      if !closed then
        cutOrWarn()
        closed = true
        reader = None
        subscriber.foreach(_.close())
        subscriber = None
    }

end StoreMirror

private[connector] object StoreMirror:
  val StatusTool: String  = "mirror_status"
  val RebuildTool: String = "rebuild_mirror"

  private val WarnInterval   = 10.minutes
  private val ExpiryInterval = 1.hour

  /**
    * Drops the pins of the mirrors that `store` no longer has, such as when the setting is gone, or
    * the log would keep every later commit for them. A mirror that comes back seeds its tables
    * again
    */
  def dropOldPins(store: OltpStore, setup: Option[MirrorSetup]): Seq[String] =
    val old =
      store
        .pinned
        .keys
        .filter(p =>
          p.startsWith(MirrorSubscriber.PinPrefix) &&
            !setup.exists(s => p == MirrorSubscriber.pinOf(s.source))
        )
        .toSeq
        .sorted
    old.foreach(store.dropPin)
    old

end StoreMirror
