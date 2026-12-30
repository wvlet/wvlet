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

import wvlet.lang.api.v1.access.AccessApi.AuditEvent
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.lstore.LogStorage
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import scala.collection.mutable
import scala.util.control.NonFatal

/** Keeps audit events for the next server */
trait AuditSink extends AutoCloseable:
  /** The newest `limit` events, oldest first. New ones are kept from now on */
  def start(limit: Int): Seq[AuditEvent]

  /** Keeps an event, before this returns when `isUrgent` and it is possible. Never fails */
  def add(event: AuditEvent, isUrgent: Boolean): Unit

/**
  * Audit events on the object store: each write is a new object `<day>/<millis>-<id>.jsonl` with
  * one event per line, so a server that lost its state can still add what it did, and replaces
  * nothing. Days are in UTC. Old days are the operator's to delete
  */
class AuditArchive(
    storage: LogStorage,
    flushMillis: Long = AuditArchive.FlushMillis,
    maxWaiting: Int = AuditArchive.MaxWaiting,
    now: () => Instant = () => Instant.now()
) extends AuditSink
    with LogSupport:
  import AuditArchive.*

  private val waiting = mutable.ArrayDeque.empty[AuditEvent]
  private var dropped = 0L

  // Held during a write, so that events are written in their order
  private val writing = Object()

  // A write whose answer was lost is sent again as it was, and can't be there twice
  private var unanswered = Option.empty[(String, Array[Byte], Int)]

  @volatile
  private var closed = false

  private val writer = Thread
    .ofVirtual()
    .name("wvlet-audit-archive")
    .unstarted { () =>
      try
        while !closed do
          Thread.sleep(flushMillis)
          flush()
      catch
        case _: InterruptedException =>
    }

  /** The newest `limit` events, oldest first, and then writes new ones every `flushMillis` */
  override def start(limit: Int): Seq[AuditEvent] =
    val found = newest(limit)
    writer.start()
    found

  private def newest(limit: Int): Seq[AuditEvent] =
    val today = dayOf(now())
    // An object has one event at least
    var paths = Vector.empty[String]
    val days  = (0 until MaxDays).map(n => today.minusDays(n)).grouped(ListBatch)
    while days.hasNext && paths.size < limit do
      val batch = days.next().reverse
      val found =
        LogCatalog.parallelRequests(batch.size)(i =>
          storage.list(s"${batch(i)}/", limit = Int.MaxValue)
        )
      paths = found.flatten.toVector ++ paths
    var events = Vector.empty[AuditEvent]
    val reads  = paths.reverseIterator.grouped(ReadBatch)
    while reads.hasNext && events.size < limit do
      val batch = reads.next().reverse.toIndexedSeq
      val read  = LogCatalog.parallelRequests(batch.size)(i => decode(batch(i)))
      events = read.flatten.toVector ++ events
    events.takeRight(limit)

  private def decode(path: String): Seq[AuditEvent] =
    val text = storage.read(path).fold("")(String(_, UTF_8))
    text.linesIterator.filter(_.nonEmpty).map(weaver.fromJson(_)).toSeq

  /**
    * Adds an event, to be written soon, or before this returns when `isUrgent`. It never fails: an
    * event that can't be written now is tried again
    */
  override def add(event: AuditEvent, isUrgent: Boolean): Unit =
    waiting.synchronized {
      if waiting.size >= maxWaiting then
        waiting.removeHead()
        dropped += 1
      waiting.append(event)
    }
    if isUrgent then
      flush()

  /** Writes the events that wait */
  def flush(): Unit = writing.synchronized {
    try
      unanswered.foreach(send)
      var batch = next()
      while batch.nonEmpty do
        val at    = now()
        val lines = batch.map(weaver.toJson(_)).mkString("", "\n", "\n")
        send(
          (
            f"${dayOf(at)}/${at.toEpochMilli}%013d-${ULID.newULIDString}.jsonl",
            lines.getBytes(UTF_8),
            batch.size
          )
        )
        batch = next()
    catch
      case NonFatal(e) =>
        warn(s"Can't write audit events to the object store yet: ${e.getMessage}")
  }

  private def send(w: (String, Array[Byte], Int)): Unit =
    unanswered = Some(w)
    storage.putOwnIfAbsent(w._1, w._2)
    unanswered = None
    debug(s"Wrote ${w._3} audit events to ${w._1}")

  private def next(): Seq[AuditEvent] = waiting.synchronized {
    if dropped > 0 then
      warn(s"Dropped ${dropped} audit events that could not be written for too long")
      dropped = 0
    val batch = waiting.take(WriteBatch).toSeq
    waiting.dropInPlace(batch.size)
    batch
  }

  override def close(): Unit =
    closed = true
    writer.interrupt()
    flush()

end AuditArchive

object AuditArchive:
  /** The folder in the state store */
  val Folder: String = "audit"

  val FlushMillis: Long       = 5_000L
  private val MaxWaiting: Int = 100_000
  private val WriteBatch      = 10_000
  private val ReadBatch       = 64
  private val ListBatch       = 15
  // How far back a start looks for events
  private val MaxDays = 90
  private val weaver  = Weaver.of[AuditEvent]

  private def dayOf(at: Instant): LocalDate = at.atOffset(ZoneOffset.UTC).toLocalDate

end AuditArchive
