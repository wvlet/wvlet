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
package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.compiler.query.InputMeter
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import java.io.File
import java.nio.charset.CodingErrorAction
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import scala.io.Codec
import scala.io.Source
import scala.util.control.NonFatal

/** Whose usage is added up. An org's name has no case, as [[Principal]] compares it */
case class UsageOwner(org: Option[String], user: String)

object UsageOwner:
  def of(user: String, org: Option[String]): UsageOwner = UsageOwner(org.map(_.toLowerCase), user)

/**
  * A sum over queries, of which some may not know their part.
  *
  * @param known
  *   the sum of those that do; None if there are none
  * @param unknown
  *   how many don't
  */
case class PartialSum(known: Option[Long] = None, unknown: Long = 0):
  def +(n: Option[Long]): PartialSum =
    n match
      case Some(x) =>
        copy(known = Some(known.getOrElse(0L) + x))
      case None =>
        copy(unknown = unknown + 1)

/** What the queries of one user used that ended on one day */
case class UsageTotal(
    queries: Long = 0,
    inputBytes: PartialSum = PartialSum(),
    cpuNanos: PartialSum = PartialSum()
):
  def +(e: QueryEvent): UsageTotal =
    val runs = (e.earlierUsage ++ e.usage).filter(_.engines.nonEmpty)
    if runs.isEmpty then
      // It ran on no engine, so it has nothing to report
      copy(queries = queries + 1)
    else
      val used = runs.map(_.resources).reduce(_ + _)
      UsageTotal(queries + 1, inputBytes + used.inputBytes, cpuNanos + used.cpuNanos)

/**
  * Adds up what users read, from the events of queries that ended, and stops queries at the limits
  * of the input of one query and of an org's day (UTC). A user without an org counts alone.
  *
  * It needs every event, also those that the event log leaves out.
  *
  * @param logFile
  *   the query event log of a day, which has what ended before the server started
  */
class UsageTracker(
    val maxQueryInput: Option[Long] = None,
    val maxOrgInputPerDay: Option[Long] = None,
    logFile: LocalDate => Option[File] = _ => None,
    now: () => Instant = () => Instant.now()
) extends QueryEventListener
    with LogSupport:
  import UsageTracker.*

  private type Day = Map[UsageOwner, UsageTotal]

  private val firstDay = today
  // Guarded by this. Has the days since the start, and older ones once they were asked for
  private var days    = Map[LocalDate, Day](firstDay -> readDay(firstDay))
  private val loading = Object()

  // What each org, or user without one, read on `readOn`, by queries that run too
  private var readOn = firstDay
  private var reads  =
    days(firstDay)
      .toSeq
      .groupMapReduce((o, _) => limited(o))((_, t) => t.inputBytes.known.getOrElse(0L))(_ + _)

  private def today: LocalDate = LocalDate.ofInstant(now(), ZoneOffset.UTC)

  // Members of an org share a limit
  private def limited(o: UsageOwner): UsageOwner =
    if o.org.isDefined then
      o.copy(user = "")
    else
      o

  override def onEvent(e: QueryEvent): Unit =
    if e.eventType == QueryEventType.COMPLETED then
      synchronized {
        days = days.updated(today, added(days.getOrElse(today, Map.empty), e))
      }

  /** What each user used on each day that has any usage, for days from `from` to `to` */
  def usage(from: LocalDate, to: LocalDate): Seq[(LocalDate, UsageOwner, UsageTotal)] =
    val asked = Iterator.iterate(from)(_.plusDays(1)).takeWhile(!_.isAfter(to)).toSeq
    for
      day    <- asked
      (o, t) <- dayOf(day).toSeq.sortBy((o, _) => (o.org.getOrElse(""), o.user))
    yield (day, o, t)

  private def dayOf(day: LocalDate): Day =
    synchronized(days.get(day)) match
      case Some(d) =>
        d
      case None if day.isBefore(firstDay) && logFile(day).exists(_.isFile) =>
        // Not under the lock that running queries take. One day at a time, however many ask
        loading.synchronized {
          synchronized(days.get(day)).getOrElse {
            val d = readDay(day)
            synchronized {
              // The oldest go first, and are read again when asked for
              val old = days.keys.filter(_.isBefore(firstDay)).toSeq.sorted
              days = days -- old.take(old.size - MaxOldDays + 1) + (day -> d)
            }
            d
          }
        }
      case _ =>
        Map.empty

  private def added(day: Day, e: QueryEvent): Day =
    val owner = UsageOwner.of(e.user.getOrElse(""), e.org)
    day.updated(owner, day.getOrElse(owner, UsageTotal()) + e)

  private def readDay(day: LocalDate): Day =
    logFile(day)
      .filter(_.isFile)
      .fold(Map.empty) { f =>
        val weaver  = Weaver.of[QueryEvent]
        var d: Day  = Map.empty
        var skipped = 0
        val source  =
          Source.fromFile(f)(using Codec.UTF8.onMalformedInput(CodingErrorAction.REPLACE))
        try source
            .getLines()
            // Most lines are of other events, and hold the text of a query
            .filter(_.contains(QueryEventType.COMPLETED.toString))
            .foreach { line =>
              try
                val e = weaver.fromJson(line)
                if e.eventType == QueryEventType.COMPLETED then
                  d = added(d, e)
              catch
                // Such as a line that a crash cut short
                case NonFatal(_) =>
                  skipped += 1
            }
        finally source.close()
        if skipped > 0 then
          warn(s"Left out ${skipped} unreadable events of ${f} from the usage")
        d
      }

  /** Fails if the user's org has read all that it may today */
  def checkOrg(principal: Principal): Unit = maxOrgInputPerDay.foreach { limit =>
    val o = limited(UsageOwner.of(principal.user, principal.org))
    if addRead(o, 0) >= limit then
      throw overDay(o, limit)
  }

  /** What the org read today, with `bytes` more */
  private def addRead(o: UsageOwner, bytes: Long): Long = synchronized {
    if readOn != today then
      readOn = today
      reads = Map.empty
    val sum = reads.getOrElse(o, 0L) + bytes
    if bytes > 0 then
      reads = reads.updated(o, sum)
    sum
  }

  private def overDay(o: UsageOwner, limit: Long): WvletLangException =
    val who = o.org.fold("You have")(org => s"Org '${org}' has")
    StatusCode
      .RESOURCE_EXHAUSTED
      .newException(
        s"${who} reached the limit of ${sizeOf(limit)} of input per day " +
          s"(${QueryOutcome.MaxOrgInputPerDay} of the server). The next day starts at 00:00 UTC"
      )

  /**
    * Counts the input of one query
    *
    * @param onLimit
    *   called once, when the query passes a limit, from any thread that works for it
    */
  def meter(principal: Principal)(onLimit: WvletLangException => Unit): Meter = Meter(
    limited(UsageOwner.of(principal.user, principal.org)),
    onLimit
  )

  final class Meter private[UsageTracker] (owner: UsageOwner, onLimit: WvletLangException => Unit)
      extends InputMeter:
    private val sum     = AtomicLong()
    private val reached = AtomicReference(Option.empty[WvletLangException])

    /** The limit that the query passed */
    def limit: Option[WvletLangException] = reached.get()

    override def read(bytes: Long): Unit =
      if bytes > 0 then
        val ofQuery = sum.addAndGet(bytes)
        val ofOrg   = maxOrgInputPerDay.filter(max => addRead(owner, bytes) > max)
        maxQueryInput
          .filter(ofQuery > _)
          .map(overQuery)
          .orElse(ofOrg.map(overDay(owner, _)))
          .foreach { e =>
            if reached.compareAndSet(None, Some(e)) then
              onLimit(e)
          }

    private def overQuery(limit: Long): WvletLangException = StatusCode
      .RESOURCE_EXHAUSTED
      .newException(
        s"Query exceeded the limit of ${sizeOf(limit)} of input " +
          s"(${QueryOutcome.MaxQueryInput} of the server). Read fewer rows or columns"
      )

    override def check(): Unit = limit.foreach(e => throw e)

  end Meter

end UsageTracker

object UsageTracker:
  /** Days before the server's start that stay in memory */
  private val MaxOldDays = 400

  private def sizeOf(bytes: Long): String = Seq("TB" -> 40, "GB" -> 30, "MB" -> 20, "KB" -> 10)
    .collectFirst {
      case (unit, shift) if bytes >= (1L << shift) =>
        val n = BigDecimal(bytes) / BigDecimal(1L << shift)
        s"${n
            .setScale(1, BigDecimal.RoundingMode.HALF_UP)
            .bigDecimal
            .stripTrailingZeros
            .toPlainString}${unit}"
    }
    .getOrElse(s"${bytes} bytes")

end UsageTracker
