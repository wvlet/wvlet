package wvlet.lang.server

import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import java.io.BufferedWriter
import java.io.File
import java.io.FileOutputStream
import java.io.OutputStreamWriter
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.concurrent.ConcurrentHashMap
import scala.util.control.NonFatal

/** The lifecycle point a [[QueryEvent]] reports */
enum QueryEventType:
  case CREATED
  case STARTED

  /** A query that ran when the server stopped goes on after its restart */
  case RESUMED

  case COMPLETED

/**
  * A query lifecycle event. Every query gets one CREATED and one COMPLETED event; STARTED is
  * skipped for a query cancelled while queued. A query that goes on after a server restart gets a
  * RESUMED event each time.
  *
  * @param user
  *   The user the query ran as
  * @param org
  *   The org of that user
  * @param query
  *   The query text, on CREATED only
  * @param queuedMillis
  *   Time from creation to start (or to cancellation of a queued query)
  * @param runMillis
  *   Time from start to completion
  * @param resultRows
  *   Rows of the final tabular result, on a FINISHED query that returns one
  * @param hasMoreRows
  *   The query stopped early: its result has more than `resultRows` rows
  * @param native
  *   The query came over the native protocol (`POST /v1/statement`)
  * @param admin
  *   The user is a server admin principal
  * @param queue
  *   The queue the query was submitted to
  * @param target
  *   Where its queue sends it ([[wvlet.lang.api.v1.job.JobInfo.target]]); None for this server
  * @param language
  *   The language of a query that `query` holds in full, set only on CREATED: the whole text ran,
  *   and no credentials were redacted
  * @param debugRun
  *   Whether the query's `test` expressions are evaluated
  * @param clusterQueries
  *   What ran on the server's cluster and how it ended, on COMPLETED only
  * @param usage
  *   The engines, time, and resources of the query, on COMPLETED only
  * @param earlierUsage
  *   The same for its runs that ended on another engine before, on COMPLETED only
  */
case class QueryEvent(
    eventType: QueryEventType,
    queryId: String,
    requestId: String,
    sessionId: Option[String],
    profile: Option[String],
    status: QueryStatus,
    statusCode: StatusCode,
    createdAt: Instant,
    startedAt: Option[Instant] = None,
    completedAt: Option[Instant] = None,
    queuedMillis: Option[Long] = None,
    runMillis: Option[Long] = None,
    resultRows: Option[Int] = None,
    hasMoreRows: Boolean = false,
    errorMessage: Option[String] = None,
    query: Option[String] = None,
    user: Option[String] = None,
    org: Option[String] = None,
    native: Boolean = false,
    admin: Boolean = false,
    queue: Option[String] = None,
    target: Option[String] = None,
    language: Option[String] = None,
    debugRun: Boolean = true,
    clusterQueries: Seq[ClusterQuery] = Nil,
    usage: Option[QueryUsage] = None,
    earlierUsage: Seq[QueryUsage] = Nil
)

/**
  * Receives query lifecycle events from [[QueryService]]. Calls come from request and worker
  * threads, so implementations must be thread-safe. A listener failure is logged and never fails
  * the query.
  */
trait QueryEventListener extends AutoCloseable:
  def onEvent(event: QueryEvent): Unit
  override def close(): Unit = ()

object QueryEvent:
  /** Notable tasks kept per cluster stage in the event log and the job history */
  val MaxNotableTasks: Int = 5

object QueryEventListener:
  /** Drops every event */
  val noOp: QueryEventListener = (_: QueryEvent) => ()

  /**
    * Sends each event to every listener in order. One listener's failure is logged and doesn't keep
    * the event from the others
    */
  def all(listeners: QueryEventListener*): QueryEventListener =
    new QueryEventListener with LogSupport:
      override def onEvent(event: QueryEvent): Unit = listeners.foreach { l =>
        try
          l.onEvent(event)
        catch
          case NonFatal(e) =>
            warn(s"Query event listener failed on ${event.eventType}: ${e.getMessage}")
      }

      override def close(): Unit = listeners.foreach { l =>
        try
          l.close()
        catch
          case NonFatal(e) =>
            warn(s"Query event listener failed to close: ${e.getMessage}")
      }

/**
  * Passes on the events of `users` only for queries that failed or were cancelled, once they ended.
  * What these users ran successfully, or were running when the server stopped, leaves no event. A
  * query that goes on after a restart was recorded before it, and so is its end
  */
class UnrecordedUsers(users: Set[String], next: QueryEventListener) extends QueryEventListener:
  private val held    = ConcurrentHashMap[String, Seq[QueryEvent]]()
  private val resumed = ConcurrentHashMap.newKeySet[String]()

  override def onEvent(event: QueryEvent): Unit =
    if !event.user.exists(users.contains) then
      next.onEvent(event)
    else if event.eventType == QueryEventType.RESUMED then
      resumed.add(event.queryId)
      next.onEvent(event)
    else if resumed.contains(event.queryId) then
      if event.eventType == QueryEventType.COMPLETED then
        resumed.remove(event.queryId)
      next.onEvent(event)
    else if event.eventType != QueryEventType.COMPLETED then
      held.merge(event.queryId, Seq(event), _ ++ _)
    else
      val before = Option(held.remove(event.queryId)).getOrElse(Nil)
      if event.status != QueryStatus.FINISHED then
        (before :+ event).foreach(next.onEvent)

  override def close(): Unit = next.close()

end UnrecordedUsers

/**
  * Appends each event as one JSON line to `<folder>/query-events-yyyy-MM-dd.jsonl`, starting a new
  * file per UTC day.
  */
class JsonLinesQueryEventLogger(folder: String) extends QueryEventListener with LogSupport:
  private val weaver = Weaver.of[QueryEvent]
  private val out    = DailyJsonLines(folder, "query-events")

  /** The file the events of `at`'s day go to */
  def fileOf(at: Instant): File = out.fileOf(at)

  override def onEvent(event: QueryEvent): Unit =
    debug(
      s"Query ${event.queryId} ${event.eventType}: ${event.status}" +
        event.errorMessage.map(m => s" (${m})").getOrElse("")
    )
    out.append(weaver.toJson(event))

  override def close(): Unit = out.close()

end JsonLinesQueryEventLogger

/**
  * Appends lines to `<folder>/<prefix>-yyyy-MM-dd.jsonl`, starting a new file per UTC day. Lines
  * appended after [[close]] are dropped, so events still arriving at shutdown don't reopen a file.
  */
class DailyJsonLines(folder: String, prefix: String, clock: () => Instant = () => Instant.now())
    extends AutoCloseable
    with LogSupport:
  private val dayFmt  = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC)
  private var day     = ""
  private var current = Option.empty[BufferedWriter]
  private var closed  = false

  /** The file the lines of `at`'s day go to */
  def fileOf(at: Instant): File = File(folder, s"${prefix}-${dayFmt.format(at)}.jsonl")

  def append(line: String): Unit = synchronized {
    if !closed then
      val w = writerFor(clock())
      w.write(line)
      w.newLine()
      w.flush()
  }

  private def writerFor(now: Instant): BufferedWriter =
    val today = dayFmt.format(now)
    current match
      case Some(w) if today == day =>
        w
      case _ =>
        current.foreach(closeQuietly)
        val f = fileOf(now)
        f.getParentFile.mkdirs()
        val w = BufferedWriter(
          OutputStreamWriter(FileOutputStream(f, true), StandardCharsets.UTF_8)
        )
        day = today
        current = Some(w)
        w

  private def closeQuietly(w: BufferedWriter): Unit =
    try
      w.close()
    catch
      case NonFatal(e) =>
        warn(s"Failed to close ${prefix} log: ${e.getMessage}")

  override def close(): Unit = synchronized {
    closed = true
    current.foreach(closeQuietly)
    current = None
  }

end DailyJsonLines
