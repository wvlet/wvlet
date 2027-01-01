package wvlet.lang.server

import wvlet.lang.engine.exec.EndedUsage
import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.TemplateScope
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryMemory
import wvlet.lang.server.job.TemplateRun
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.compiler.query.QueryMemoryUsage
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.connector.QueryStats
import wvlet.lang.compiler.query.InputMeter
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.compiler.query.ResumedWrite
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * Records what one server query sent to its engines: SQL statements for SQL engines, physical
  * plans and memory contexts of the in-process engine's statements. The runner reports to it from
  * the query's worker thread while monitoring threads read it, so access is synchronized. Bounded:
  * a script running many statements keeps the first [[QueryRecorder.MaxStatements]] SQL statements
  * and plans, and only the memory contexts still holding memory.
  *
  * @param placedBy
  *   what decided where the statements run, for the plans' first line
  * @param durable
  *   called when the script's last query runs as the durable cluster query of the given id, with
  *   the number of rows the script returns (None for all); whether the query was kept for a restart
  * @param durableWrite
  *   the same for a script that only writes, with the id of its write
  * @param resumedWrite
  *   the write that the script started before the server restarted
  * @param secrets
  *   the secrets in the query's text ([[StatementSecrets.valuesIn]])
  * @param parameterValues
  *   the values of the query's parameters, which SQL, a plan, or a message may quote
  * @param templateScope
  *   whose runs of the query are remembered under its template
  * @param runsOf
  *   the past runs of a template
  * @param room
  *   room on the engine of a connector ([[QueryProgressMonitor.roomOn]])
  * @param meter
  *   told of what the query reads while it runs, on the engines that report it
  */
class QueryRecorder(
    placedBy: Option[String] = None,
    durable: (String, Option[Int]) => Boolean = (_, _) => false,
    durableWrite: (String, String) => Boolean = (_, _) => false,
    override val resumedWrite: Option[ResumedWrite] = None,
    secrets: StatementSecrets.Values = StatementSecrets.Values(Nil),
    override val parameterValues: StatementSecrets.Values = StatementSecrets.Values(Nil),
    override val templateScope: Option[TemplateScope] = None,
    runsOf: TemplateRun.Lookup = _ => Nil,
    room: String => Option[AutoCloseable] = _ => Some(() => ()),
    meter: InputMeter = InputMeter.none
) extends QueryProgressMonitor
    with LogSupport:
  // The row limit of the script's last query, once it starts
  private var lastQuery  = Option.empty[Option[Int]]
  private var onlyWrites = false
  private var sqls       = Vector.empty[String]
  private var plans      = Vector.empty[String]
  // Whether the last of them is of the statement that started last
  private var lastIsKept = false
  private var memories   = Vector.empty[QueryMemoryUsage]
  // Where the statement that starts next runs
  private var placement = Option.empty[String]
  // The parts that ran on the cluster; these hold no plans once they end
  private var clusterParts = Vector.empty[() => Option[ClusterQuery]]
  // The largest peak of a statement no longer in `memories`
  private var droppedPeak = 0L

  private var counted = QueryResources(meter)
  // When the query started on its first engine or on the next one, and its runs that ended before
  private var runsSince = System.nanoTime()
  private var earlier   = Vector.empty[QueryUsage]
  // How long those took, waits included, and how many of `clusterParts` are theirs
  private var earlierMillis = 0L
  private var earlierParts  = 0
  // What ran the statements so far, and whether each ran on the cluster alone or in part
  private var engines      = Vector.empty[QueryEngine]
  private var usesCluster  = false
  private var runsHereToo  = false
  private var ranInProcess = false
  // Whether a statement was sent whose usage isn't reported, and whether one before it was
  private var awaitsUsage   = false
  private var hasSilent     = false
  private var reportedUsage = Vector.empty[ResourceUsage]
  // What the statement on a SQL engine read so far
  private var statementInput = 0L

  private var template = Option.empty[(QueryTemplate, PlanFeatures)]
  // Of the query that runs or is explained next
  private var known = Option.empty[(QueryTemplate, PlanFeatures)]
  // Whether the in-process engine plans a query that it hasn't started
  private var isPlanning = false
  // How long its cluster queries waited for a first worker
  private var awaitedMillis = 0L
  // What each planned query is expected to read
  private var inputs = Vector.empty[(Option[Long], Option[Long])]

  override def resources: Option[QueryResources] = synchronized(Some(counted))

  override def roomOn(connector: String): Option[AutoCloseable] = room(connector)

  override def queryMoved(connector: String, reason: String): Unit = synchronized {
    lastIsKept = false
    if plans.size < QueryRecorder.MaxStatements then
      plans :+= shown(s"Runs on ${connector}: ${reason}")
  }

  override def queryRestarts(outcome: QueryOutcome): Unit =
    val exchanged = exchangedBytes
    synchronized {
      val now    = System.nanoTime()
      val millis = (now - runsSince) / 1000000
      earlier :+=
        usageOfRun(
          outcome,
          // Only the last run has the time in the queue, but this one may have waited for a worker
          Option.when(awaitedMillis > 0)(0L),
          Some(millis),
          exchanged
        )
      earlierMillis += millis
      earlierParts = clusterParts.size
      runsSince = now
      startNextRun()
    }

  // The caller holds this lock
  private def startNextRun(): Unit =
    counted = QueryResources(meter)
    engines = Vector.empty
    usesCluster = false
    runsHereToo = false
    ranInProcess = false
    awaitsUsage = false
    hasSilent = false
    reportedUsage = Vector.empty
    isPlanning = false
    awaitedMillis = 0
    inputs = Vector.empty
    placement = None

  /** The runs of the query that ended on another engine before the last one */
  def earlierUsage: Seq[QueryUsage] = synchronized(earlier)

  override def templateFound(t: QueryTemplate, features: PlanFeatures, isRun: Boolean): Unit =
    synchronized {
      known = Some(t -> features)
      if isRun then
        runsSince = System.nanoTime()
        template = known
    }

  override def queryExplained(): Unit = synchronized {
    known = None
  }

  override def history: Option[QueryHistory] = synchronized(known).flatMap { (t, features) =>
    try
      val runs = runsOf.of(t)
      Some(QueryHistory(features, runs.flatMap(_.toPastRun), runs.flatMap(_.engines).toSet))
    catch
      // The query runs without it
      case NonFatal(e) =>
        warn(s"Can't read the past runs of a query: ${e.getMessage}")
        None
  }

  override def engineQueryPlanning(): Unit = synchronized {
    statementEnds = false
    isPlanning = true
  }

  override def workerAwaited(millis: Long): Unit = synchronized {
    awaitedMillis += millis
  }

  override def inputEstimated(bytes: Option[Long], rows: Option[Long]): Unit = synchronized {
    if template.isDefined && inputs.size < QueryRecorder.MaxStatements then
      inputs :+= (bytes, rows)
  }

  // The caller holds this lock
  private def ranOn(e: QueryEngine): Unit =
    if !engines.contains(e) then
      engines :+= e

  // Whether the last statement ended on its SQL engine, so that it can't be stopped any more
  @volatile
  private var statementEnds = false

  /** Whether stopping the query now can't stop a statement, but may lose the result of one */
  def isBetweenStatements: Boolean = statementEnds

  override def statementSent(engine: QueryEngine): Unit =
    // A statement before it may have passed a limit
    meter.check()
    statementEnds = false
    startStatement(engine)

  private def startStatement(engine: QueryEngine): Unit = synchronized {
    hasSilent ||= awaitsUsage
    awaitsUsage = true
    statementInput = 0
    ranOn(engine)
  }

  override def statementEnded(usage: ResourceUsage): Unit =
    statementEnds = true
    statementRead(usage.inputBytes)
    synchronized {
      awaitsUsage = false
      reportedUsage :+= usage
    }

  // Engines report the sum since the statement began
  private def statementRead(sum: Option[Long]): Unit =
    val more = synchronized {
      val before = statementInput
      statementInput = sum.getOrElse(0L).max(before)
      statementInput - before
    }
    if more > 0 then
      meter.read(more)

  override def engineQueryRunsHereToo(): Unit = synchronized {
    runsHereToo = true
  }

  /**
    * What the query used, once it ended. Its engine's numbers are unknown if one of its statements
    * ran where they aren't reported
    */
  def usage(
      outcome: QueryOutcome,
      queuedMillis: Option[Long],
      wallMillis: Option[Long]
  ): QueryUsage =
    val exchanged = exchangedBytes
    synchronized {
      usageOfRun(outcome, queuedMillis, wallMillis.map(w => (w - earlierMillis).max(0)), exchanged)
    }

  end usage

  // What the stages of this run's cluster queries read from each other
  private def exchangedBytes: Option[Long] =
    val bytes = synchronized(clusterParts.drop(earlierParts))
      .flatMap(_.apply())
      .map { q =>
        val read = q.stages.flatMap(_.inputs).toSet
        q.stages.filter(s => read.contains(s.id)).map(_.outputBytes).sum
      }
    Option.when(bytes.nonEmpty)(bytes.sum)

  // The caller holds this lock
  private def usageOfRun(
      outcome: QueryOutcome,
      queuedMillis: Option[Long],
      wallMillis: Option[Long],
      exchangedBytes: Option[Long]
  ): QueryUsage =
    // It failed while this process computed a part of it to plan the rest
    if isPlanning && outcome != QueryOutcome.FINISHED then
      ranOn(QueryEngine.Local)
    val silent = Option.when(hasSilent || awaitsUsage)(ResourceUsage.unknown)
    val parts  = Option.when(ranInProcess)(EndedUsage.of(counted)) ++ reportedUsage ++ silent
    QueryUsage(
      engines,
      outcome,
      queuedMillis.map(_ + awaitedMillis),
      wallMillis.map(w => (w - awaitedMillis).max(0)),
      parts.reduceOption(_ + _).getOrElse(ResourceUsage.unknown),
      exchangedBytes,
      template.map(_._1),
      template.map { (_, f) =>
        // Of several, such as one for a subquery, the largest is the query itself, if all are known
        def largest(ns: Seq[Option[Long]]) =
          if ns.forall(_.isDefined) then
            ns.flatten.maxOption
          else
            None
        f.copy(inputBytes = largest(inputs.map(_._1)), inputRows = largest(inputs.map(_._2)))
      }
    )

  end usageOfRun

  /** Whether the query's text holds secrets, which a message about it may quote in any way */
  def hasSecrets: Boolean = !secrets.isEmpty || !parameterValues.isEmpty || sessionSecrets.nonEmpty

  /** SQL, a plan, or a message of the query, as others see it */
  def shown(text: String): String = shownText(
    (parameterValues :: sessionSecrets).foldLeft(text)((t, values) => values.hide(t))
  )

  // Those that a definition of an earlier query brings into this one
  @volatile
  private var sessionSecrets = List.empty[StatementSecrets.Values]

  override def sessionSecretsFound(found: List[StatementSecrets.Values]): Unit =
    sessionSecrets = found

  /** The text that the user sent, which has no values of parameters, as others see it */
  def shownText(text: String): String = secrets.hide(UrlRedaction.redact(text))

  override def reportProgress(metric: QueryMetric): Unit =
    metric match
      case s: QueryStats =>
        statementEnds = s.state.isTerminal
        statementRead(s.bytesProcessed)
      case _ =>

  override def newQuery(sql: String): Unit = synchronized {
    if sqls.size < QueryRecorder.MaxStatements then
      sqls :+= shown(sql)
  }

  override def engineQueryPlaced(p: String): Unit = synchronized {
    placement = Some(placedBy.fold(p)(why => s"${p}; ${why}"))
  }

  override def engineQueryMoved(p: String): Unit = synchronized {
    ranOn(QueryEngine.Local)
    if lastIsKept then
      plans = plans.init :+ shown(s"Moved to ${p}\n${plans.last}")
  }

  override def lastQueryStarted(rowLimit: Option[Int]): Unit = synchronized {
    lastQuery = Some(rowLimit)
  }

  override def durableQueryStarted(id: String): Boolean = synchronized(lastQuery).exists(
    durable(id, _)
  )

  override def onlyWriteStarted(): Unit = synchronized {
    onlyWrites = true
  }

  override def durableWriteStarted(id: String, writeId: String): Boolean =
    synchronized(onlyWrites) && durableWrite(id, writeId)

  override def clusterQueryPlanned(progress: () => Option[ClusterQuery]): Unit = synchronized {
    usesCluster = true
    if clusterParts.size < QueryRecorder.MaxStatements then
      clusterParts :+= progress
  }

  /** What ran on the cluster, as it is now */
  def clusterQueries: Seq[ClusterQuery] =
    // Read outside this lock: each takes the coordinator's
    synchronized(clusterParts).flatMap(_.apply())

  override def engineQueryStarted(plan: => String, memory: QueryMemoryUsage): Unit =
    val text =
      if plansFull then
        None
      else
        Some(plan)
    synchronized {
      ranInProcess = true
      isPlanning = false
      if usesCluster then
        ranOn(QueryEngine.Cluster)
      if runsHereToo || !usesCluster then
        ranOn(QueryEngine.Local)
      usesCluster = false
      runsHereToo = false
      lastIsKept = text.isDefined && plans.size < QueryRecorder.MaxStatements
      text.foreach(t =>
        if plans.size < QueryRecorder.MaxStatements then
          plans :+= shown(placement.fold(t)(p => s"Runs on ${p}\n\n${t}"))
      )
      placement = None
      if memory.isTracking then
        // A query's statements run one after another, so earlier contexts holding nothing have
        // finished: fold them into the dropped peak and keep only those still holding memory
        // (statements an engine runs inside another one)
        val (done, open) = memories.partition(_.reservedBytes == 0L)
        droppedPeak = (droppedPeak +: done.map(_.peakBytes)).max
        memories = open :+ memory
    }

  private def plansFull: Boolean = synchronized(plans.size >= QueryRecorder.MaxStatements)

  def sql: Seq[String] = synchronized(sqls)

  def enginePlans: Seq[String] = synchronized(plans)

  /** Bytes held now, and the largest peak of one statement */
  def memory: QueryMemory = synchronized {
    if memories.isEmpty && droppedPeak == 0L then
      QueryMemory()
    else
      QueryMemory(
        tracked = true,
        reservedBytes = memories.map(_.reservedBytes).sum,
        peakBytes = (droppedPeak +: memories.map(_.peakBytes)).max
      )
  }

end QueryRecorder

object QueryRecorder:
  /** How a query of `status` ended, with the code and message of its error */
  def outcomeOf(status: QueryStatus, code: StatusCode, message: Option[String]): QueryOutcome =
    status match
      case QueryStatus.FINISHED =>
        QueryOutcome.FINISHED
      case QueryStatus.CANCELED =>
        QueryOutcome.CANCELED
      case _ =>
        code match
          case StatusCode.OPERATION_TIMED_OUT =>
            QueryOutcome.TIMED_OUT
          case StatusCode.QUERY_CANCELLED =>
            QueryOutcome.CANCELED
          case _ if QueryOutcome.isOutOfMemory(code, message) =>
            QueryOutcome.OUT_OF_MEMORY
          case _ =>
            QueryOutcome.FAILED

  /** SQL statements and engine plans a recorder keeps */
  val MaxStatements: Int = 100
