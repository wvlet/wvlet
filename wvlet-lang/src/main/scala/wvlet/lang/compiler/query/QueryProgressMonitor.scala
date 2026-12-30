package wvlet.lang.compiler.query

import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.v1.query.TemplateScope

import wvlet.lang.api.StatementSecrets
import wvlet.lang.compiler.CompilationUnit

/**
  * Receives progress of one query from the compiler, the connectors, and the in-process engine. The
  * default methods ignore everything, so a monitor overrides only what it records.
  */
trait QueryProgressMonitor extends AutoCloseable:
  def startCompile(unit: CompilationUnit): Unit = {}

  /** The values that the parameters of the query were replaced by, to hide them in messages */
  def parameterValues: StatementSecrets.Values = StatementSecrets.Values(Nil)

  /** The secrets of the session's texts, which the query may read through a kept definition */
  def sessionSecretsFound(secrets: List[StatementSecrets.Values]): Unit = {}

  /** A SQL statement sent to a SQL engine (DuckDB, Trino, ...) */
  def newQuery(sql: String): Unit = {}

  def reportProgress(metric: QueryMetric): Unit

  /**
    * How often the in-process engine reports the progress of a query ([[reportProgress]]), from the
    * threads running it; None for never
    */
  def engineProgressMillis: Option[Long] = None

  /**
    * The in-process engine planned a statement: `plan` is its physical plan text, evaluated only
    * when a monitor reads it, and `memory` the statement's memory context, readable while and after
    * it runs
    */
  def engineQueryStarted(plan: => String, memory: QueryMemoryUsage): Unit = {}

  /**
    * The in-process engine chose where the statement it reports next ([[engineQueryStarted]]) runs:
    * on this process or a cluster, with the reason. Not called without a cluster
    */
  def engineQueryPlaced(placement: String): Unit = {}

  /**
    * The statement reported last ([[engineQueryStarted]]), or the part of it that ran on a cluster,
    * now runs at `placement`, with the reason
    */
  def engineQueryMoved(placement: String): Unit = {}

  /**
    * A part of the statement reported next runs on a cluster: `progress` reads its stages while and
    * after it runs, None before it starts. It holds no plan or rows, so a monitor may keep it
    */
  def clusterQueryPlanned(progress: () => Option[ClusterQuery]): Unit = {}

  /** The statement reported next runs on the cluster only in part, or on this process at once */
  def engineQueryRunsHereToo(): Unit = {}

  /**
    * What the in-process engine adds the query's CPU time, input, and memory to; None: not counted
    */
  def resources: Option[QueryResources] = None

  /** The next SQL statement of the query itself, not of a part of its plan, goes to `engine` */
  def statementSent(engine: QueryEngine): Unit = {}

  /**
    * A statement on a SQL engine that tells what it uses ended, also by an error or a cancel.
    * Called once for each
    */
  def statementEnded(usage: ResourceUsage): Unit = {}

  /** Whose runs of a query are remembered under its template; None to not find the template */
  def templateScope: Option[TemplateScope] = None

  /**
    * The query or write that starts next is all that its script does, and has this template. With
    * `isRun` false it is only explained
    */
  def templateFound(template: QueryTemplate, features: PlanFeatures, isRun: Boolean): Unit = {}

  /** The query of the last [[templateFound]] was explained, and what starts next is another one */
  def queryExplained(): Unit = {}

  /** The past runs of the template found last; None without one */
  def history: Option[QueryHistory] = None

  /**
    * Room for the query on the engine of another `connector`, held until it is closed. None when
    * that engine takes no more queries now
    */
  def roomOn(connector: String): Option[AutoCloseable] = Some(() => ())

  /** The query runs on another connector than it was written for, with the reason */
  def queryMoved(connector: String, reason: String): Unit = {}

  /** The query didn't end on its engine, with this outcome, and runs once more on another one */
  def queryRestarts(outcome: QueryOutcome): Unit = {}

  /** The in-process engine plans a query, for which it may already compute parts of it */
  def engineQueryPlanning(): Unit = {}

  /** The query waited this long for a cluster's first worker to start */
  def workerAwaited(millis: Long): Unit = {}

  /**
    * What the in-process engine is about to read for a query, estimated from its optimized plan.
    * None: some table doesn't tell. Called only when a cluster's mode selection sized the input
    */
  def inputEstimated(bytes: Option[Long], rows: Option[Long]): Unit = {}

  /**
    * The query that starts next is the last thing its script does, and the script's result is its
    * first `rowLimit` rows, or all of them when None
    */
  def lastQueryStarted(rowLimit: Option[Int]): Unit = {}

  /**
    * The whole of the query reported last runs on a cluster as the durable query `id`, which goes
    * on after a restart of this process if it is resumed there. Called before its tasks start, and
    * again when the query has to start over under another id. Returns whether it will be resumed
    */
  def durableQueryStarted(id: String): Boolean = false

  /**
    * The statement that starts next is all that its script does, and only writes a table or folder
    */
  def onlyWriteStarted(): Unit = {}

  /**
    * As [[durableQueryStarted]], for the query whose rows a statement writes to a table or folder
    * as the write `writeId`. It goes on if the statement runs again with it as [[resumedWrite]]
    */
  def durableWriteStarted(id: String, writeId: String): Boolean = false

  /** The write that the statement goes on with, which it started in an earlier process */
  def resumedWrite: Option[ResumedWrite] = None

  def close(): Unit = {}

end QueryProgressMonitor

object QueryProgressMonitor:
  def noOp: QueryProgressMonitor =
    new QueryProgressMonitor:
      override def reportProgress(metric: QueryMetric): Unit = {}

  /** `m`, for writes that a statement makes on the way, which nothing goes on with */
  def ofInnerWrite(m: QueryProgressMonitor): QueryProgressMonitor =
    new QueryProgressMonitor:
      override def startCompile(unit: CompilationUnit): Unit     = m.startCompile(unit)
      override def engineProgressMillis: Option[Long]            = m.engineProgressMillis
      override def lastQueryStarted(rowLimit: Option[Int]): Unit = m.lastQueryStarted(rowLimit)
      override def durableQueryStarted(id: String): Boolean      = m.durableQueryStarted(id)
      override def reportProgress(metric: QueryMetric): Unit     = m.reportProgress(metric)
      override def newQuery(sql: String): Unit                   = m.newQuery(sql)
      override def engineQueryPlaced(placement: String): Unit    = m.engineQueryPlaced(placement)
      override def engineQueryMoved(placement: String): Unit     = m.engineQueryMoved(placement)
      override def engineQueryStarted(plan: => String, memory: QueryMemoryUsage): Unit = m
        .engineQueryStarted(plan, memory)
      override def clusterQueryPlanned(progress: () => Option[ClusterQuery]): Unit = m
        .clusterQueryPlanned(progress)
      override def engineQueryRunsHereToo(): Unit             = m.engineQueryRunsHereToo()
      override def workerAwaited(millis: Long): Unit          = m.workerAwaited(millis)
      override def engineQueryPlanning(): Unit                = m.engineQueryPlanning()
      override def resources: Option[QueryResources]          = m.resources
      override def statementSent(engine: QueryEngine): Unit   = m.statementSent(engine)
      override def statementEnded(usage: ResourceUsage): Unit = m.statementEnded(usage)

/** Write `writeId`, whose rows the durable query `query` of a cluster computes */
case class ResumedWrite(writeId: String, query: String)

trait QueryMetric

/** The memory one engine statement holds, as its memory context reports it */
trait QueryMemoryUsage:
  /** Whether the statement counts its memory (false with memory accounting off) */
  def isTracking: Boolean

  /** Bytes held now; 0 once the statement has finished */
  def reservedBytes: Long

  /** The most bytes held at once */
  def peakBytes: Long
