package wvlet.lang.compiler.query

import wvlet.lang.api.v1.query.ClusterQuery

import wvlet.lang.compiler.CompilationUnit

/**
  * Receives progress of one query from the compiler, the connectors, and the in-process engine. The
  * default methods ignore everything, so a monitor overrides only what it records.
  */
trait QueryProgressMonitor extends AutoCloseable:
  def startCompile(unit: CompilationUnit): Unit = {}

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
