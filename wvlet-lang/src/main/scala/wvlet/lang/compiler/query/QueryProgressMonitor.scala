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
    * A part of the statement reported next runs on a cluster: `progress` reads its stages while and
    * after it runs, None before it starts. It holds no plan or rows, so a monitor may keep it
    */
  def clusterQueryPlanned(progress: () => Option[ClusterQuery]): Unit = {}

  def close(): Unit = {}

end QueryProgressMonitor

object QueryProgressMonitor:
  def noOp: QueryProgressMonitor =
    new QueryProgressMonitor:
      override def reportProgress(metric: QueryMetric): Unit = {}

trait QueryMetric

/** The memory one engine statement holds, as its memory context reports it */
trait QueryMemoryUsage:
  /** Whether the statement counts its memory (false with memory accounting off) */
  def isTracking: Boolean

  /** Bytes held now; 0 once the statement has finished */
  def reservedBytes: Long

  /** The most bytes held at once */
  def peakBytes: Long
