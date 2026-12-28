package wvlet.lang.server

import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.v1.query.QueryMemory
import wvlet.lang.compiler.query.QueryMemoryUsage
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.query.ResumedWrite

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
  */
class QueryRecorder(
    placedBy: Option[String] = None,
    durable: (String, Option[Int]) => Boolean = (_, _) => false,
    durableWrite: (String, String) => Boolean = (_, _) => false,
    override val resumedWrite: Option[ResumedWrite] = None,
    secrets: StatementSecrets.Values = StatementSecrets.Values(Nil)
) extends QueryProgressMonitor:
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

  /** Whether the query's text holds secrets, which a message about it may quote in any way */
  def hasSecrets: Boolean = !secrets.isEmpty

  /** SQL, a plan, or a message of the query, as others see it */
  def shown(text: String): String = secrets.hide(UrlRedaction.redact(text))

  override def reportProgress(metric: QueryMetric): Unit = {}

  override def newQuery(sql: String): Unit = synchronized {
    if sqls.size < QueryRecorder.MaxStatements then
      sqls :+= shown(sql)
  }

  override def engineQueryPlaced(p: String): Unit = synchronized {
    placement = Some(placedBy.fold(p)(why => s"${p}; ${why}"))
  }

  override def engineQueryMoved(p: String): Unit = synchronized {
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
  /** SQL statements and engine plans a recorder keeps */
  val MaxStatements: Int = 100
