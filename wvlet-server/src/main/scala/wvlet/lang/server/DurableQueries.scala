package wvlet.lang.server

import wvlet.lang.BuildInfo
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.query.ResumedWrite
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.distributed.ClusterCoordinator
import wvlet.lang.engine.distributed.ClusterWire
import wvlet.lang.engine.distributed.ExchangeStore
import wvlet.lang.engine.distributed.ResumedOp
import wvlet.lang.engine.distributed.ServerRecord
import wvlet.lang.engine.distributed.ServerRecords
import wvlet.lang.engine.vector.Schema
import wvlet.lang.runner.ConsumedRows
import wvlet.lang.runner.ErrorResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ResultSink
import wvlet.lang.runner.engine.EngineTableRows
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import scala.util.control.NonFatal

/** A privilege on an object that a query was allowed when it was compiled */
case class AllowedAccess(kind: String, name: List[String], privilege: String)

/**
  * What a server keeps, next to the exchanges of a durable query, to go on with it after a restart:
  * who asked for it and how, and what the rows need besides the cluster's plan.
  *
  * @param build
  *   the build whose plan is in the query's journal
  * @param admin
  *   whether the user passed the access checks as a server admin
  * @param allowed
  *   what the access policy allowed the query; None if the server had no policy
  * @param rowLimit
  *   the rows the query returns; None for all
  * @param slug
  *   of the result of a query of the native protocol
  * @param writeId
  *   of a statement that writes the rows: it runs again and goes on with this write
  * @param isDetached
  *   whether it goes on without a reader ([[NativeResult.isDetached]])
  */
case class DurableQuery(
    build: String,
    queryId: String,
    request: QueryRequest,
    user: String,
    groups: Seq[String],
    org: Option[String],
    adminPrincipal: Boolean,
    admin: Boolean,
    allowed: Option[Seq[AllowedAccess]],
    rowLimit: Option[Int],
    slug: Option[String],
    queue: String,
    target: Option[String],
    createdAt: Instant,
    startedAt: Instant,
    writeId: Option[String] = None,
    isDetached: Boolean = false
):
  def principal: Principal = Principal(user, groups.toSet, org, adminPrincipal)

object DurableQuery:
  /** The build of this server: another one may read a journaled plan differently */
  val Build: String = s"${BuildInfo.version}/${ClusterWire.Version}"

/** A durable query that a stopped server left; `refusal` says why it can't go on, if so */
case class LeftQuery(query: DurableQuery, clusterQuery: String, refusal: Option[String]):
  def write: Option[ResumedWrite] = query.writeId.map(ResumedWrite(_, clusterQuery))

/** Keeps the durable queries of a server, and goes on with them after a restart */
trait DurableQueries:
  /**
    * What the access policy allowed the query of this thread so far, as [[DurableQuery.allowed]]
    * keeps it. None if that isn't known
    */
  def allowedSoFar: Option[Option[Seq[AllowedAccess]]]

  /**
    * Keep `query`, which runs as `clusterQuery`. False if it can't be kept, which doesn't fail it
    */
  def keep(query: DurableQuery, clusterQuery: String): Boolean

  /** Drop what was kept of a query that ended, unless another server goes on with it */
  def forget(queryId: String): Unit

  /**
    * The query of `job`, which a stopped server left, if it was kept; or why its record can't be
    * read
    */
  def left(job: JobInfo): Option[Either[String, LeftQuery]]

  /**
    * Run what is left of `left`, which only reads: its rows go to `sink`, or are returned up to its
    * row limit
    */
  def run(left: LeftQuery, sink: Option[ResultSink], recorder: QueryRecorder): QueryResult

  /** End a query that doesn't go on, and delete its exchanges */
  def discard(left: LeftQuery): Unit

  /** The server stops: its durable queries stop here, and go on when it starts again */
  def stopping(): Unit

end DurableQueries

/**
  * Keeps the queries in the exchange location of the server's cluster. The job store says which
  * queries the server left, so servers may share the location. Those of `unrecorded` users have no
  * job, and aren't kept
  */
class ClusterDurableQueries(
    cluster: ServerCluster,
    access: AccessControl,
    audit: Option[AccessAuditLog],
    unrecorded: Set[String] = Set.empty
) extends DurableQueries
    with LogSupport:
  private val weaver = Weaver.of[DurableQuery]

  private def coordinator: Option[ClusterCoordinator] = cluster.cluster.map(_.coordinator)

  private def records: Option[ServerRecords] = coordinator
    .flatMap(_.options.exchangeStore)
    .map(_.serverRecords)

  override def allowedSoFar: Option[Option[Seq[AllowedAccess]]] =
    if access.isAllowAll then
      Some(None)
    else
      audit
        .flatMap(_.allowedSoFar)
        .map(all => Some(all.toSeq.map((o, p) => AllowedAccess(o.kind, o.nameParts, p.toString))))

  override def keep(query: DurableQuery, clusterQuery: String): Boolean =
    try
      val store = records.filterNot(_ => unrecorded.contains(query.user))
      store.foreach(
        _.put(ServerRecord(query.queryId, clusterQuery), weaver.toJson(query).getBytes(UTF_8))
      )
      store.isDefined
    catch
      case NonFatal(e) =>
        warn(s"Query ${query.queryId} won't go on after a server restart: ${e.getMessage}")
        false

  override def forget(queryId: String): Unit =
    try
      for
        store <- coordinator.flatMap(_.options.exchangeStore)
        r     <- store.serverRecords.of(queryId)
      do
        val journal = store.journal(r.query)
        if journal.epochs == 0 || journal.isEnded then
          store.serverRecords.delete(r)
    catch
      case NonFatal(e) =>
        warn(s"Failed to delete the record of query ${queryId}: ${e.getMessage}")

  // One wait for all queries, as the server serves nobody meanwhile
  private lazy val readUntil = System.nanoTime() + DurableQueries.StorageWaitNanos

  override def left(job: JobInfo): Option[Either[String, LeftQuery]] =
    try
      DurableQueries.retrying(readUntil) {
        for
          store <- coordinator.flatMap(_.options.exchangeStore)
          rs = store.serverRecords
          r <- newestOf(store, rs.of(job.jobId))
        yield
          val q       = weaver.fromJson(String(rs.get(r), UTF_8))
          val resumes = store.journal(r.query).epochs - 1
          coordinator.foreach(_.keep(r.query))
          Right(LeftQuery(q, r.query, refusalOf(q, job, resumes)))
      }
    catch
      case NonFatal(e) =>
        warn(s"Can't go on with query ${job.jobId}: ${e.getMessage}")
        Some(Left(s"its record can't be read: ${e.getMessage}"))

  // A server that died while it replaced a record left the one of a run that had ended too
  private def newestOf(store: ExchangeStore, rs: Seq[ServerRecord]): Option[ServerRecord] =
    if rs.size < 2 then
      rs.headOption
    else
      rs.find(r => !store.journal(r.query).isEnded).orElse(rs.headOption)

  private def refusalOf(q: DurableQuery, job: JobInfo, resumes: Int): Option[String] =
    val isOfJob =
      q.queryId == job.jobId && q.user == job.ownerUser && q.org == job.ownerOrg &&
        q.adminPrincipal == job.ownerAdmin
    if !isOfJob then
      Some("its record is of another query")
    else if q.build != DurableQuery.Build then
      Some(s"it started on another build of Wvlet (${q.build}, now ${DurableQuery.Build})")
    else if resumes >= DurableQueries.MaxResumes then
      // It may be what stops the server
      Some(s"the server already restarted ${resumes + 1} times while it ran")
    else
      def recheck: Boolean = mayStillRun(q)
      val allowed          = audit.fold(recheck)(_.withQuery(q.queryId)(recheck))
      Option.when(!allowed)(s"${q.principal} may no longer read or write all that it uses")

  // Checks again what the compiler checked, with the policy of now
  private def mayStillRun(q: DurableQuery): Boolean =
    access.refresh()
    val p = q.principal
    if access.isAllowAll || access.isAdmin(p) then
      true
    else if q.admin then
      // Its checks may have passed only because of that
      false
    else
      access.canRunJobs(p) &&
      q.allowed
        .exists(
          _.forall { a =>
            val obj       = SecurableObject.fromParts(a.kind, a.name)
            val privilege = Privilege.parse(a.privilege)
            obj.exists { o =>
              val allowed = access.isVisible(p, o) && access.check(p, o, privilege)
              audit.foreach(_.decided(p, o, privilege, allowed))
              allowed
            }
          }
        )

  end mayStillRun

  override def run(
      left: LeftQuery,
      sink: Option[ResultSink],
      recorder: QueryRecorder
  ): QueryResult =
    val c = coordinator.getOrElse(
      throw StatusCode.SERVER_RESTARTED.newException("The server's cluster isn't running")
    )
    val op =
      try
        DurableQueries.retrying(System.nanoTime() + DurableQueries.StorageWaitNanos)(
          ResumedOp(c, left.clusterQuery)
        )
      catch
        case NonFatal(e) =>
          discard(left)
          return ErrorResult(DurableQueries.notResumed(e.getMessage))
    given ctx: Context = Context.NoContext.withQueryProgressMonitor(recorder)
    recorder.engineQueryPlaced("the cluster: it goes on after a server restart")
    recorder.clusterQueryPlanned(() => op.progress.current)
    recorder.lastQueryStarted(left.query.rowLimit)
    op.progress.onDurableStart(recorder.durableQueryStarted)
    val engine = WvletEngine()
    try
      sink match
        case Some(s) =>
          var schema: Schema = op.schema
          engine.executeIntoOf(op) { (columns, next) =>
            schema = columns
            s.consume(columns, next)
          }
          ConsumedRows(EngineTableRows.schemaOf(schema))
        case None =>
          val limit = left.query.rowLimit.getOrElse(Int.MaxValue)
          EngineTableRows.of(
            engine.executeHeadOf(op, limit, Some(WvletEngineSession.MaxCountedRows)),
            limit
          )
    catch
      case NonFatal(e) =>
        ErrorResult(e)

  end run

  override def discard(left: LeftQuery): Unit =
    try
      coordinator.foreach(_.discard(left.clusterQuery))
    catch
      case NonFatal(e) =>
        warn(s"Failed to delete the exchanges of query ${left.query.queryId}: ${e.getMessage}")

  override def stopping(): Unit = cluster.close()

end ClusterDurableQueries

object DurableQueries:
  /** How often a query goes on after a restart: one that kills the server must end some time */
  val MaxResumes: Int = 5

  private[server] val StorageWaitNanos = 60L * 1000 * 1000 * 1000

  /** Runs `f` again while the exchange store fails, until the time `until` of the nano clock */
  private[server] def retrying[A](until: Long)(f: => A): A =
    var result = Option.empty[A]
    while result.isEmpty do
      try
        result = Some(f)
      catch
        case e: StorageException if !e.isNotFound && System.nanoTime() < until =>
          Thread.sleep(1000)
    result.get

  /** The error of a query that didn't go on after a restart */
  def notResumed(why: String): Throwable = StatusCode
    .SERVER_RESTARTED
    .newException(s"The server restarted before the query finished, and it can't go on: ${why}")

  def isQuery(job: JobInfo): Boolean = job.kind == JobKind.QUERY || job.kind == JobKind.STATEMENT
