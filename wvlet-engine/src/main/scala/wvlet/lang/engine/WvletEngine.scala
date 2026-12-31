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
package wvlet.lang.engine

import wvlet.lang.engine.runtime.PlanAccelerator

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.plan.*
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.RelationType
import wvlet.lang.model.plan.*

import wvlet.uni.log.LogSupport

import scala.collection.immutable.ListMap
import scala.util.control.NonFatal

/** Rows produced by the engine */
case class EngineResult(
    schema: Schema,
    batches: Seq[Batch],
    /** The rows the query returns, when `batches` hold only the first ones */
    totalRows: Option[Long] = None,
    /** The query stopped early: it has more rows than [[rowCount]] */
    hasMoreRows: Boolean = false
):
  /** The rows the query returns, or a lower bound of them with `hasMoreRows` */
  def rowCount: Long = totalRows.getOrElse(batches.iterator.map(_.size.toLong).sum)
  def numRows: Int   = math.min(rowCount, Int.MaxValue.toLong).toInt

  /** Engine values per row */
  def rows: Iterator[IndexedSeq[Any]] = batches
    .iterator
    .flatMap(b => Iterator.range(0, b.size).map(i => b.columns.toIndexedSeq.map(_.get(i))))

  /**
    * Rows in the shape the runner's result printers expect: integers as Long, decimals and dates as
    * strings
    */
  def toRowMaps(limit: Int = Int.MaxValue): Seq[ListMap[String, Any]] =
    val names = schema.names
    toExternalRows(limit).map(r => ListMap.from(names.indices.map(i => names(i) -> r(i))))

  /** The same values as [[toRowMaps]], by column position */
  def toExternalRows(limit: Int = Int.MaxValue): Seq[IndexedSeq[Any]] =
    val types = schema.types
    rows.take(limit).map(r => r.indices.map(i => ValueOps.toExternal(r(i), types(i)))).toSeq

/**
  * The planning stages of one query ([[WvletEngine.planStages]]). `bound` and `optimized` are empty
  * when the query planned without a runtime plan of its own (e.g., a plan-time constant)
  */
case class EnginePlanStages(
    bound: Option[wvlet.lang.engine.runtime.RuntimePlan],
    optimized: Option[wvlet.lang.engine.runtime.RuntimePlan],
    firedRules: Map[String, Int],
    physical: Operator
):
  def close(): Unit = physical.close()

/**
  * The in-process columnar query engine: executes typed wvlet relations on vectors, reading Parquet
  * / Iceberg through uni. Tables are registered in [[catalog]]; file paths in queries are resolved
  * against `baseDir`. `optimizer` selects the planner optimizations to run (by default, all but
  * those named in the `wvlet.engine.optimizer.disabled` system property). With an `accelerator`,
  * the plan subtrees it supports run on it (e.g. a GPU), and the rest on the CPU.
  *
  * Each query reserves the bytes of its large structures from `memoryPool` (by default the
  * process's, shared by the engines of a server) and fails with RESOURCE_EXHAUSTED past
  * `queryMemoryLimit` bytes, or the pool's per-query limit (`memory_accounting`). Past
  * `spillThreshold` bytes (by default the smaller of the limit and [[SpillCompat]]'s default, half
  * the JVM's max heap), aggregations spill their input to files under `spillDirectory` (by default
  * the system temp folder), deleted when the query ends (`spill_aggregation`).
  */
class WvletEngine(
    val catalog: EngineCatalog = EngineCatalog(),
    baseDir: String = ".",
    val optimizer: OptimizerOptions = OptimizerOptions.fromSystem(),
    val accelerator: Option[PlanAccelerator] = None,
    val memoryPool: MemoryPool = MemoryPool.process,
    val queryMemoryLimit: Option[Long] = None,
    val spillThreshold: Option[Long] = None,
    val spillDirectory: Option[String] = None,
    val s3: S3Settings = S3Settings.default,
    val binaryAsString: Boolean = false,
    tableListener: TableSource => Unit = _ => (),
    locationCredentials: () => Option[LocationCredentials] = () => None
) extends LogSupport:

  private class DefaultResolver(using ctx: Context) extends SourceResolver:
    def tableSource(name: String, fullName: String): Option[TableSource] = catalog
      .informationSchema(fullName, AccessCheck.listedTables(_, catalog.ownerCatalog))

    override def filteredView(fullName: String): Option[TableSource] =
      if AccessCheck.isRestricted then
        tableSource(fullName, fullName)
      else
        None

    def fileSource(path: String): Option[TableSource] = engineFileSource(path)

    def parseSql(r: RawSQL): Relation = ViewSource.expand(
      parseRawSql(r),
      catalog,
      filteredView(_).isDefined
    )

  end DefaultResolver

  private def parseRawSql(r: RawSQL)(using Context): Relation =
    val sql  = SqlGenerator(CodeFormatterConfig()).print(r.sql).stripPrefix("'").stripSuffix("'")
    val text =
      r.sql match
        case s: wvlet.lang.model.expr.StringLiteral =>
          s.unquotedValue
        case other =>
          sql
    parseSqlText(text)

  private def s3Of(path: String): S3Settings =
    if RemoteAccess.isRemote(path) then
      locationCredentials().fold(s3)(_.settingsOf(path, s3))
    else
      s3

  /** The settings to write the remote file `path` for the user, or PERMISSION_DENIED */
  private[engine] def s3ForWriting(path: String): S3Settings =
    locationCredentials() match
      case Some(c) =>
        c.settingsForWriting(path, s3)
      case None =>
        RemoteAccess.checkWrite(path)
        s3

  /** The source that reads the file, folder, or glob `path` of a query */
  private[engine] def engineFileSource(path: String): Option[TableSource] =
    if RemoteAccess.isRemote(path) then
      RemoteFiles.validate(path)
      HeldFiles
        .textSource(path)
        .orElse(
          if !HeldFiles.isKnown(path) && RemoteText.isTextFile(path) then
            Some(RemoteText.source(RemoteFiles.baseName(path), path, s3Of(path)))
          else
            sourceOf(path)
        )
    else
      sourceOf(path)

  private def sourceOf(path: String): Option[TableSource] =
    val resolved = ParquetSource.folderPath(resolvePath(path))
    val file     = RemoteFiles.withoutQuery(path)
    val lower    = file.toLowerCase
    val name     = file.split("[/\\\\]").lastOption.getOrElse("").takeWhile(_ != '.')
    if lower.endsWith(".parquet") || lower.contains("*.parquet") ||
      lower.endsWith(".metadata.json") || HeldFiles.isHeldTable(path) ||
      IcebergUrls.isTableUrl(path) || IcebergUrls.isS3Folder(path) || SourceIO.isDirectory(resolved)
    then
      Some(
        ParquetSource(
          name,
          resolved,
          optimizer.isEnabled(Optimization.ParquetFooterCache),
          s3 = s3Of(path),
          parallelFooters = optimizer.isEnabled(Optimization.ParallelFolderFooters),
          binaryAsString = binaryAsString
        )
      )
    else if lower.endsWith(".json") || lower.endsWith(".jsonl") || lower.endsWith(".ndjson") ||
      lower.endsWith(".json.gz") || lower.endsWith(".jsonl.gz") || lower.endsWith(".ndjson.gz")
    then
      Some(
        JsonSource(
          name,
          resolved,
          parallel = optimizer.isEnabled(Optimization.ParallelTextScans),
          fromBytes = optimizer.isEnabled(Optimization.JsonFromBytes)
        )
      )
    else if lower.endsWith(".csv") || lower.endsWith(".tsv") || lower.endsWith(".csv.gz") ||
      lower.endsWith(".tsv.gz")
    then
      Some(
        CsvSource(name, resolved, parallel = optimizer.isEnabled(Optimization.ParallelTextScans))
      )
    else
      None
    end if

  end sourceOf

  private def schemaType(columns: Seq[(String, wvlet.lang.model.DataType)]): SchemaType =
    SchemaType(
      None,
      Name.typeName(RelationType.newRelationTypeName),
      columns.map((name, t) => NamedType(Name.termName(name), t)).toList
    )

  /**
    * The schema of the local Parquet file, folder, or glob, or Iceberg table that a query's `path`
    * reads, from footers and table metadata only, that of a local CSV or TSV file, from a scan of
    * its values ([[CsvTypes]]), or that of a held file ([[HeldFiles]]). None for other formats,
    * other remote paths, and what can't be read, which fails when a query scans it
    */
  def fileSchema(path: String): Option[SchemaType] =
    val isRemote = RemoteAccess.isRemote(path)
    if isRemote && (!HeldFiles.isKnown(path) || HeldFiles.isFailed(path)) then
      None
    else
      readSchema(path) {
        case p: ParquetSource =>
          p.columnDataTypes
        case s if isRemote =>
          s.schema.fields.map(f => f.name -> f.ptype.toDataType)
        case c: CsvSource =>
          CsvTypes.ofFile(c.path, c.parallel).map((name, t) => name -> t.toDataType)
      } { e =>
        debug(UrlRedaction.redact(s"Can't read the schema of '${path}': ${e.getMessage}"))
      }

  /**
    * The schema of the Parquet file, glob, or Iceberg table at the remote `path`, which this reads
    * the footers and table metadata of, as part of the current thread's query. None for other
    * formats, whose types only their rows tell, and for what can't be read
    */
  def remoteFileSchema(path: String): Option[SchemaType] =
    if !RemoteAccess.isRemote(path) then
      None
    else
      readSchema(path) { case p: ParquetSource =>
        p.forQuery(
            optimizer.isEnabled(Optimization.ParquetFooterCache),
            optimizer.isEnabled(Optimization.RemoteFileScans)
          )
          .columnDataTypes
      } { e =>
        // Without its types, a method on the file's columns fails with an error of its own
        warn(UrlRedaction.redact(s"Can't read the columns of '${path}': ${e.getMessage}"))
      }

  private def readSchema(path: String)(
      columnsOf: PartialFunction[TableSource, Seq[(String, wvlet.lang.model.DataType)]]
  )(onError: Throwable => Unit): Option[SchemaType] =
    try
      engineFileSource(path).collect(columnsOf).filter(_.nonEmpty).map(schemaType)
    catch
      case e: WvletLangException if e.statusCode == StatusCode.QUERY_CANCELLED =>
        throw e
      case NonFatal(e) =>
        onError(e)
        None

  private def parseSqlText(text: String): Relation =
    val unit                = CompilationUnit.fromSqlString(text)
    val plan                = Binder.parsingSqlText(SqlParser(unit).parse().markInSqlText())
    var q: Option[Relation] = None
    plan.traverseOnce { case r: Relation =>
      if q.isEmpty then
        q = Some(r)
    }
    q.getOrElse(throw StatusCode.SYNTAX_ERROR.newException(s"No query found in: ${text}"))

  private def resolvePath(path: String): String =
    val base = baseDir.stripSuffix("/")
    if SourceIO.isAbsolutePath(path) || path.contains("://") then
      path
    else if RemoteFiles.isGlob(path) then
      // A glob never exists as a path; the working folder wins, as in Context.dataFilePath
      val folder = path.split('/').takeWhile(!RemoteFiles.isGlob(_)).mkString("/")
      if SourceIO.isDirectory(s"${base}/${folder}") then
        s"${base}/${path}"
      else
        path
    else if SourceIO.existsFile(path) then
      path
    else if SourceIO.existsFile(s"${base}/${path}") then
      s"${base}/${path}"
    else
      path

  // The query with its models and views in place
  private def expanded(r: Relation)(using ctx: Context): Relation = ViewSource.expand(
    GenSQL.expand(r, ctx),
    catalog,
    DefaultResolver().filteredView(_).isDefined
  )

  /**
    * View `name` of `query`, planned for its columns. `fullNameOf` gives a table's name that means
    * the same table whatever the current database is
    */
  def viewOf(name: String, query: Relation)(
      fullNameOf: String => String
  )(using ctx: Context): ViewSource = asQuery {
    val body   = ViewSource.viewBody(GenSQL.expand(query, ctx), fullNameOf, parseRawSql(_))
    val schema = withPlanningMemory(
      physicalPlan(
        ViewSource.expand(
          body,
          catalog,
          DefaultResolver().filteredView(_).isDefined,
          List(name.toLowerCase)
        )
      ).schema
    )
    ViewSource(name, schema.mapFields(_.noQualifier), body)
  }

  /** The columns of a query, from its plan: no row is read */
  def schemaOf(r: Relation)(using ctx: Context): Schema = asQuery {
    withPlanningMemory {
      val op = physicalPlan(expanded(r))
      try op.schema
      finally op.close()
    }
  }

  /** Build the physical plan of a relation (model references must already be expanded) */
  def physicalPlan(r: Relation)(using ctx: Context): Operator = newPlanner.plan(lowerShow(r))

  /** The physical plan of a query about to run, telling its monitor where it runs */
  private def queryPlan(r: Relation)(using ctx: Context): Operator =
    ctx.queryProgressMonitor.engineQueryPlanning()
    accelerator match
      case Some(a) =>
        a.reportPlacement(ctx.queryProgressMonitor, () => noAccelerator().physicalPlan(r)) {
          val planner = newPlanner
          val op      = planner.plan(lowerShow(r))
          (op, planner.rootPlans.map(_.optimized))
        }
      case None =>
        physicalPlan(r)

  /** A planner for one query over this engine's catalog and options */
  private[engine] def newPlanner(using ctx: Context): Planner = Planner(
    catalog,
    DefaultResolver(),
    optimizer,
    accelerator,
    tableListener = tableListener
  )

  /**
    * The engine's runtime plan of a relation (model references must already be expanded), for tests
    * and debugging
    */
  def runtimePlan(r: Relation)(using ctx: Context): wvlet.lang.engine.runtime.RuntimePlan =
    newPlanner.runtimePlan(lowerShow(r))

  /**
    * The operators a worker runs for one task of a distributed query: the stage fragment `p`, bound
    * to the task's inputs, lowered and physically optimized as a query's plan, without an
    * accelerator, running its parallel parts on `runner`. Call it under the task's memory context
    */
  private[engine] def fragmentOperator(
      p: wvlet.lang.engine.runtime.RuntimePlan,
      runner: TaskRunner = TaskRunner.default
  ): Operator =
    given Context = Context.NoContext
    Planner(catalog, DefaultResolver(), optimizer, None, runner).fragment(p)

  /** SHOW statements become their SQL queries over information_schema (or a VALUES list) */
  private def lowerShow(r: Relation)(using ctx: Context): Relation = r
    .transformUp { case s: Show =>
      benchmarkTables(s) match
        case Some(names) =>
          // The built-in tpch/tpcds schemas aren't in information_schema: any scale factor works
          val rows = names.map(n => s"('${n}')").mkString(", ")
          parseSqlText(s"select name from (values ${rows}) as t(name) order by name")
        case None =>
          // e.g., SHOW MODELS lists doc comments joined with ||
          parseSqlText(
            Binder.rewriteConcat(GenSQL.generateSQLFromRelation(s, addHeader = false).sql)
          )
    }
    .asInstanceOf[Relation]

  /**
    * The table names `show tables` lists when it targets a built-in benchmark schema (`tpch.tiny`),
    * given in its `in` clause or by the session's catalog and schema
    */
  private def benchmarkTables(s: Show)(using ctx: Context): Option[Seq[String]] =
    import wvlet.lang.model.expr.{DotRef, Identifier}
    if s.showType != ShowType.tables then
      None
    else
      val opts              = ctx.global.compilerOptions
      val (catalog, schema) =
        s.inExpr match
          case DotRef(q: Identifier, name, _, _) =>
            (Some(q.leafName), Some(name.leafName))
          case i: Identifier if i.nonEmpty =>
            (opts.catalog, Some(i.leafName))
          case _ =>
            (opts.catalog, opts.schema)
      for
        c     <- catalog
        sc    <- schema
        names <- BenchmarkCatalogs.tableNames(c, sc)
      yield names

  private def copy(
      catalog: EngineCatalog = catalog,
      optimizer: OptimizerOptions = optimizer,
      accelerator: Option[PlanAccelerator] = accelerator,
      memoryPool: MemoryPool = memoryPool,
      queryMemoryLimit: Option[Long] = queryMemoryLimit,
      spillThreshold: Option[Long] = spillThreshold,
      spillDirectory: Option[String] = spillDirectory,
      s3: S3Settings = s3,
      binaryAsString: Boolean = binaryAsString,
      tableListener: TableSource => Unit = tableListener,
      locationCredentials: () => Option[LocationCredentials] = locationCredentials
  ): WvletEngine = WvletEngine(
    catalog,
    baseDir,
    optimizer,
    accelerator,
    memoryPool,
    queryMemoryLimit,
    spillThreshold,
    spillDirectory,
    s3,
    binaryAsString,
    tableListener,
    locationCredentials
  )

  /** An engine running only the given planner optimizations, over the same catalog and folder */
  def withOptimizer(o: OptimizerOptions): WvletEngine = copy(optimizer = o)

  /**
    * An engine that calls `f` with each catalog table and file source a query reads, as its plan is
    * made: after its views and models are in place, and from any thread
    */
  private[engine] def withTableListener(f: TableSource => Unit): WvletEngine = copy(tableListener =
    f
  )

  /** An engine over another catalog, resolving files against the same folder */
  def withCatalog(c: EngineCatalog): WvletEngine = copy(catalog = c)

  /** An engine running the plan subtrees `a` supports on it */
  def withAccelerator(a: PlanAccelerator): WvletEngine = copy(accelerator = Some(a))

  /** An engine running every plan on the CPU */
  def noAccelerator(): WvletEngine = copy(accelerator = None)

  /** An engine whose queries reserve memory from `pool` (e.g. one shared by a server's sessions) */
  def withMemoryPool(pool: MemoryPool): WvletEngine = copy(memoryPool = pool)

  /** An engine failing a query that reserves more than `bytes` */
  def withQueryMemoryLimit(bytes: Long): WvletEngine = copy(queryMemoryLimit = Some(bytes))

  /** An engine with no per-query memory limit */
  def noQueryMemoryLimit(): WvletEngine = copy(queryMemoryLimit = None)

  /** An engine whose queries spill past `bytes` (capped by the query's memory limit) */
  def withSpillThreshold(bytes: Long): WvletEngine = copy(spillThreshold = Some(bytes))

  /** An engine whose queries spill past the default threshold ([[SpillCompat]]) */
  def noSpillThreshold(): WvletEngine = copy(spillThreshold = None)

  /** An engine whose queries write spill files in a folder of their own under `dir` */
  def withSpillDirectory(dir: String): WvletEngine = copy(spillDirectory = Some(dir))

  /** An engine reading `s3://` paths with these settings */
  def withS3Settings(s: S3Settings): WvletEngine = copy(s3 = s)

  /** An engine reading the files of named locations with the credentials that `c` gives */
  def withLocationCredentials(c: () => Option[LocationCredentials]): WvletEngine = copy(
    locationCredentials = c
  )

  /**
    * An engine reading the binary columns of Parquet files that have no string annotation as text
    */
  def withBinaryAsString(b: Boolean): WvletEngine = copy(binaryAsString = b)

  /** An engine whose queries spill under the system temp folder */
  def noSpillDirectory(): WvletEngine = copy(spillDirectory = None)

  /**
    * The spill threshold without `withSpillThreshold`: with `spill_headroom`, half the max heap
    * less an allowance per worker thread for untracked memory, else half the max heap
    */
  private def defaultSpillThreshold: Long =
    if optimizer.isEnabled(Optimization.SpillHeadroom) then
      SpillCompat.headroomThresholdBytes(TaskRunner.default.parallelism)
    else
      SpillCompat.defaultThresholdBytes

  /** The bytes a query holds before its operators spill */
  private[engine] def querySpillThresholdBytes: Long = math.min(
    SpillThreshold.belowLimit(queryMemoryLimit.getOrElse(memoryPool.queryLimitBytes)),
    spillThreshold.getOrElse(defaultSpillThreshold)
  )

  /**
    * The memory context of a new query: counting nothing with `memory_accounting` off. A cluster
    * worker's task passes its share of the threshold as `spillThresholdBytes`, and as `shared` the
    * limit of all tasks of its query there
    */
  private[engine] def newQueryMemory(
      spillThresholdBytes: Option[Long] = None,
      shared: Option[SharedMemoryLimit] = None
  ): MemoryContext =
    if optimizer.isEnabled(Optimization.MemoryAccounting) then
      val limit = queryMemoryLimit.getOrElse(memoryPool.queryLimitBytes)
      memoryPool
        .newQuery(limit, shared)
        .withSpill(
          spillThresholdBytes.getOrElse(querySpillThresholdBytes),
          spillDirectory.getOrElse(SpillCompat.defaultDirectory),
          latin1Strings = optimizer.isEnabled(Optimization.Latin1SpillStrings)
        )
    else
      MemoryContext.NoOp

  /** Expand model references, plan, and run a query relation */
  def execute(r: Relation)(using ctx: Context): EngineResult =
    runQuery(r) { (op, memory) =>
      // Printed only when the debug log or a monitor reads it
      lazy val planText = op.explain()
      debug(ctx.hideSecrets(s"[physical plan]\n${planText}"))
      ctx.queryProgressMonitor.engineQueryStarted(planText, memory)
      EngineResult(op.schema, memory.drain(op))
    }

  /**
    * Run a query relation, holding only its first `keep` rows. The others are counted: up to
    * `countUpTo` rows (at least `keep`), where the query stops, or all of them when None
    */
  def executeHead(r: Relation, keep: Int, countUpTo: Option[Long])(using
      ctx: Context
  ): EngineResult = runQuery(r)(headOf(keep, countUpTo))

  /** The rows of `plan`, a plan made without a query text, as [[executeHead]] returns them */
  def executeHeadOf(plan: => Operator, keep: Int, countUpTo: Option[Long])(using
      ctx: Context
  ): EngineResult = runPlan(plan, null)(headOf(keep, countUpTo))

  private def headOf(keep: Int, countUpTo: Option[Long])(op: Operator, memory: MemoryContext)(using
      ctx: Context
  ): EngineResult =
    lazy val planText = op.explain()
    debug(ctx.hideSecrets(s"[physical plan]\n${planText}"))
    ctx.queryProgressMonitor.engineQueryStarted(planText, memory)
    val cap   = countUpTo.map(math.max(_, keep.toLong)).getOrElse(Long.MaxValue)
    val head  = Seq.newBuilder[Batch]
    var kept  = 0
    var count = 0L
    var b     = op.next()
    while b != null do
      memory.checkKilled()
      QueryToken.check()
      if kept < keep then
        val n = math.min(keep - kept, b.size)
        // A copy of these rows only, so that the batch's arrays can be collected
        val c = b.gather(Array.tabulate(n)(identity), n)
        memory.reserve(c)
        head += c
        kept += n
      count += b.size
      b =
        if count > cap then
          null
        else
          op.next()
    EngineResult(op.schema, head.result(), Some(math.min(count, cap)), hasMoreRows = count > cap)

  end headOf

  /**
    * Run a query relation for a reader that reads its rows after the query ends (the embedded
    * engine's cursors): up to `memoryBudgetBytes` of its output stays in memory, and the rest goes
    * to a spill file the result owns, under `directory` (by default the engine's spill folder). The
    * caller closes the result
    */
  def executeSpooled(r: Relation, memoryBudgetBytes: Long, directory: Option[String] = None)(using
      ctx: Context
  ): SpooledResult =
    var spooled: SpooledResult | Null = null
    try
      runQuery(r) { (op, memory) =>
        lazy val planText = op.explain()
        debug(ctx.hideSecrets(s"[physical plan]\n${planText}"))
        ctx.queryProgressMonitor.engineQueryStarted(planText, memory)
        val s = SpooledResult.drain(
          op.schema,
          () => op.next(),
          memory,
          memoryBudgetBytes,
          directory.orElse(spillDirectory).getOrElse(SpillCompat.defaultDirectory),
          latin1Strings = optimizer.isEnabled(Optimization.Latin1SpillStrings)
        )
        spooled = s
        s
      }
    catch
      // Closing the query's operators failed after its output was spooled
      case e: Throwable =>
        if spooled != null then
          spooled.nn.close()
        throw e

  /**
    * Run a query relation, handing its output to `consume` as it is produced: `consume` reads the
    * query's batches with the function it is given, which returns null after the last one, and the
    * query ends when `consume` returns. Used by readers that encode results while the query runs
    * (the server's native protocol)
    */
  def executeInto(r: Relation)(consume: (Schema, () => Batch | Null) => Unit)(using
      ctx: Context
  ): Unit = runQuery(r)(into(consume))

  /** Hand the rows of `plan`, a plan made without a query text, to `consume` as [[executeInto]] */
  def executeIntoOf(plan: => Operator)(consume: (Schema, () => Batch | Null) => Unit)(using
      ctx: Context
  ): Unit = runPlan(plan, null)(into(consume))

  private def into(
      consume: (Schema, () => Batch | Null) => Unit
  )(op: Operator, memory: MemoryContext)(using ctx: Context): Unit =
    lazy val planText = op.explain()
    debug(ctx.hideSecrets(s"[physical plan]\n${planText}"))
    ctx.queryProgressMonitor.engineQueryStarted(planText, memory)
    consume(op.schema, () => op.next())

  /**
    * Plan and start a query relation for a reader that pulls its batches one at a time (the
    * embedded engine's streaming cursors), returning once the first batch is ready. The query stays
    * open until its last batch, a failure, or [[EngineQueryStream.close]]
    */
  def openStream(r: Relation)(using ctx: Context): EngineQueryStream = asQuery {
    val group = TaskGroup.current
    val token = QueryToken.open()
    ctx.queryProgressMonitor.resources.foreach(r => token.resources = r)
    val memory = newQueryMemory()
    val op     =
      try
        QueryToken.resume(token) {
          MemoryContext.withCurrent(memory)(queryPlan(expanded(r)))
        }
      catch
        case e: Throwable =>
          token.abandon()
          memory.abandon()
          memory.close()
          throw QueryErrors.of(memory, e)
    lazy val planText = op.explain()
    debug(ctx.hideSecrets(s"[physical plan]\n${planText}"))
    ctx.queryProgressMonitor.engineQueryStarted(planText, memory)
    val stream = EngineQueryStream(
      op,
      memory,
      token,
      group,
      spillDirectory.getOrElse(SpillCompat.defaultDirectory),
      latin1Strings = optimizer.isEnabled(Optimization.Latin1SpillStrings)
    )
    stream.start()
    stream
  }

  /**
    * Plan `r` and pass its operators and memory context to `run`, as one query: what every caller
    * that runs a query (execute, benchmarks) goes through, so that a failed query leaves nothing
    * behind for later ones.
    *
    *   - The memory context opens before planning, which runs plan-time subqueries, and closes
    *     after `run` returns: the caller owns the result batches from then on.
    *   - On a failure, the query is marked failed before its operators close, so that its pool
    *     tasks stop at their next check (a morsel part, a reservation) instead of running to the
    *     end while closing waits for them ([[MemoryContext.abandon]]).
    *   - An `OutOfMemoryError` becomes RESOURCE_EXHAUSTED: by then the query's operators and rows
    *     are unreachable, so the heap is free again.
    */
  def runQuery[A](r: Relation)(run: (Operator, MemoryContext) => A)(using ctx: Context): A =
    runQuery(r, null)(run)

  // Runs a query as above, counting what its operators do in `profile` (null: not counted)
  private def runQuery[A](r: Relation, profile: QueryProfile)(run: (Operator, MemoryContext) => A)(
      using ctx: Context
  ): A = runPlan(queryPlan(expanded(r)), profile)(run)

  private def runPlan[A](plan: => Operator, profile: QueryProfile)(
      run: (Operator, MemoryContext) => A
  )(using ctx: Context): A = asQuery {
    val resources                         = ctx.queryProgressMonitor.resources
    def asToken(body: QueryToken => A): A =
      resources.fold(QueryToken.asQuery(body))(QueryToken.asCountedQuery(_)(body))
    asToken { token =>
      if profile != null then
        token.profile = profile
      ctx
        .queryProgressMonitor
        .engineProgressMillis
        .foreach(ms => token.progress = QueryProgress(ctx.queryProgressMonitor, ms))
      val memory = newQueryMemory()
      try
        try
          MemoryContext.withCurrent(memory) {
            val op =
              try
                plan
              catch
                case e: Throwable =>
                  token.abandon()
                  memory.abandon()
                  throw e
            try
              run(op, memory)
            catch
              case e: Throwable =>
                token.abandon()
                memory.abandon()
                throw e
            finally
              // Closing waits for the query's tasks, and runs after the token stopped them
              QueryToken.closing(token)(op.close())
          }
        finally
          resources.foreach(memory.addTo)
          memory.close()
      catch
        case e: Throwable =>
          throw QueryErrors.of(memory, e)
      end try
    }
  }

  /**
    * Run `body` (planning and running one query) as one query of the engine's task pool: with
    * `fair_task_scheduling`, its pool tasks form a [[TaskGroup]] scheduled fairly against other
    * queries' tasks (and its coordinator tasks too, with `fair_coordinators`). A query run inside
    * another one's `body` stays in its group
    */
  def asQuery[A](body: => A): A =
    if optimizer.isEnabled(Optimization.FairTaskScheduling) then
      TaskGroup.asQuery(
        fairCoordinators = optimizer.isEnabled(Optimization.FairCoordinators),
        lendsRemoteWaits = optimizer.isEnabled(Optimization.LendRemoteWaits)
      )(body)
    else
      body

  // Planning reads remote text files
  private def withPlanningMemory[A](body: => A): A =
    val memory = newQueryMemory()
    try MemoryContext.withCurrent(memory)(body)
    finally memory.close()

  /** The physical plan of a query */
  def explain(r: Relation)(using ctx: Context): String = asQuery {
    withPlanningMemory(physicalPlan(expanded(r)).explain())
  }

  /**
    * The physical plan of a query with the rows the planner expects of each operator, after where
    * it would run and why, if an accelerator chooses
    */
  def explainWithEstimates(r: Relation)(using ctx: Context): String = asQuery {
    QueryToken.asQuery { token =>
      token.profile = QueryProfile()
      withPlanningMemory {
        var placed = Option.empty[String]
        val asked  = ctx.queryProgressMonitor
        // Nothing runs, so the statement's own monitor hears of nothing
        val monitor =
          new QueryProgressMonitor:
            override def reportProgress(metric: QueryMetric): Unit  = {}
            override def history: Option[QueryHistory]              = asked.history
            override def engineQueryPlaced(placement: String): Unit = placed = Some(placement)
        val op = queryPlan(expanded(r))(using ctx.withQueryProgressMonitor(monitor))
        try placed.fold("")(p => s"Runs on ${p}\n") + op.explain()
        finally op.close()
      }
    }
  }

  /**
    * Run a query, drop its rows, and return its physical plan with the rows and the time of each
    * operator ([[OperatorStats]]) under a summary of the query's times and memory. It runs in this
    * process, without the accelerator
    */
  def explainAnalyze(r: Relation)(using ctx: Context): String =
    val profile = QueryProfile()
    val start   = System.nanoTime()
    noAccelerator().runQuery(r, profile) { (op, memory) =>
      val planned = System.nanoTime()
      var rows    = 0L
      var b       = op.next()
      while b != null do
        rows += b.size
        b = op.next()
      val done = System.nanoTime()
      profile.hasRun = true
      def ms(nanos: Long): String = f"${nanos / 1e6}%,.1f ms"
      // The estimates only shown aren't part of the query's planning
      val planning = planned - start - profile.estimateNanos
      val plan     = op.explain()
      val hidden   = profile.hiddenBusyNanos
      // Their plans are gone: only their results are in the plan
      val whilePlanning =
        if hidden == 0 then
          ""
        else
          f"Operators run while planning (subqueries, statistics), not shown below: ${ms(
              hidden
            )} " + f"(${hidden * 100.0 / profile.totalBusyNanos}%.1f%%)\n"
      f"""Returned ${rows}%,d rows in ${ms(planning + done - planned)}: planning ${ms(
          planning
        )}, execution ${ms(done - planned)}
         |Operator time ${ms(profile.totalBusyNanos)} on up to ${TaskRunner
          .default
          .parallelism} thread(s), peak memory ${memory.peakBytes / 1e6}%,.1f MB
         |""".stripMargin + whilePlanning + "\n" + plan
    }

  end explainAnalyze

  /**
    * Plan a query and return each stage, for tools that show how the engine plans it: the runtime
    * plan as bound, after the logical passes, the rules that fired, and the physical operators. The
    * operators are not run; [[EnginePlanStages.close]] releases them.
    */
  def planStages(r: Relation)(using ctx: Context): EnginePlanStages = asQuery {
    withPlanningMemory {
      val planner = Planner(catalog, DefaultResolver(), optimizer, accelerator)
      val op      = planner.plan(lowerShow(expanded(r)))
      EnginePlanStages(
        bound = planner.rootPlans.map(_.bound),
        optimized = planner.rootPlans.map(_.optimized),
        firedRules = planner.firedRules,
        physical = op
      )
    }
  }

end WvletEngine
