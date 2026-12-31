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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletEngineFunctionNames
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.engine.vector.Schema
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.api.Span
import wvlet.lang.model.RelationType
import wvlet.lang.model.plan.DefContext
import wvlet.lang.model.plan.ExtendDef
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.PartialQueryDef
import wvlet.lang.model.plan.TopLevelFunctionDef
import wvlet.lang.model.plan.TypeAlias
import wvlet.lang.model.plan.TypeDef
import wvlet.lang.model.plan.ValDef
import wvlet.lang.runner.CloseAll
import wvlet.lang.runner.PlanExecutor
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.ResultArrow
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.SpooledRows
import wvlet.lang.runner.StreamedRows
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Wvlet's columnar query engine embedded in the application process, the way an app embeds DuckDB
  * or SQLite: run Wvlet queries on files with no server, no database, and no SQL generation. Data
  * is managed with Wvlet statements, not API calls.
  *
  * {{{
  * val engine = WvletEmbed.open("data")
  * engine.query("model orders = { from 'orders.parquet' }")
  * val result = engine.query("from orders group by o_orderstatus agg _.count as n")
  * result.rows.foreach(println)
  * engine.close()
  * }}}
  *
  * An engine is one session, like a REPL: tables written by `save to` or `create table`, the
  * database chosen by `use`, and definitions (`model`, `type`, `val`, `def`) stay visible to later
  * queries. A later definition of a name replaces the earlier one, and a call that fails keeps none
  * of its definitions. Calls on one engine run one at a time; open an engine per thread to run
  * queries in parallel.
  *
  * @param baseDir
  *   the folder that relative file paths in queries (`from 'x.parquet'`) resolve against
  */
class WvletEmbed private (config: WvletEmbedConfig, history: Option[QueryHistory])
    extends AutoCloseable:
  val baseDir: String                  = config.baseDir
  private val profile: Option[Profile] = config.profile
  private val workEnv                  = WorkEnv(baseDir, logLevel = LogLevel.WARN)
  private val backend                  =
    profile match
      case Some(p) =>
        EmbedBackendCompat.forProfile(baseDir, workEnv, p)
      case None =>
        EmbedBackend.planExecutor(baseDir, workEnv, Profile("embedded", Nil))

  private val session  = backend.session
  private val executor = backend.executor

  // Compiles against the session's catalog, so saved tables are typed at compile time
  private val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = DBType.Wvlet)
        .withTypeRemoteFiles(true)
    )
    c.setDefaultCatalog(session.catalog)
    c.setDefaultSchema(WvletEmbed.schemaName)
    c

  backend.configure(compiler, compileWithDefinitions)

  private def compileWithDefinitions(unit: CompilationUnit): CompileResult = compiler
    .compileMultipleUnits(functions.values.toList ++ definitions.values.toList, unit)

  private var closed = false

  // The thread running the current call, so cancel() interrupts it and no other
  private val cancelLock                   = Object()
  private var runningThread: Thread | Null = null
  private var interruptedByCancel          = false
  private var closing                      = false

  @volatile
  private var resultMemoryBytes: Long = WvletEmbed.resultMemoryBytes

  @volatile
  private var resultSpillDirectory: Option[String] = None

  private[lang] def setResultSpill(memoryBytes: Long, directory: Option[String]): Unit =
    resultMemoryBytes = memoryBytes
    resultSpillDirectory = directory

  // Streamed results not closed yet; another call spools them first. Guarded by the engine's lock
  private val openStreams = mutable.LinkedHashSet.empty[StreamedRows]

  // Cursors not closed yet, closed with the engine. Guarded by itself, not the engine's lock, so
  // that closing a cursor never waits for a running query
  private val openCursors = mutable.Set.empty[WvletEmbedCursor]

  // One unit per definition kept from earlier calls, keyed by kind and name
  private val definitions = mutable.LinkedHashMap.empty[String, CompilationUnit]

  private def checkOpen(): Unit =
    if closed then
      throw StatusCode.INVALID_ARGUMENT.newException("The embedded engine is already closed")

  /** Names of the tables saved by queries */
  def tableNames: Seq[String] = synchronized(session.tableNames)

  // The declarations of the user-defined functions registered on this engine, by name
  private val functions = mutable.LinkedHashMap.empty[String, CompilationUnit]

  /**
    * Register a user-defined function, so that later queries call it: a scalar function as
    * `f(args)`, a table function as `apply f(args)`. A function of the same name is replaced. It
    * runs in this process, on the engine's threads, once per batch of rows.
    *
    * @throws WvletLangException
    *   PERMISSION_DENIED when user-defined functions are disabled in this process
    *   ([[wvlet.lang.compiler.udf.UdfPolicy]]), INVALID_ARGUMENT for an invalid name or type, or a
    *   name of a built-in function
    */
  def registerFunction(f: UserFunction): Unit = synchronized {
    checkOpen()
    UdfPolicy.checkEnabled(f.name)
    UserFunction.validate(f)
    if WvletEngineFunctionNames.names.contains(f.name.toLowerCase) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Function ${f.name} is a built-in function: register it under another name")
    functions.remove(f.name).foreach(compiler.releaseUnit)
    val declared = CompilationUnit.ofHostFunctions(f.declaration)
    functions(f.name) = declared
    typeUsersAgain(Seq(declared))
    session.engine.catalog.registerFunction(f)
    backend.clearPlans()
  }

  /** Remove a user-defined function registered with [[registerFunction]]; nothing if none */
  def unregisterFunction(name: String): Unit = synchronized {
    checkOpen()
    functions
      .remove(name)
      .foreach { declared =>
        compiler.releaseUnit(declared)
        typeUsersAgain(Seq(declared))
      }
    session.engine.catalog.dropFunction(name)
    backend.clearPlans()
  }

  /** Names of the registered user-defined functions */
  def functionNames: Seq[String] = synchronized(functions.keys.toSeq)

  /**
    * Compile and run Wvlet statements. Statements run in order (`save to`, `create table`, and
    * `test` included), and the rows of the last query are returned; text with no query (e.g. only
    * `save to`) gives an empty result.
    *
    * @throws WvletLangException
    *   when the query fails to compile, a statement fails, or a `test` assertion fails. The
    *   exception carries a status code and the source location
    */
  def query(text: String): WvletEmbedResult = query(text, QueryLanguage.Wvlet)

  /**
    * Compile and run statements written in `language`. SQL statements see the definitions of
    * earlier Wvlet calls and the saved tables, but keep no definitions of their own. With
    * [[QueryLanguage.Auto]], the language is detected by parsing, as [[QueryLanguage.Auto]]
    * describes.
    *
    * @throws WvletLangException
    *   as [[query]] does
    */
  def query(text: String, language: QueryLanguage): WvletEmbedResult = query(
    text,
    WvletQueryOptions(language = language)
  )

  /**
    * [[query]] that fails with `QUERY_CANCELLED` before running when `cancelled` holds once the
    * call can be cancelled, for a caller that asked to cancel it before [[cancel]] could reach it
    */
  private[lang] def query(
      text: String,
      language: QueryLanguage,
      cancelled: () => Boolean
  ): WvletEmbedResult = queryAll(BoundQuery.of(text, language), cancelled)

  /** Run a query that the user didn't write, which the query history leaves out */
  private[lang] def queryUnrecorded(q: BoundQuery, cancelled: () => Boolean): WvletEmbedResult = q
    .locatingErrors(execute(q.text, q.language, WvletEmbed.allInMemory, cancelled).toResult)

  private def queryAll(q: BoundQuery, cancelled: () => Boolean): WvletEmbedResult =
    recorded(q)(execute(q.text, q.language, WvletEmbed.allInMemory, cancelled)).toResult

  /**
    * Compile and run Wvlet statements whose `?` parameters take the values of `params`, in order. A
    * value is bound as a typed literal, never as query text. [[WvletQueryOptions]] lists the types
    *
    * @throws WvletLangException
    *   as [[query]] does, and INVALID_ARGUMENT when the number of values differs from the number of
    *   parameters
    */
  def query(text: String, params: Seq[Any]): WvletEmbedResult = query(
    text,
    WvletQueryOptions(params = params)
  )

  /** [[query]] with parameters, for Java. Use `Arrays.asList` for a list with a null */
  def query(text: String, params: java.util.List[?]): WvletEmbedResult = query(
    text,
    WvletQueryOptions().withParams(params)
  )

  /**
    * [[query]] with options
    *
    * @throws WvletLangException
    *   as [[query]] does
    */
  def query(text: String, options: WvletQueryOptions): WvletEmbedResult =
    if options.maxRows > 0 || options.stream then
      openQuery(text, options).toResult
    else
      queryAll(bound(text, options), () => false)

  private def bound(text: String, options: WvletQueryOptions): BoundQuery =
    if options.params.isEmpty then
      BoundQuery.of(text, options.language)
    else
      val startedAt = System.currentTimeMillis()
      try
        QueryParameters.bind(text, options.params, options.language)
      catch
        case e: WvletLangException =>
          val q = BoundQuery
            .of(text, options.language)
            .copy(valueTexts = QueryParameters.valueTexts(options.params))
          history.foreach(record(_, q, startedAt, 0L, None, Some(e)))
          throw e

  /** Run `body`, the call for `q`, and add it to the query history when it ends */
  private def recorded(q: BoundQuery)(body: => WvletEmbedCursor): WvletEmbedCursor =
    history match
      case None =>
        q.locatingErrors(body)
      case Some(h) =>
        val startedAt                                                 = System.currentTimeMillis()
        val startedNanos                                              = System.nanoTime()
        def end(rows: Option[Long], failure: Option[Throwable]): Unit = record(
          h,
          q,
          startedAt,
          (System.nanoTime() - startedNanos) / 1000000L,
          rows,
          failure
        )
        try
          val version = definitionVersion
          val cursor  = q.locatingErrors(body)
          if definitionVersion != version then
            definitionValues.add(q.valueTexts)
          if cursor.isStreaming then
            cursor.onEnd(end)
          else
            end(cursor.rowCount, None)
          cursor
        catch
          case e: Throwable =>
            end(None, Some(e))
            throw e

  // Changes when a call keeps a definition
  @volatile
  private var definitionVersion = 0

  // A definition keeps its parameters' values, which the errors of later calls may quote
  private val definitionValues = RecentTexts(1000)

  private def record(
      h: QueryHistory,
      q: BoundQuery,
      startedAt: Long,
      durationMillis: Long,
      rows: Option[Long],
      failure: Option[Throwable]
  ): Unit =
    try
      h.record(
        QueryRecord.of(
          q.original,
          (
            q.valueTexts ++ (
              if failure.isEmpty then
                Nil
              else
                definitionValues.texts
            )
          ).distinct,
          q.language,
          config.client,
          config.database,
          startedAt,
          durationMillis,
          rows,
          failure
        )
      )
    catch
      // Recording never fails a query
      case NonFatal(_) =>
        ()

  /**
    * Compile and run statements as [[query]] does, returning the rows of the last query as a
    * cursor. Up to [[WvletEmbed.resultMemoryBytes]] of the result is held in memory, and the rest
    * in a temporary file that [[WvletEmbedCursor.close]] deletes (only in memory on Scala.js).
    *
    * @param maxRows
    *   the most rows to return, when positive: the query keeps only these, so nothing goes to disk
    * @param stream
    *   return once the last query's first rows are ready, and pull the rest from the running query
    *   as the cursor is read. An error can then come from a read. The next call of this engine for
    *   another query first moves the remaining rows to memory and disk. Queries with `test` or
    *   `debug` and a positive `maxRows` don't stream
    * @throws WvletLangException
    *   as [[query]] does
    */
  def openQuery(
      text: String,
      language: QueryLanguage = QueryLanguage.Wvlet,
      maxRows: Int = 0,
      stream: Boolean = false
  ): WvletEmbedCursor = openQuery(text, language, maxRows, stream, () => false)

  /**
    * [[openQuery]] with options
    *
    * @throws WvletLangException
    *   as [[query]] does
    */
  def openQuery(text: String, options: WvletQueryOptions): WvletEmbedCursor = openQuery(
    bound(text, options),
    options.maxRows,
    options.stream,
    () => false
  )

  /** [[openQuery]] that fails before running when `cancelled` holds, as [[query]] does */
  private[lang] def openQuery(
      text: String,
      language: QueryLanguage,
      maxRows: Int,
      stream: Boolean,
      cancelled: () => Boolean
  ): WvletEmbedCursor = openQuery(BoundQuery.of(text, language), maxRows, stream, cancelled)

  private[lang] def openQuery(
      q: BoundQuery,
      maxRows: Int,
      stream: Boolean,
      cancelled: () => Boolean
  ): WvletEmbedCursor =
    val output =
      if maxRows > 0 then
        PlanExecutor.FinalQueryOutput.Head(maxRows)
      else if stream && backend.streams then
        PlanExecutor.FinalQueryOutput.Streamed
      else
        PlanExecutor.FinalQueryOutput.Spooled(resultMemoryBytes, resultSpillDirectory)
    recorded(q)(execute(q.text, q.language, output, cancelled))

  /**
    * Compile and run statements as [[query]] does, passing the rows of the last query to `emit` as
    * Apache Arrow: each call gets a self-contained Arrow IPC stream (schema, record batches, and
    * the end-of-stream marker) and its row count. `emit` is called at least once, so an empty
    * result has its schema. Types are listed in [[wvlet.lang.runner.ResultArrow]]. An exception of
    * `emit` stops the reading and is thrown
    *
    * @throws WvletLangException
    *   as [[query]] does
    */
  def queryArrow(text: String, language: QueryLanguage = QueryLanguage.Wvlet)(
      emit: (Array[Byte], Long) => Unit
  ): Unit = queryArrow(text, WvletQueryOptions(language = language))(emit)

  /**
    * [[queryArrow]] with options
    *
    * @throws WvletLangException
    *   as [[query]] does
    */
  def queryArrow(text: String, options: WvletQueryOptions)(
      emit: (Array[Byte], Long) => Unit
  ): Unit =
    // A streaming cursor has only rows, no Arrow batches
    val cursor = openQuery(text, options.withStream(false))
    try cursor.writeArrow(emit)
    finally cursor.close()

  // The statements a program would write itself. The alias is the folder's name when it can be one
  private def openDatabase(path: String): Unit =
    if path.isBlank || path == WvletEngineSession.MemoryPath then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "database must be a folder or an object-store URI. Leave it out to keep tables in memory"
        )
    // `memory` is the catalog of the tables in memory
    val taken = (
      Seq("memory", EmbedBackend.engineConfig.name) ++
        profile.toSeq.flatMap(EmbedBackend.withEngine(_).connectors.map(_.name))
    ).map(_.toLowerCase).toSet
    val alias = (
      WvletParser.databaseAliasOf(path).iterator ++ Iterator("db") ++
        Iterator.from(1).map(i => s"db${i}")
    ).find(a => !taken.contains(a.toLowerCase) && session.canBeDatabaseAlias(a)).get
    try
      val text = s"create database ? as ${alias} if not exists\nuse database ${alias}"
      queryUnrecorded(QueryParameters.bind(text, Seq(path), QueryLanguage.Wvlet), () => false)
    catch
      case e: WvletLangException =>
        throw e
      case NonFatal(e) =>
        // Such as a file at the path. Scala Native's I/O errors may have no message
        val reason = Option(e.getMessage).getOrElse(e.getClass.getSimpleName)
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Can't open the database at '${path}': ${reason}", e)

  end openDatabase

  private def execute(
      text: String,
      language: QueryLanguage,
      output: PlanExecutor.FinalQueryOutput,
      cancelled: () => Boolean
  ): WvletEmbedCursor = call(cancelled, spoolStreams = true)(run(text, language, output))

  /**
    * Run `body` as a call of the engine, which [[cancel]] interrupts. With `spoolStreams`, open
    * streamed results first move their remaining rows to memory and disk, outside the call's cancel
    */
  private def call[A](cancelled: () => Boolean, spoolStreams: Boolean)(body: => A): A =
    synchronized {
      checkOpen()
      if spoolStreams then
        spoolOpenStreams()
      cancelLock.synchronized {
        if closing then
          checkOpen()
          throw StatusCode.INVALID_ARGUMENT.newException("The embedded engine is closing")
        if cancelled() then
          throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
        runningThread = Thread.currentThread()
      }
      try body
      finally cancelLock.synchronized {
          runningThread = null
          // A cancel landing after the call finished leaves no interrupt behind for the caller
          if interruptedByCancel then
            interruptedByCancel = false
            Thread.interrupted()
        }
    }

  /**
    * Move the remaining rows of open streamed results to memory and disk (closing cancelled ones),
    * before another query runs. A caller with a query timeout calls this before starting its timer
    */
  private[lang] def spoolOpenStreams(): Unit = synchronized {
    openStreams
      .toList
      .foreach { s =>
        if s.isCancelled then
          closeStream(s)
        else
          s.spool(resultMemoryBytes, resultSpillDirectory)
      }
    openStreams.clear()
  }

  private def closeStream(s: StreamedRows): Unit = synchronized {
    openStreams -= s
    s.close()
  }

  /**
    * Stop the call running on another thread, which then fails with `QUERY_CANCELLED`. Does nothing
    * when no call runs. Statements that already ran keep their effects
    */
  def cancel(): Unit = cancelLock.synchronized {
    val t = runningThread
    if t != null && !(t eq Thread.currentThread()) then
      interruptedByCancel = true
      t.interrupt()
  }

  private def run(
      text: String,
      language: QueryLanguage,
      output: PlanExecutor.FinalQueryOutput
  ): WvletEmbedCursor =
    val cached =
      if language == QueryLanguage.Wvlet then
        backend.cachedUnitOf(text)
      else
        None
    cached match
      case Some((unit, rootContext)) =>
        rootContext.global.setContextUnit(Some(unit))
        try
          val ctx = rootContext
            .global
            .getContextOf(unit)
            .withDebugRun(true)
            .newContext(Symbol.NoSymbol)
          executeUnit(unit, ctx, output)
        finally
          executor.setFinalQueryOutput(PlanExecutor.FinalQueryOutput.Display)
          compiler.releaseUnit(unit)
      case None =>
        compileAndRun(text, language, output)

  private def compileAndRun(
      text: String,
      language: QueryLanguage,
      output: PlanExecutor.FinalQueryOutput
  ): WvletEmbedCursor =
    val (parsed, plan) = WvletEmbed.parse(text, language)
    val newDefs        =
      if parsed.sourceFile.isSQL then
        Nil
      else
        WvletEmbed.definitionsOf(plan, text)
    val replaced = newDefs.flatMap(d => definitions.remove(d.key).map(d.key -> _))
    // Released before compiling, so the new definitions take effect within this call too
    replaced.foreach((_, u) => compiler.releaseUnit(u))
    val newUnits = newDefs.map(d => CompilationUnit.fromWvletString(d.text))
    typeUsersAgain(newUnits)
    val earlier = replaced.toMap.flatMap((k, u) => WvletEmbed.definitionIn(u).map(k -> _))
    val kept    = newDefs.map(d => earlier.get(d.key).fold(d)(d.over))
    // The variants of a `def` must be in one unit, so the earlier ones follow the text of the call
    val otherVariants = kept
      .zip(newDefs)
      .flatMap((k, d) => k.variants.dropRight(d.variants.size).map(_._2))
    val unit =
      if otherVariants.isEmpty then
        parsed
      else
        WvletEmbed.parse((text +: otherVariants).mkString("\n"), language)._1
    try
      val compileResult = compileWithDefinitions(unit)
      // A broken earlier definition fails only the queries that use it
      compileResult.reportErrorsInContextUnit
      backend.remember(Option.when(!unit.sourceFile.isSQL)(text), unit, compileResult.context)
      // The cache compiles another unit to check how literals bind
      compileResult.context.global.setContextUnit(Some(unit))
      val ctx = compileResult
        .context
        .global
        .getContextOf(unit)
        .withDebugRun(true)
        .newContext(Symbol.NoSymbol)
      try
        executeUnit(
          unit,
          ctx,
          output,
          onSuccess =
            () =>
              kept.foreach { d =>
                definitions(d.key) = CompilationUnit.fromWvletString(d.text)
                definitionVersion += 1
              }
              updateViews(compileResult.typedPlans)
        )
      catch
        case e: WvletLangException if e.sourceLocation.position.isEmpty =>
          throw SourceLocator
            .placeOf(e, unit, unit.unresolvedPlan, ctx.global.getAllCompilationUnits)
            // Not in a definition of an earlier call, which the caller can't tell from this text
            .filter(_.path == unit.sourceFile.relativeFilePath)
            .map(place =>
              e.statusCode
                .newException(e.getMessage.stripPrefix(s"[${e.statusCode.name}] "), place)
                .copy(cause = e)
            )
            .getOrElse(e)
    catch
      case e: Throwable =>
        replaced.foreach((key, u) =>
          definitions(key) = CompilationUnit.fromWvletString(u.sourceFile.getContentAsString)
        )
        typeUsersAgain(newUnits)
        throw e
    finally
      executor.setFinalQueryOutput(PlanExecutor.FinalQueryOutput.Display)
      compiler.releaseUnit(unit)
    end try

  end compileAndRun

  // A model is typed with the definitions it uses, so with new ones the next compile types it again
  private def typeUsersAgain(newDefinitions: Seq[CompilationUnit]): Unit =
    val held  = definitions.values.toList
    val users = newDefinitions.flatMap(d => compiler.usersOf(d, held)).toSet
    definitions.mapValuesInPlace { (_, u) =>
      if users.contains(u) then
        compiler.releaseUnit(u)
        CompilationUnit.fromWvletString(u.sourceFile.getContentAsString)
      else
        u
    }

  /**
    * Execute a compiled unit and return the cursor of its last query. `onSuccess` runs once every
    * statement succeeded, before the cursor is made
    */
  private def executeUnit(
      unit: CompilationUnit,
      ctx: Context,
      output: PlanExecutor.FinalQueryOutput,
      onSuccess: () => Unit = () => ()
  ): WvletEmbedCursor =
    val result =
      try
        executor.setFinalQueryOutput(output).execute(ExecutionPlanner.plan(unit, ctx), ctx)
      catch
        case e: Throwable =>
          executor.takeSpooled().foreach(_.close())
          throw e
    val spooled = executor.takeSpooled()
    val last    = WvletEmbed.lastTable(result)
    spooled.filterNot(s => last.exists(_ eq s)).foreach(_.close())
    try
      WvletEmbed.firstError(result).foreach(throw _)
      onSuccess()
      cursorOf(
        (last, output) match
          // A test read every row
          case (Some(t: TableRows), PlanExecutor.FinalQueryOutput.Head(n)) =>
            Some(t.take(n))
          case _ =>
            last
      )
    catch
      case e: Throwable =>
        spooled.foreach(_.close())
        throw e

  end executeUnit

  private def cursorOf(rows: Option[QueryResult]): WvletEmbedCursor =
    rows match
      case Some(s: StreamedRows) =>
        val columns                            = WvletEmbed.columnsOf(s.schema)
        var cursorRef: WvletEmbedCursor | Null = null
        val batches                            = Iterator
          .continually(
            cursorRef
              .nn
              .guardPull(cancelled => call(cancelled, spoolStreams = false)(s.nextBatch()))
          )
          .takeWhile(_ != null)
          .flatMap(_.nn)
        // A cancel between reads also stops the rows of the batch being read
        def checkCancelled(): Unit =
          if s.isCancelled then
            closeStream(s)
            throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
        lazy val cursor: WvletEmbedCursor = WvletEmbedCursor(
          columns,
          new Iterator[IndexedSeq[Any]]:
            def hasNext: Boolean =
              checkCancelled()
              batches.hasNext
            def next(): IndexedSeq[Any] =
              checkCancelled()
              batches.next()
          ,
          () =>
            openCursors.synchronized(openCursors -= cursor)
            closeStream(s)
          ,
          () => s.cancel(),
          isStreaming = true
        )
        cursorRef = cursor
        openStreams += s
        openCursors.synchronized(openCursors += cursor)
        cursor
      case Some(s: SpooledRows) =>
        val columns                       = WvletEmbed.columnsOf(s.schema)
        lazy val cursor: WvletEmbedCursor = WvletEmbedCursor(
          columns,
          s.rows,
          () =>
            openCursors.synchronized(openCursors -= cursor)
            s.close()
          ,
          arrowWriter = s.writeArrow(WvletEmbed.arrowBatchBytes, _),
          rowCount = Some(s.rowCount)
        )
        openCursors.synchronized(openCursors += cursor)
        cursor
      case Some(t: TableRows) =>
        val r = WvletEmbedResult.fromTableRows(t)
        WvletEmbedCursor(
          r.columns,
          r.rows.iterator,
          () => (),
          arrowWriter = ResultArrow.encodeRows(t, WvletEmbed.arrowBatchBytes, _),
          rowCount = Some(r.rows.size.toLong)
        )
      case _ =>
        WvletEmbedCursor(
          IndexedSeq.empty,
          Iterator.empty,
          () => (),
          arrowWriter =
            ResultArrow.encodeBatches(
              Schema(IndexedSeq.empty),
              Iterator.empty,
              WvletEmbed.arrowBatchBytes,
              _
            )
        )

  // Column names and Wvlet type names of the kept models, listed as views in information_schema
  private val modelColumns = mutable.LinkedHashMap.empty[String, Seq[(String, String)]]

  private def updateViews(typedPlans: List[LogicalPlan]): Unit =
    typedPlans.foreach { plan =>
      val (pkg, statements) =
        plan match
          case p: PackageDef if p.name.nonEmpty =>
            (s"${p.name.fullName}.", p.statements)
          case p: PackageDef =>
            ("", p.statements)
          case other =>
            ("", List(other))
      statements.foreach {
        case m: ModelDef if m.params.isEmpty =>
          modelColumns(s"${pkg}${m.name.fullName}") = m
            .relationType
            .fields
            .map(f => f.name.name -> f.dataType.wvExpr)
        case _ =>
      }
    }
    val kept = definitions
      .keySet
      .collect {
        case k if k.startsWith("model:") =>
          k.stripPrefix("model:")
      }
    modelColumns.filterInPlace((name, _) => kept.contains(name))
    session.engine.catalog.setViews(modelColumns.toSeq)

  /** Release the engine, cancelling a call running on another thread. Later calls fail */
  override def close(): Unit =
    // Calls waiting for the engine fail rather than run before it closes
    cancelLock.synchronized {
      closing = true
    }
    cancel()
    closeEngine()
    history.foreach(_.flush())

  private def closeEngine(): Unit = synchronized {
    if !closed then
      closed = true
      CloseAll((openCursors.synchronized(openCursors.toList) :+ backend)*)
  }

  /** The number of statements that ran a cached plan */
  private[lang] def cachedPlanHits: Long = synchronized(backend.cachedPlanHits)

end WvletEmbed

object WvletEmbed:
  /**
    * The bytes of a result held in memory by [[WvletEmbed.openQuery]], in the engine's columnar
    * form; the rest of the rows go to a temporary file
    */
  val resultMemoryBytes: Long = 64L << 20

  /** The size at which [[WvletEmbed.queryArrow]] ends an Arrow IPC stream and starts the next */
  private val arrowBatchBytes: Long = 16L << 20

  private[lang] val otherQueryRows = 100

  private val allInMemory = PlanExecutor.FinalQueryOutput.Spooled(Long.MaxValue)

  /** The schema registered tables belong to */
  val schemaName: String = "main"

  /** Open an engine that resolves relative paths against the current folder */
  def open(): WvletEmbed = open(".")

  /** Open an engine that resolves relative paths against `baseDir` */
  def open(baseDir: String): WvletEmbed = open(WvletEmbedConfig(baseDir))

  /**
    * Open an engine that also reaches the connectors of `profile`, as `<connector>.<table>` and
    * with `use <connector>`: on the JVM, OLTP tables (`type: oltp`) and other connector types. The
    * in-process engine stays the default engine, unless the profile's default engine is one
    */
  def open(baseDir: String, profile: Profile): WvletEmbed = open(
    WvletEmbedConfig(baseDir).withProfile(profile)
  )

  /**
    * Open an engine with options, such as a database to keep tables in
    *
    * {{{
    * val engine = WvletEmbed.open(WvletEmbedConfig().withDatabase("data/mydb"))
    * engine.query("from [[1, 'apple'], [2, 'pear']] as t(id, name) save to items")
    * engine.query("from items where name = ?", Seq("pear")).rows
    * }}}
    *
    * @throws WvletLangException
    *   when the database can't be opened or created
    */
  def open(config: WvletEmbedConfig): WvletEmbed = open(
    config,
    if config.history then
      QueryHistory.ofUser
    else
      None
  )

  private[lang] def open(config: WvletEmbedConfig, history: Option[QueryHistory]): WvletEmbed =
    val engine = new WvletEmbed(config, history)
    try
      config.database.foreach(engine.openDatabase)
      engine
    catch
      case e: Throwable =>
        engine.close()
        throw e

  // Keywords that start Wvlet statements and no SQL statement
  private val wvletOnlyKeywords = Set(
    "from",
    "model",
    "val",
    "def",
    "type",
    "import",
    "package",
    "flow",
    "test",
    "debug",
    "extend",
    "partial",
    "agg",
    "transaction"
  )

  /**
    * Whether `text`'s first keyword starts only Wvlet statements: the language whose syntax error
    * to report when neither parser accepts the text. Keywords are matched case-sensitively, as the
    * Wvlet parser does
    */
  private[embedded] def looksLikeWvlet(text: String): Boolean =
    // Skip blank lines, `--` comments, and `---` doc comment blocks
    var inDoc = false
    val body  = text
      .linesIterator
      .map(_.trim)
      .dropWhile { l =>
        if l == "---" then
          inDoc = !inDoc
          true
        else
          inDoc || l.isEmpty || l.startsWith("--")
      }
      .mkString(" ")
    val keyword = body.takeWhile(c => c.isLetter || c == '_')
    wvletOnlyKeywords.contains(keyword)

  private def statementCount(plan: LogicalPlan): Int =
    plan match
      case p: PackageDef =>
        p.statements.size
      case _ =>
        1

  /**
    * Parse `text` in `language`. For [[QueryLanguage.Auto]], text only one parser accepts is in
    * that language. Text both accept is Wvlet (e.g. `select 1`, or `select s"${x}"`, which SQL
    * reads differently), unless the Wvlet parser splits it into more statements: lowercase `select
    * a from t` is one SQL query, but `select a` and `from t` in Wvlet
    */
  private[embedded] def parse(
      text: String,
      language: QueryLanguage
  ): (CompilationUnit, LogicalPlan) =
    def parseAs(unit: CompilationUnit) = (unit, ParserPhase.parseOnly(unit, isContextUnit = false))
    def attempt(unit: CompilationUnit) =
      try
        Right(parseAs(unit))
      catch
        case e: WvletLangException =>
          Left(e)
        // An unchecked parser failure on the other language's text is a rejection too
        case NonFatal(e) =>
          Left(StatusCode.SYNTAX_ERROR.newException(Option(e.getMessage).getOrElse(e.toString), e))
    language match
      case QueryLanguage.Wvlet =>
        parseAs(CompilationUnit.fromWvletString(text))
      case QueryLanguage.Sql =>
        parseAs(CompilationUnit.fromSqlString(text))
      case QueryLanguage.Auto =>
        (
          attempt(CompilationUnit.fromSqlString(text)),
          attempt(CompilationUnit.fromWvletString(text))
        ) match
          case (Right(sql), Right(wv)) if statementCount(wv._2) > statementCount(sql._2) =>
            sql
          case (_, Right(wv)) =>
            wv
          case (Right(sql), _) =>
            sql
          case (Left(sqlError), Left(wvletError)) =>
            throw (
              if looksLikeWvlet(text) then
                wvletError
              else
                sqlError
            )

  end parse

  // Statement results nest in lists and plan results; walk them in statement order
  private def flatten(r: QueryResult): Seq[QueryResult] =
    r match
      case l: QueryResultList =>
        l.list.flatMap(flatten)
      case p: PlanResult =>
        flatten(p.result)
      case other =>
        Seq(other)

  private def firstError(r: QueryResult): Option[Throwable] = flatten(r)
    .flatMap(_.getError)
    .headOption
    .map {
      case e: WvletLangException =>
        e
      case e =>
        StatusCode.INTERNAL_ERROR.newException(Option(e.getMessage).getOrElse(e.toString), e)
    }

  /**
    * The definitions of one name that the engine keeps for later calls. A `def` may have several: a
    * variant for each engine (`in trino`), and overloads
    *
    * @param variants
    *   the engines and the source text of each
    */
  private case class KeptDefinition(
      key: String,
      header: String,
      variants: Seq[(Set[String], String)]
  ):
    def text: String = header + variants.map(_._2).mkString("\n")

    /** With the variants of an earlier call for engines that this one doesn't define first */
    def over(earlier: KeptDefinition): KeptDefinition =
      val engines = variants.map(_._1).toSet
      copy(variants = earlier.variants.filterNot(v => engines.contains(v._1)) ++ variants)

  private def definitionIn(unit: CompilationUnit): Option[KeptDefinition] =
    val text = unit.sourceFile.getContentAsString
    definitionsOf(parse(text, QueryLanguage.Wvlet)._2, text).headOption

  /**
    * The definitions of a parsed text that the engine keeps for later calls. Queries, other
    * statements, and imports (which apply to their own text only) are not kept. A definition in a
    * `package` keeps its package. Of several definitions of one name, only a `def` keeps all
    */
  private def definitionsOf(plan: LogicalPlan, text: String): Seq[KeptDefinition] =
    val (pkg, statements) =
      plan match
        case p: PackageDef if p.name.nonEmpty =>
          (s"${p.name.fullName}.", p.statements)
        case p: PackageDef =>
          ("", p.statements)
        case other =>
          ("", List(other))
    val header =
      if pkg.isEmpty then
        ""
      else
        s"package ${pkg.stripSuffix(".")}\n"
    def entry(
        kind: String,
        name: String,
        span: Span,
        contexts: List[DefContext] = Nil
    ): KeptDefinition = KeptDefinition(
      s"${kind}:${pkg}${name}",
      header,
      Seq(
        contexts.map(_.contextType.fullName.toLowerCase).toSet ->
          text.substring(span.start, span.end)
      )
    )
    val all = statements.collect {
      case m: ModelDef =>
        entry("model", m.name.fullName, m.span)
      case t: TypeDef =>
        entry("type", t.name.name, t.span)
      case a: TypeAlias =>
        entry("type", a.alias.fullName, a.span)
      case e: ExtendDef =>
        entry("extend", s"${e.name.fullName}:${e.traitName.fullName}", e.span)
      case v: ValDef =>
        entry("val", v.name.name, v.span)
      case f: TopLevelFunctionDef =>
        entry("def", f.functionDef.name.name, f.span, f.functionDef.defContexts)
      case d: PartialQueryDef =>
        entry("def", d.name.name, d.span, d.defContexts)
      case f: FlowDef =>
        entry("flow", f.name.name, f.span)
    }
    all
      .groupBy(_.key)
      .toSeq
      .map { (key, defs) =>
        if key.startsWith("def:") then
          defs.head.copy(variants = defs.flatMap(_.variants))
        else
          defs.last
      }
      .sortBy(d => all.indexWhere(_.key == d.key))

  end definitionsOf

  private def lastTable(r: QueryResult): Option[QueryResult] =
    flatten(r)
      .collect {
        case t: TableRows =>
          t
        case s: SpooledRows =>
          s
        case s: StreamedRows =>
          s
      }
      .lastOption

  private[embedded] def columnsOf(schema: RelationType): IndexedSeq[WvletEmbedColumn] =
    schema.fields.map(f => WvletEmbedColumn(f.name.name, f.dataType.wvExpr)).toIndexedSeq

end WvletEmbed
