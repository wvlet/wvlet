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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.compiler.pipeline.IncrementalBuild
import wvlet.lang.compiler.pipeline.IncrementalModel
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.pipeline.ModelBuildPlanner
import wvlet.lang.compiler.pipeline.ModelBuildSpec
import wvlet.lang.compiler.pipeline.ModelKeys
import wvlet.lang.compiler.pipeline.ModelOrder
import wvlet.lang.compiler.pipeline.ModelGraph
import wvlet.lang.compiler.pipeline.ModelTest
import wvlet.lang.compiler.pipeline.ModelTests
import wvlet.lang.api.Span
import wvlet.lang.compiler.Name
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.StageDef
import wvlet.lang.compiler.typer.ColumnNotFound
import wvlet.lang.compiler.udf.UdfCalls
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogSupport

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * The models of a work folder, planned for `wvlet build`. Shared by the JVM build (which runs the
  * flow on the flow executor) and the sequential [[ModelBuilder]] of the npm and Native CLIs
  *
  * @param unit
  *   The compilation unit the build flow runs in
  * @param graph
  *   Dependency graph of the materialized models
  * @param selected
  *   Selected models in build order
  * @param flow
  *   The build flow: one stage per selected model
  * @param unitOf
  *   The compilation unit that defines each model
  * @param typesFiles
  *   Whether the in-process engine types the files that the models read
  * @param tests
  *   The data tests to run on the built rows
  * @param columnErrors
  *   The models and tests that read a column their input doesn't have, in a plan that keeps these
  *   errors for a preview
  */
case class ModelBuildPlan(
    unit: CompilationUnit,
    compileResult: CompileResult,
    graph: ModelGraph,
    selected: List[BuildModel],
    flow: FlowDef,
    unitOf: Map[String, CompilationUnit],
    typesFiles: Boolean,
    tests: List[ModelTest] = Nil,
    columnErrors: List[ModelColumnError] = Nil
):
  private lazy val gates: Map[String, List[ModelTest]] = ModelTests.gates(tests, graph, selected)

  /** The tests that must pass before a model is built */
  def gatesOf(m: BuildModel): List[ModelTest] = gates.getOrElse(m.name, Nil)

  /**
    * The selected models in build order, each followed by the tests that have all their models by
    * then. The models that wait for a test come after it
    */
  lazy val steps: List[BuildModel | ModelTest] =
    val order          = selected.map(_.name).zipWithIndex.toMap
    val (first, later) = tests
      .map(t => t -> t.upstreams.flatMap(m => order.get(m.name)).maxOption)
      .partition(_._2.isEmpty)
    first.map(_._1) ++
      selected.flatMap(m =>
        m ::
          later.collect {
            case (t, i) if i.contains(order(m.name)) =>
              t
          }
      )

  /** [[flow]] with a stage per test, which the models built on the tested rows wait for */
  def flowWithTests: FlowDef =
    def refs(names: List[String]) = names.map(UnquotedIdentifier(_, Span.NoSpan))
    val models                    = flow.stages.map(s => s.name.name -> s).toMap
    val names                     = selected.map(_.name).toSet
    flow.copy(stages =
      steps.map {
        case m: BuildModel =>
          val stage = models(m.name)
          stage.copy(dependsOn = stage.dependsOn ++ refs(gatesOf(m).map(_.name)))
        case t: ModelTest =>
          StageDef(
            name = Name.termName(t.name),
            inputRefs = Nil,
            dependsOn = refs(t.upstreams.map(_.name).filter(names.contains)),
            trigger = None,
            config = Nil,
            body = Some(t.statement),
            span = t.statement.span,
            engine = t.engine.map(UnquotedIdentifier(_, Span.NoSpan))
          )
      }
    )

  /**
    * The plan without the tests that can't run, with a warning for each: those reading a model that
    * is neither selected nor built, or models of several engines
    */
  def withRunnableTests(workEnv: WorkEnv)(isBuilt: BuildModel => Boolean): ModelBuildPlan =
    val names                                = selected.map(_.name).toSet
    val built                                = mutable.Map.empty[String, Boolean]
    def reason(t: ModelTest): Option[String] =
      if t.engines.isEmpty then
        Some("it reads models of several engines")
      else
        t.upstreams
          .find(m => !names.contains(m.name) && !built.getOrElseUpdate(m.name, isBuilt(m)))
          .map(m => s"model ${m.name} is not built yet")
    copy(tests =
      tests.filter { t =>
        val skipped = reason(t)
        skipped.foreach(r => workEnv.warn(s"Skipped test ${t.name}: ${r}"))
        skipped.isEmpty
      }
    )

  /** The build result, telling the tests from the models */
  def withTestResults(result: FlowExecutionResult, run: ModelTestRun): FlowExecutionResult =
    val names = tests.map(_.name).toSet
    result.copy(stageResults =
      result
        .stageResults
        .map {
          case r if names.contains(r.name) =>
            r.copy(
              isTest = true,
              table = None,
              action = run.warningOf(r.name).map(m => s"warning: ${m}"),
              rows = run.rowsOf(r.name)
            )
          case r =>
            r
        }
    )

  def context: Context = compileResult.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)

  /**
    * A plan of the selected model `name` alone, with the types that the remote files it reads have
    * now. None when it reads none. Asked right before the model is built: planning sends no request
    */
  def withRemoteTypes(name: String): Option[ModelBuildPlan] =
    for
      unit <- unitOf.get(name)
      if typesFiles
      m           <- graph.get(name)
      (result, _) <- compileResult.withRemoteTypes(unit, m.model)
      if !result.hasFailures
    yield ModelBuildPlan.of(result, List(name), typesFiles)

  /**
    * The plan and the statement to run a test with, with the types that the remote files it reads
    * have now. None when it reads none, as with [[withRemoteTypes]]
    */
  def withRemoteTypes(test: ModelTest): Option[(ModelBuildPlan, ModelTest)] =
    for
      (result, unit) <-
        if typesFiles then
          compileResult.withRemoteTypes(test.unit, test.statement)
        else
          None
      if !result.hasFailures
      statement <- ModelTests.statementAt(unit, test.statement)
    yield ModelBuildPlan.of(result, Nil, typesFiles) ->
      test.copy(unit = unit, statement = statement)

  /** Materialized models the selection reads but does not build */
  def unselectedUpstreams: List[BuildModel] =
    val names = selected.map(_.name).toSet
    selected
      .flatMap(m => graph.upstreams(m.name))
      .distinct
      .filterNot(names.contains)
      .flatMap(graph.get)

  /** The models that read a selected model, directly or through others, but aren't selected */
  def downstreamOfSelection: List[BuildModel] =
    if selected.isEmpty then
      Nil
    else
      val names = selected.map(_.name).toSet
      graph.buildOrder(
        graph.select(selected.map(m => s"${m.name}+")).filterNot(m => names.contains(m.name))
      )

  /** The SQL statements of each selected model, in build order */
  def sqlStatements: List[(BuildModel, List[String])] = sqlStatementsOf(selected)

  private def sqlStatementsOf(models: List[BuildModel]): List[(BuildModel, List[String])] =
    given ctx: Context = context
    models.map { m =>
      m -> GenSQL.generateSaveSQL(ModelBuildPlanner.saveStatement(m, graph), ctx)
    }

  /**
    * The fingerprint of every selected model whose definition is known, the `incremental` ones
    * among them, and whether `--full-refresh` rebuilds those
    */
  def incrementalBuild(fullRefresh: Boolean): IncrementalBuild =
    given Context = context
    val models    = selected
      .filter(_.spec.isIncremental)
      .map { m =>
        val fingerprint = ModelBuildPlan.fingerprintOf(m, graph)
        val key         = ModelKeys.keyOf(m.model)
        val hasReaders = graph.downstreams(m.name).exists(graph.get(_).exists(_.spec.isIncremental))
        m.targetName -> IncrementalModel(m.name, m.targetName, fingerprint, key, hasReaders)
      }
    IncrementalBuild(
      models.toMap,
      fullRefresh,
      definitions =
        selected.flatMap(m => ModelBuildPlan.definitionOf(m, graph).map(m.targetName -> _)).toMap
    )

  /**
    * The action a build would take for each selected `incremental` model, by model name, without
    * building: a model reads the change of an upstream model the build refreshes incrementally, and
    * counts one the build rebuilds as rebuilt
    */
  def dryRunActions(
      profile: Profile,
      workEnv: WorkEnv,
      fullRefresh: Boolean
  ): Map[String, RefreshAction] =
    val build     = incrementalBuild(fullRefresh)
    given Context = context
    if build.isEmpty then
      Map.empty
    else
      val sessions = mutable.Map.empty[ConnectorConfig, WvletEngineSession]
      val upstream = mutable.Map.empty[String, RefreshAction]
      try
        selected
          .flatMap { m =>
            val config  = ModelBuildPlan.engineOf(profile, m)
            val session =
              Option.when(WvletEngineSession.isInProcess(config))(
                sessions.getOrElseUpdate(
                  config,
                  WvletEngineSession(
                    BuildSourceCatalog.withExistingStorage(config, workEnv.path),
                    workEnv.path
                  )
                )
              )
            val action = build
              .modelOf(m.targetName)
              .map { model =>
                session match
                  case Some(s) =>
                    s.refreshOf(
                        ModelBuildPlanner.readPersisted(m.model.child, graph),
                        model,
                        build,
                        upstream.toMap
                      )
                      ._1
                  case None =>
                    RefreshAction.Full(s"no change feed on ${config.`type`}")
              }
            if !action.contains(RefreshAction.NoData) then
              session.foreach(s =>
                upstream(s.tableKey(m.targetName).toLowerCase) = action.getOrElse(
                  // A snapshot's table is changed, not replaced, once it exists
                  if m.spec.isSnapshot && s.hasTable(m.targetName) then
                    RefreshAction.Incremental(None)
                  else
                    RefreshAction.Full("rebuilt")
                )
              )
            action.map(m.name -> _)
          }
          .toMap
      finally CloseAll(sessions.values.toSeq*)
      end try
    end if

  end dryRunActions

  /**
    * The build result with the action of each incremental model that was built: the one its engine
    * session recorded, or a full rebuild on an engine without a change feed. `engineOf` gives the
    * connector a model was built on
    */
  def withRefreshActions(
      result: FlowExecutionResult,
      actions: Map[String, RefreshAction],
      engineOf: BuildModel => ConnectorConfig
  ): FlowExecutionResult =
    val incremental = selected.filter(_.spec.isIncremental).map(m => m.name -> m).toMap
    result.copy(stageResults =
      result
        .stageResults
        .map { r =>
          incremental.get(r.name).filter(_ => r.state == StageState.Success) match
            case Some(m) =>
              val action = actions.getOrElse(
                m.targetName,
                RefreshAction.Full(s"no change feed on ${engineOf(m).`type`}")
              )
              r.copy(action = Some(action.describe))
            case None =>
              r
        }
    )

  /**
    * A warning when selected snapshot models are kept where their history gets lost: the disposable
    * `target` folder of the build's default storage, or an in-memory DuckDB database
    */
  def snapshotStorageWarning(profile: Profile, workEnv: WorkEnv): Option[String] =
    val default                                    = SourceIO.absolutePath(workEnv.lstoreFolder)
    def atRisk(c: ConnectorConfig): Option[String] =
      c.`type`.toLowerCase match
        case "wvlet" if c.properties.get("lstoreSchemas").contains(default) =>
          Some(s"in ${default}, a folder that is safe to delete for every other model")
        case "duckdb" if !c.properties.contains("path") =>
          Some("in an in-memory database, which is gone when this command ends")
        case _ =>
          None
    val risks = selected
      .filter(_.spec.isSnapshot)
      .flatMap(m => atRisk(ModelBuildPlan.engineOf(profile, m)).map(_ -> m.name))
    Option.when(risks.nonEmpty)(
      risks
        .groupMap(_._1)(_._2)
        .map((where, models) =>
          s"The history of ${models.mkString(
              ", "
            )} is kept ${where}. A lost history can't be rebuilt"
        )
        .mkString("", ". ", ". Set lstore, lstoreSchemas, or a DuckDB path in a profile to keep it")
    )

  /**
    * Fail when the selection reads a materialized model that is neither selected nor built yet.
    * `isBuilt` tells whether a model's target relation is readable on its engine
    */
  def checkUpstreamsBuilt(isBuilt: BuildModel => Boolean): Unit =
    val missing = unselectedUpstreams.filterNot(isBuilt)
    if missing.nonEmpty then
      throw StatusCode
        .MODEL_NOT_FOUND
        .newException(
          s"Upstream models are not built yet: ${missing
              .map(_.name)
              .mkString(", ")}. Build them first, or add their upstream with +<model>"
        )

end ModelBuildPlan

/**
  * A missing column that a model or a data test reads
  *
  * @param name
  *   The materialized model whose query, or a model inlined into it, reads the column, or the test
  */
case class ModelColumnError(name: String, isTest: Boolean, error: WvletLangException)

object ModelBuildPlan extends LogSupport:

  /**
    * The fingerprint of the definition of model `m`, which a build records with its table. None
    * when it isn't known: the statements of a model that calls a user-defined function don't hold
    * the function's code, and some models of the wvlet engine have no SQL
    */
  def definitionOf(m: BuildModel, graph: ModelGraph)(using ctx: Context): Option[String] =
    try
      // Expanded, as a model that takes arguments may call one
      val query = GenSQL.expand(ModelBuildPlanner.saveStatement(m, graph).inputRelation, ctx)
      Option.unless(UdfCalls.inPlan(query))(fingerprintOf(m, graph))
    catch
      case NonFatal(e) =>
        debug(s"The definition of ${m.name} isn't known: ${e.getMessage}")
        None

  /** The fingerprint of the statements that build model `m`, which an incremental model records */
  def fingerprintOf(m: BuildModel, graph: ModelGraph)(using ctx: Context): String =
    val key = ModelKeys.keyOf(m.model)
    // The same whether the command runs in the project folder or is given it
    val portable = ctx.withProjectPaths(true)
    // A changed key changes how the table is applied: rebuild it
    IncrementalState.fingerprintOf(
      GenSQL
        .generateSaveSQL(ModelBuildPlanner.saveStatement(m, graph), portable)
        .map(GenSQL.withoutHeader) ++ Option.when(key.nonEmpty)(s"key: ${key.mkString(", ")}") ++
        // Not in the statements when the query's columns aren't known
        Option.when(m.spec.isSnapshot)(s"snapshot: ${m.spec.snapshot}")
    )

  /** The connector of `profile` that model `m` is built on: its `engine:`, or the default engine */
  def engineOf(profile: Profile, m: BuildModel): ConnectorConfig = m
    .spec
    .engine
    .map { name =>
      profile
        .connectors
        .find(_.name == name)
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Connector '${name}' of model ${m.name} is not defined in the profile")
        )
    }
    .getOrElse(profile.defaultEngine)

  /**
    * Compile the work folder and plan a build of the selected models on `profile`, whose default
    * engine types the tables and files they read. A selected model that reads a column its source
    * doesn't have fails here, before anything runs, unless the plan keeps these errors
    */
  def planOn(
      profile: Profile,
      workFolder: String,
      workEnv: WorkEnv,
      selectors: List[String],
      runsTests: Boolean = true,
      variables: Map[String, String] = Map.empty,
      keepsColumnErrors: Boolean = false
  ): ModelBuildPlan =
    val engine = profile.defaultEngine
    BuildSourceCatalog.withCatalogOf(profile, workEnv) { sources =>
      plan(
        workFolder,
        workEnv,
        selectors,
        engine.dbType,
        inProcess = WvletEngineSession.isInProcess(engine),
        binaryAsString = WvletEngineSession.readsBinaryAsString(engine),
        schemaFiles = profile.schemaFiles,
        sources = sources,
        defaultSchema = engine.schema,
        defaultEngine = Some(engine.name),
        runsTests = runsTests,
        variables = variables,
        keepsColumnErrors = keepsColumnErrors
      )
    }

  /**
    * Compile the work folder and plan a build of the selected models. `sources` types the tables
    * that they read, and without it, the wvlet engine types the data files they read when it runs
    * `inProcess`, rather than on a remote server, with its `binaryAsString`. The plan has the data
    * tests of the models when it `runsTests`. `variables` replace the project's defaults. A missing
    * column is an error, or with `keepsColumnErrors`, one of the plan's `columnErrors`, which then
    * include those of the models downstream of the selection
    */
  def plan(
      workFolder: String,
      workEnv: WorkEnv,
      selectors: List[String],
      dbType: DBType,
      inProcess: Boolean = true,
      binaryAsString: Boolean = false,
      schemaFiles: Seq[String] = Nil,
      sources: Option[Catalog] = None,
      defaultSchema: Option[String] = None,
      defaultEngine: Option[String] = None,
      runsTests: Boolean = true,
      variables: Map[String, String] = Map.empty,
      keepsColumnErrors: Boolean = false
  ): ModelBuildPlan =
    // Compile for the profile's engine, so the generated DDL (e.g. create or replace) fits it
    val compiler = Compiler(
      CompilerOptions(
        sourceFolders = List(workFolder),
        workEnv = workEnv,
        schema = defaultSchema,
        dbType = dbType
      ).withSchemaFiles(schemaFiles).withCompileTestQueries(runsTests).withVariableValues(variables)
    )
    val typesFiles = inProcess && dbType == DBType.Wvlet
    sources match
      case Some(catalog) =>
        setSourceCatalog(compiler, catalog)
      case None if typesFiles =>
        WvletEngineSession.typeFilesWithEngine(compiler, workEnv.path, binaryAsString)
      case None =>
    val compiled = compiler.compile()
    // The result has only the first failed unit. A broken file of tests matters only when it names
    // a model to test
    val failed = (compiled.units ++ compiler.localCompilationUnits).filter(_.isFailed).distinct
    val (failedTests, broken) = failed.partition(u => runsTests && ModelTests.hasOnlyQueries(u))
    // Surface compile errors (e.g. an invalid model config) with their own status code
    broken.flatMap(_.lastError).headOption.foreach(e => throw e)
    val planned = of(
      compiled.copy(units = compiled.units.filterNot(_.isFailed)),
      selectors,
      typesFiles,
      keepsColumnErrors
    )
    if runsTests then
      val (tests, errors) = testsOf(
        planned,
        workFolder,
        selectsAll = selectors.isEmpty,
        defaultEngine,
        failedTests
      )
      if !keepsColumnErrors then
        errors.headOption.foreach(e => throw e.error)
      planned.copy(tests = tests, columnErrors = planned.columnErrors ++ errors)
    else
      planned

  end plan

  /**
    * Every model that compiles in the source folders of `options`, planned with the types that a
    * build uses, from the default engine's catalog `sources`. For comparing definitions, not for
    * building: a file that fails to compile is left out
    */
  private[runner] def definitionsOn(options: CompilerOptions, sources: Catalog): ModelBuildPlan =
    val compiler = Compiler(
      options.withTypeRemoteFiles(false).withFailOnTypeErrors(false).withLogDiagnostics(false)
    )
    setSourceCatalog(compiler, sources)
    val compiled = compiler.compile()
    of(
      compiled.copy(units = compiled.units.filterNot(_.isFailed)),
      selectors = Nil,
      typesFiles = false,
      keepsColumnErrors = true
    )

  /**
    * The data tests to run with a plan: those naming a selected model, or one inlined there.
    * Without selectors, also those of the ephemeral models and views that no built model reads.
    * Returned with the missing columns that the tests read
    */
  private def testsOf(
      plan: ModelBuildPlan,
      workFolder: String,
      selectsAll: Boolean,
      defaultEngine: Option[String],
      failedUnits: List[CompilationUnit]
  ): (List[ModelTest], List[ModelColumnError]) =
    given Context                                         = plan.context
    val graph                                             = plan.graph
    def place(unit: CompilationUnit)(r: Relation): String =
      val file = unit.sourceFile.relativeFilePath.stripPrefix(s"${workFolder}/").stripPrefix("./")
      s"${file}:${unit.sourceFile.offsetToLine(r.span.start) + 1}"
    val units  = plan.compileResult.units.filterNot(_.isPreset)
    val read   = plan.selected.map(_.model).flatMap(m => m :: graph.inlinedInto(m))
    val unread =
      if selectsAll then
        units.flatMap { u =>
          val models = List.newBuilder[ModelDef]
          u.resolvedPlan
            .traverse { case m: ModelDef =>
              models += m
            }
          models.result()
        }
      else
        Nil
    val models = read ++ unread
    val names  = models.map(_.name.name).toSet
    failedUnits
      .filter(ModelTests.modelsNamedIn(_, graph).exists(names.contains))
      .flatMap(_.lastError)
      .headOption
      .foreach(e => throw e)
    val queries = ModelTests.withEngines(
      units.flatMap(u => ModelTests.of(u, graph)(place(u))).filter(_.models.exists(names.contains)),
      graph,
      defaultEngine
    )
    // The default engine's catalog typed them all
    val errors = queries
      .filter(_.engines.headOption.contains(None))
      .flatMap(t =>
        columnErrorOf(t.unit, t.statement.span, s"test ${t.name}").map(
          ModelColumnError(t.name, isTest = true, _)
        )
      )
    // A constraint needs the arguments of a model with parameters, which only a query gives
    val constraints = models
      .filter(_.params.isEmpty)
      .distinctBy(_.name.name)
      .flatMap(ModelTests.constraintsOf)
    val constraintTests =
      if constraints.isEmpty then
        Nil
      else
        val unit = CompilationUnit(ModelTests.constraintSource(constraints))
        // Throws an error of this unit
        plan.compileResult.compiler.compileSingleUnit(unit)
        ModelTests.withEngines(
          ModelTests.constraintTests(constraints, unit, graph),
          graph,
          defaultEngine
        )
    (constraintTests ++ queries, errors)

  end testsOf

  /** The catalog, schema, and name of a relation on the default engine, as engines match them */
  private def relationOf(t: TableName, compiler: Compiler): (String, String, String) = (
    t.catalog.getOrElse(compiler.getDefaultCatalog.catalogName).toLowerCase,
    t.schema.getOrElse(compiler.getDefaultSchema).toLowerCase,
    t.name.toLowerCase
  )

  /**
    * Let `compiler` type the source tables of its models with the default engine's `catalog`, as a
    * build does: the tables that the models persist to stay unknown. The definition of a model is
    * the same only when it is compiled with the same types
    */
  private[lang] def setSourceCatalog(compiler: Compiler, catalog: Catalog): Unit =
    // The units are parsed before the typer looks up the first table
    lazy val targets = targetsOf(compiler)
    compiler.setDefaultCatalog(
      BuildSourceCatalog(catalog, t => targets.contains(relationOf(t, compiler)))
    )

  /** The relations that the models of the parsed units persist to on the default engine */
  private def targetsOf(compiler: Compiler): Set[(String, String, String)] =
    val targets = Set.newBuilder[(String, String, String)]
    compiler
      .localCompilationUnits
      .foreach { unit =>
        given Context = compiler.contextOf(unit)
        unit
          .unresolvedPlan
          .traverse { case m: ModelDef =>
            try
              val spec = ModelBuildSpec.of(m)
              if spec.isMaterialized && spec.engine.isEmpty then
                targets += relationOf(TableName.parse(spec.targetName(m.name.name)), compiler)
            catch
              // Planning the graph reports an invalid config
              case _: WvletLangException =>
          }
      }
    targets.result()

  /**
    * The columns that `models`, or the models inlined into them, read but their input doesn't have.
    * Models of another connector are skipped, as the default engine's catalog typed them
    */
  private def columnErrorsOf(
      graph: ModelGraph,
      models: List[BuildModel],
      unitOf: Map[String, CompilationUnit]
  )(using Context): List[ModelColumnError] =
    for
      m    <- models.filter(_.spec.engine.isEmpty)
      d    <- m.model :: graph.inlinedInto(m.model)
      unit <- unitOf.get(d.name.name)
      e    <- columnErrorOf(unit, d.span, s"model ${d.name.name}")
    yield ModelColumnError(m.name, isTest = false, e)

  /** The error when the part `span` of a unit, called `name`, reads a column its input lacks */
  private def columnErrorOf(unit: CompilationUnit, span: Span, name: String)(using
      Context
  ): Option[WvletLangException] = unit
    .typerErrors
    .collectFirst {
      case e: ColumnNotFound if span.start <= e.span.start && e.span.start < span.end =>
        val ctx = summon[Context].withCompilationUnit(unit)
        StatusCode
          .COLUMN_NOT_FOUND
          .newException(s"${name}: ${e.message}", e.sourceLocation(using ctx))
    }

  /** Plan a build of the selected models of a compiled work folder */
  private def of(
      compileResult: CompileResult,
      selectors: List[String],
      typesFiles: Boolean,
      keepsColumnErrors: Boolean = false
  ): ModelBuildPlan =
    val options      = compileResult.compiler.compilerOptions
    val inlinesViews = options.dbType == DBType.Wvlet
    val models       = List.newBuilder[(CompilationUnit, ModelDef)]
    compileResult
      .units
      .foreach { unit =>
        unit
          .resolvedPlan
          .traverse { case m: ModelDef =>
            models += unit -> m
          }
      }
    val allModels  = models.result()
    val nestedHint =
      if allModels.exists(!_._1.isPreset) || options.sourceFolders.exists(WvletProject.isRoot) then
        ""
      else
        s" Models in nested folders such as models/staging are found when the project's root folder has a ${WvletProject
            .ManifestFileName} (its content can be {})."
    if allModels.isEmpty then
      throw StatusCode
        .MODEL_NOT_FOUND
        .newException(
          s"No model is defined in ${options.sourceFolders.mkString(", ")}.${nestedHint}"
        )
    val unit           = allModels.head._1
    given ctx: Context = compileResult.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    // The wvlet engine has no views, so its builds inline view models into their readers
    val graph = ModelBuildPlanner.graph(allModels.map(_._2), inlineViews = inlinesViews)
    if graph.models.isEmpty then
      val views =
        if graph.inlinedViews.isEmpty then
          ""
        else
          s" The wvlet engine has no views, so the view models ${graph
              .inlinedViews
              .mkString(
                ", "
              )} are inlined into the models that read them; build views with -t duckdb or another connector."
      throw StatusCode
        .MODEL_NOT_FOUND
        .newException(
          s"No materialized model is found. Add a config like `model m with { materialized: 'table' } = { ... }`.${views}${nestedHint}"
        )
    ModelOrder
      .parseSelectors(selectors)
      .find(s => graph.inlinedViews.contains(s.name))
      .foreach { s =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${s.name} is a view model, which the wvlet engine inlines into the models that read it. Select those models, or build views with -t duckdb or another connector"
          )
      }
    val selected = graph.buildOrder(graph.select(selectors))
    val unitOf   = allModels.map((u, m) => m.name.name -> u).toMap
    if !keepsColumnErrors then
      columnErrorsOf(graph, selected, unitOf).headOption.foreach(e => throw e.error)
    val planned = ModelBuildPlan(
      unit,
      compileResult,
      graph,
      selected,
      ModelBuildPlanner.toFlow(graph, selected),
      unitOf = unitOf,
      typesFiles = typesFiles
    )
    if keepsColumnErrors then
      planned.copy(columnErrors =
        columnErrorsOf(graph, selected ++ planned.downstreamOfSelection, unitOf)
      )
    else
      planned

  end of

  /**
    * The profile of a build (and of a JVM flow run): `-p`/`--profile`, with `-t` the built-in
    * profile of that engine (e.g. `-t duckdb`), and otherwise the in-process wvlet engine.
    * In-process `wvlet` connectors without storage persist their tables in the work folder's
    * L-Store databases, one per schema (`target/lstore/<schema>`)
    */
  def resolveProfile(
      workFolder: String,
      profile: Option[String],
      targetDBType: Option[String],
      catalog: Option[String],
      schema: Option[String]
  ): Profile =
    val resolved =
      targetDBType match
        case Some(target) =>
          if profile.isDefined then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("Specify either -t (--target) or --profile")
          Profile.defaultProfileFor(DBType.ofTarget(target)).withEngineOverrides(catalog, schema)
        case None =>
          Profile.getProfile(profile, catalog, schema, default = Profile.defaultWvletProfile)
    withBuildStorage(resolved, workFolder)

  /**
    * [[resolveProfile]] in a project: its root is the work folder, and `catalog` and `schema` win
    * over the `target` of its `wvlet.json`
    */
  def resolveProfile(
      project: WvletProject,
      profile: Option[String],
      targetDBType: Option[String],
      catalog: Option[String],
      schema: Option[String]
  ): Profile = resolveProfile(
    project.root,
    profile,
    targetDBType,
    catalog.orElse(project.targetCatalog),
    schema.orElse(project.targetSchema)
  )

  /**
    * Give the profile's in-process `wvlet` connectors that set no storage the work folder's L-Store
    * databases, one per schema (`lstoreSchemas: target/lstore`), the default storage of builds and
    * flow runs
    */
  def withBuildStorage(profile: Profile, workFolder: String): Profile = profile.withDefaultLStore(
    SourceIO.absolutePath(WorkEnv(workFolder).lstoreFolder)
  )

  /**
    * `profile` for queries of the project at `workFolder`, which see the tables that a build with
    * the same options wrote. The `target` of `wvlet.json` applies below `catalog` and `schema`, and
    * the default storage of builds is read, but not written, when it exists
    */
  def withBuiltTables(
      profile: Profile,
      workFolder: String,
      catalog: Option[String],
      schema: Option[String]
  ): Profile =
    val engine      = profile.defaultEngine
    val isInProcess = WvletEngineSession.isInProcess(engine)
    if !isInProcess && engine.dbType != DBType.DuckDB then
      profile
    else
      val project = WvletProject.discover(workFolder)
      val target  = profile.withEngineOverrides(
        catalog.orElse(project.targetCatalog),
        schema.orElse(project.targetSchema)
      )
      val env = WorkEnv(project.root)
      if isInProcess && SourceIO.existsFile(env.lstoreFolder) && env.hasWvletFiles then
        target.withDefaultLStore(SourceIO.absolutePath(env.lstoreFolder), readOnly = true)
      else
        target

end ModelBuildPlan
